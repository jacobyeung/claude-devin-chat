#!/data2/jjyeung/envs/miniforge3/bin/python -I
"""Durable two-way messages between an orchestrator and its Devin, Codex, Cursor, Claude Code, or agy lanes.

Each lane owns a mailbox, `<lane dir>/mail`, with two Maildir-style queues: `inbox/` (orchestrator to lane)
and `outbox/` (lane to orchestrator). A queue has `tmp/` (being written), `new/` (not yet delivered), `cur/`
(delivered and still open) and `done/` (acknowledged or answered). The writer synchronizes a complete envelope
before publishing it by rename(2), and readers claim messages by rename within that filesystem.

Sends return after durable enqueue. A detached worker delivers them with bounded SSH attempts, parallel
broadcast recipients, and retries. `send --wait`, `reply --wait`, and `tell --wait` first attempt delivery in
the foreground. Delivery receipts preserve completed posts across retries. An interrupted post whose outcome
cannot be proved stays queued as uncertain; it is not replayed automatically. `delivery <id>` shows that evidence.

Delivery is pushed both ways. Devin lanes receive messages through hooks (`lanemsg.py hook <Event>`, wired by
`.devin/hooks.v1.json` or the user's Devin config): SessionStart, UserPromptSubmit and PostToolUse put new
messages into the lane's context, and Stop keeps the lane working while a message is undelivered or a question
from the orchestrator is unanswered. Messages for the orchestrator go to the session that registered or
launched the lane, on the host where that session runs: a Claude Code session through its inbox socket, a Codex
session through the host's Codex app-server daemon. In Codex, the thread that launched the lane, a subagent or
the main session, gets each message steered into its running turn, and an answer goes first to the thread that
asked the question. When that thread runs no turn, the main session gets the message, steered into its running
turn or queued as its next turn. A lane on another host relays the push over ssh. Workers retry failed pushes;
the next message, `lanemsg adopt`, or `delivery <id> --retry` can resume a stopped worker.

Codex lanes get the same hooks: `lanemsg run <lane> -- codex ...` passes them as `-c hooks.<Event>=...` overrides
for that one process, so no other Codex session runs them, and trusts exactly those definitions through Codex's
own config writer. Codex's sandbox keeps a lane's commands from writing the mailbox or reaching the orchestrator,
so inside a sandboxed Codex lane `send`, `ask`, `reply` and `ack` print a request line that the lane's PostToolUse
hook, which runs outside the sandbox, carries out when the command finishes.

Cursor CLI lanes (`agent`, the `cursor-agent` binary) use the same mailbox. `lanemsg install-hooks --cursor`
merges no-op-unless-a-lane commands into `~/.cursor/hooks.json`. The next prompt or tool call injects the lane's
identity and open messages as `additional_context`, and `stop` continues the lane with `followup_message` while
a message is undelivered or a question is unanswered. Outside a lane the commands exit immediately.

Every push starts a turn over the orchestrator's whole context, so a lane's routine notes wait. A note from an
attempt whose instructions describe the hold travels with the lane's next question or answer, goes out once it
has waited LANEMSG_NOTE_HOLD_S seconds (30 minutes by default), or goes out when the lane stops; `send --now`
skips the hold. All of a lane's due messages go out together in one push. A lane that cannot continue without
an answer runs `ask --wait`, which blocks in its running session, keeps its heartbeat file fresh, and returns
once `reply` records the answer in mail/answered/<question id>.

`lanemsg run` (or any launcher) puts the lane identity (LANEMSG_DIR, LANEMSG_ATTEMPT) in each attempt's
environment. The hooks bind an attempt to the first Devin session that reports in, so nested Devin processes
that inherit the environment cannot consume the lane's messages.

The defaults fit the Trinity cluster: the registry and lane folders live under /data2/jjyeung/lanemsg, and the
script and its hooks run /data2/jjyeung/envs/miniforge3/bin/python.
"""
from __future__ import annotations

import argparse
import base64
import errno
import fcntl
import functools
import hashlib
import itertools
import json
import os
import queue
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from pathlib import Path

SELF = Path(__file__).resolve()
KINDS = ("note", "ask", "reply")
MAX_STOP_REMINDERS = 2
BODY_LIMIT = 20000
SUBAGENT_TOOL = "run_subagent"
SUBAGENT_TOOLS = (SUBAGENT_TOOL, "read_subagent")
BACKGROUND_SUBAGENT_HOLD_S = 600
FOREGROUND_SUBAGENT_HOLD_S = 3 * 3600
WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
DATA_ROOT = Path("/data2/jjyeung/lanemsg")
PYTHON = "/data2/jjyeung/envs/miniforge3/bin/python"
TELL_ACTIVE_S = 24 * 3600
NOTE_HOLD_S = float(os.environ.get("LANEMSG_NOTE_HOLD_S") or 1800)
_coalesce_env = os.environ.get("LANEMSG_COALESCE_S")
COALESCE_S = max(0.0, float(_coalesce_env if _coalesce_env not in (None, "") else 15.0))
HOOK_PUSH_INTERVAL_S = 300
IDENTITY_VERSION = 2
WAIT_S = float(os.environ.get("LANEMSG_WAIT_S") or 1800)
WAIT_POLL_S = 3.0
WAIT_HEARTBEAT_S = 240
WAITER_FRESH_S = 120
TRANSIENT_ERRNOS = (errno.EBUSY, errno.ESTALE, errno.EAGAIN, errno.EINTR)
RELAY_TIMEOUT_S = max(0.1, float(os.environ.get("LANEMSG_RELAY_TIMEOUT_S") or 10))
SCAN_TIMEOUT_S = max(0.1, float(os.environ.get("LANEMSG_SCAN_TIMEOUT_S") or 10))
RETRY_FOR_S = max(0.0, float(os.environ.get("LANEMSG_RETRY_FOR_S") or 3600))
RETRY_DELAY_S = max(0.05, float(os.environ.get("LANEMSG_RETRY_DELAY_S") or 1))
PARALLELISM = max(1, min(32, int(os.environ.get("LANEMSG_PARALLELISM") or 16)))
CODEX_HOOK_EVENTS = ("SessionStart", "UserPromptSubmit", "PostToolUse", "Stop")
AGY_HOOK_EVENTS = ("SessionStart", "PreInvocation", "Stop")
CLAUDE_HOOK_EVENTS = (
    "SessionStart", "UserPromptSubmit", "PostToolUse", "PostToolUseFailure",
    "PostCompact", "Stop", "StopFailure",
)
CLAUDE_WRAPPERS = ("gemini-agent", "argon-agent", "gemini_agent.sh", "nv-agent", "nv_agent.sh")
AGY_STOP_SKIP_REASONS = ("ERROR", "USER_CANCELED", "MAX_INVOCATIONS", "MAX_FORCED_INVOCATIONS",
                         "MAX_TOKEN_BUDGET_EXCEEDED", "TERMINAL_CUSTOM_HOOK")
COALESCED_SENTINEL = "__coalesced__"
CODEX_CONTEXT_LIMIT = 8000
REQUEST_TAG = "[lanemsg-request]"
REQUEST_LIMIT = 3000
REQUEST_COMMANDS = ("send", "ask", "reply", "ack")
IN_HOOK = False
TELL_KEY = "__lanemsg_tell__"
TELL_HASH = hashlib.sha1(TELL_KEY.encode()).hexdigest()[:8]


class LaneError(Exception):
    pass


class DeliveryUncertain(OSError):
    """The receiver may have accepted bytes; an automatic replay could duplicate them."""


def sync_dir(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@contextmanager
def file_lock(path: Path, timeout_s: float = 0):
    """Use a writable descriptor on NFS; never wait indefinitely for another delivery."""
    with open(path, "a+") as handle:
        deadline = time.monotonic() + timeout_s
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise LaneError(f"busy: {path}; retry the command")
                time.sleep(0.05)
        yield


def parallel_read(function, items, timeout_s: float = SCAN_TIMEOUT_S) -> list:
    """Bound read-only discovery. A timeout is an error, never a partial recipient list."""
    todo, results, stopped = queue.Queue(), queue.Queue(), threading.Event()
    for index, item in enumerate(items):
        todo.put((index, item))
    total = todo.qsize()

    def worker():
        while not stopped.is_set():
            try:
                index, item = todo.get_nowait()
            except queue.Empty:
                return
            try:
                results.put((index, function(item), None))
            except Exception as exc:
                results.put((index, None, exc))

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(min(PARALLELISM, total))]
    for thread in threads:
        thread.start()
    deadline, found = time.monotonic() + timeout_s, {}
    try:
        while len(found) < total:
            try:
                index, result, error = results.get(timeout=max(0, deadline - time.monotonic()))
            except queue.Empty:
                raise LaneError(f"discovery exceeded {timeout_s:g}s ({len(found)}/{total} entries read); "
                                "retry, or increase LANEMSG_SCAN_TIMEOUT_S")
            if error:
                raise error
            found[index] = result
        return [found[index] for index in range(total)]
    finally:
        stopped.set()


def runs_root() -> Path:
    return Path(os.environ.get("LANEMSG_RUNS_ROOT") or DATA_ROOT / "lanes")


def registry() -> Path:
    return Path(os.environ.get("LANEMSG_REGISTRY") or DATA_ROOT / "registry")


def claude_sessions() -> Path:
    return Path(os.environ.get("LANEMSG_CLAUDE_SESSIONS", str(Path.home() / ".claude" / "sessions")))


def codex_home() -> Path:
    return Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex")


def devin_user_config() -> Path:
    return Path.home() / ".config" / "devin" / "config.json"


def coalesce_root() -> Path:
    return Path(os.environ.get("LANEMSG_COALESCE_DIR") or f"/tmp/lanemsg-coalesce-{os.getuid()}")


def agy_relay_dir() -> Path:
    return Path(os.environ.get("LANEMSG_AGY_RELAY_DIR") or f"/tmp/agy-lanemsg-{os.getuid()}")


def agy_socket_path(session_id: str) -> Path:
    digest = hashlib.sha256(session_id.encode()).hexdigest()[:24]
    return agy_relay_dir() / f"{digest}.sock"


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def read_json(path, default=None):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return default


def read_text(path) -> str | None:
    try:
        return Path(path).read_text().strip() or None
    except OSError:
        return None


def read_record(path: Path) -> dict | None:
    """Delivery journals fail closed: unreadable evidence must never authorize a replay."""
    try:
        value = json.loads(path.read_text())
    except FileNotFoundError:
        return None
    if not isinstance(value, dict):
        raise LaneError(f"invalid delivery journal: {path}")
    return value


def retrying(action):
    """Run a filesystem call, retrying for about three seconds the transient errors NFS raises under load."""
    for attempt in range(6):
        try:
            return action()
        except OSError as exc:
            if exc.errno not in TRANSIENT_ERRNOS or attempt == 5:
                raise
            time.sleep(0.1 * 2 ** attempt)


def write_atomic(path: Path, text: str) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{os.urandom(6).hex()}.tmp")
    with open(temporary, "x") as stream:
        stream.write(text)
        stream.flush()
        os.fsync(stream.fileno())
    if path.exists():
        shutil.copymode(path, temporary)
    retrying(lambda: os.replace(temporary, path))
    sync_dir(path.parent)


def lane_key(lane_dir: Path) -> str:
    lane_dir = Path(lane_dir).resolve()
    try:
        return str(lane_dir.relative_to(runs_root().resolve()))
    except ValueError:
        return str(lane_dir)


def clip(text: str, limit: int = BODY_LIMIT) -> str:
    return text if len(text) <= limit else text[:limit] + f"\n[... {len(text) - limit} more characters]"


def span(seconds: float) -> str:
    return f"{seconds / 60:.0f} minutes" if seconds >= 90 else f"{seconds:.0f} seconds"


@functools.lru_cache(maxsize=1)
def command() -> str:
    """How agents invoke this script: `lanemsg` when that name on PATH resolves to this file, otherwise this
    interpreter and this file."""
    on_path = shutil.which("lanemsg")
    if on_path and Path(on_path).resolve() == SELF:
        return "lanemsg"
    return f"{shlex.quote(sys.executable)} {shlex.quote(str(SELF))}"


def proc_stat(pid) -> list | None:
    try:
        return Path(f"/proc/{int(pid)}/stat").read_text().rsplit(")", 1)[1].split()
    except (OSError, TypeError, ValueError, IndexError):
        return None


@functools.lru_cache(maxsize=1)
def pid_domain() -> str:
    """This host's process-id domain, in the form Claude Code records in its session files."""
    try:
        return f"linux:{Path('/etc/machine-id').read_text().strip()}:{os.readlink('/proc/self/ns/pid')}"
    except OSError:
        return ""


def live_local_session(data: dict) -> bool:
    """True if a Claude Code session file describes a live process on this host. ~/.claude/sessions is shared
    by every login node, and a pid only means something on the host that recorded it."""
    fields = proc_stat(data.get("pid"))
    return (bool(fields) and fields[0] not in ("Z", "X")
            and (not data.get("pidDomain") or not pid_domain() or data["pidDomain"] == pid_domain())
            and (not data.get("procStart") or str(data["procStart"]) == fields[19]))


def codex_process(pid) -> bool:
    try:
        return Path(f"/proc/{int(pid)}/comm").read_text().strip() == "codex"
    except (OSError, ValueError):
        return False


def agy_process(pid) -> bool:
    try:
        comm = Path(f"/proc/{int(pid)}/comm").read_text().strip()
        return comm == "agy" or comm.startswith("language_server")
    except (OSError, ValueError):
        return False


def ping_agy_relay(sock_path: Path, timeout: float = 0.5) -> bool:
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(timeout)
            conn.connect(str(sock_path))
            conn.sendall(b'{"type":"ping"}\n')
            conn.shutdown(socket.SHUT_WR)
            reply = json.loads(conn.recv(4096).decode())
            return bool((reply or {}).get("ok"))
    except (OSError, ValueError):
        return False


def ensure_agy_relay(conv_id: str, parent_pid: int) -> None:
    relay_dir = agy_relay_dir()
    relay_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(relay_dir, 0o700)
    sock_path = agy_socket_path(conv_id)
    if ping_agy_relay(sock_path):
        return
    if not os.environ.get("ANTIGRAVITY_LS_ADDRESS") or not os.environ.get("ANTIGRAVITY_CSRF_TOKEN"):
        return
    subprocess.Popen(
        [sys.executable, "-B", "-I", str(SELF), "agy-relay", "--conv", conv_id,
         "--sock", str(sock_path), "--parent-pid", str(parent_pid)],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        close_fds=True, start_new_session=True,
    )
    deadline = time.monotonic() + 1.5
    while time.monotonic() < deadline:
        if ping_agy_relay(sock_path, timeout=0.2):
            return
        time.sleep(0.05)


def cmd_agy_relay(args) -> str:
    sock_path = Path(args.sock)
    sock_path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(sock_path.parent, 0o700)
    real_sock = sock_path.parent / f"{sock_path.stem}.{os.getpid()}.sock"
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    old_umask = os.umask(0o177)
    try:
        server.bind(str(real_sock))
    finally:
        os.umask(old_umask)
    os.chmod(real_sock, 0o600)
    tmp_link = sock_path.parent / f".{sock_path.name}.{os.getpid()}.link"
    os.symlink(real_sock.name, tmp_link)
    os.replace(tmp_link, sock_path)
    agentapi_exe = (os.environ.get("ANTIGRAVITY_AGENTAPI_EXE") or shutil.which("agentapi")
                    or str(Path.home() / ".gemini" / "antigravity" / "bin" / "agentapi"))
    real_resolved = str(real_sock.resolve())
    server.listen(16)
    server.settimeout(30.0)
    with server:
        while True:
            try:
                conn, _ = server.accept()
            except socket.timeout:
                if args.parent_pid > 1:
                    fields = proc_stat(args.parent_pid)
                    if not fields or fields[0] in ("Z", "X"):
                        break
                try:
                    if os.path.realpath(sock_path) != real_resolved:
                        break
                except OSError:
                    break
                continue
            with conn:
                try:
                    conn.settimeout(5.0)
                    chunks, total = [], 0
                    while total < 1048576:
                        chunk = conn.recv(65536)
                        if not chunk:
                            break
                        chunks.append(chunk)
                        total += len(chunk)
                    req = json.loads(b"".join(chunks).decode())
                    req_type = req.get("type") if isinstance(req, dict) else None
                    if req_type == "ping":
                        conn.sendall(b'{"ok":true}\n')
                    elif req_type == "message":
                        cmd = ([agentapi_exe, "agentapi", "send-message", "--title=lanemsg", args.conv, str(req["text"])]
                               if Path(agentapi_exe).name == "agy" else
                               [agentapi_exe, "send-message", "--title=lanemsg", args.conv, str(req["text"])])
                        res = subprocess.run(
                            cmd,
                            capture_output=True, text=True, timeout=min(30, max(5, RELAY_TIMEOUT_S)),
                        )
                        if res.returncode == 0:
                            conn.sendall(b'{"ok":true}\n')
                        else:
                            err = (res.stderr or res.stdout or f"agentapi exited {res.returncode}").strip()[-300:]
                            conn.sendall((json.dumps({"ok": False, "error": err}) + "\n").encode())
                    else:
                        conn.sendall(b'{"ok":false,"error":"unknown request"}\n')
                except (OSError, ValueError, KeyError, subprocess.TimeoutExpired) as exc:
                    try:
                        conn.sendall((json.dumps({"ok": False, "error": str(exc)[-300:]}) + "\n").encode())
                    except OSError:
                        pass
    return ""


def orchestrator_ancestor() -> dict | None:
    """The Claude Code, Codex, or agy session this process runs under: the nearest one up the process tree.
    Codex gives every shell command it runs the id of its root session in CODEX_SESSION_ID, also when a subagent
    thread runs the command."""
    pid, seen = os.getppid(), set()
    codex_session = os.environ.get("CODEX_SESSION_ID") or os.environ.get("CODEX_THREAD_ID")
    agy_conv = os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
    while pid > 1 and pid not in seen:
        seen.add(pid)
        session_file = claude_sessions() / f"{pid}.json"
        data = read_json(session_file) if session_file.exists() else None
        if isinstance(data, dict) and data.get("sessionId") and data.get("pid") == pid and live_local_session(data):
            return {"agent": "claude", "session_id": data["sessionId"], "name": data.get("name"),
                    "host": socket.gethostname(), "pid": pid}
        if codex_session and codex_process(pid):
            return {"agent": "codex", "session_id": codex_session, "thread_id": os.environ.get("CODEX_THREAD_ID"),
                    "host": socket.gethostname(), "pid": pid}
        if agy_conv and agy_process(pid):
            ensure_agy_relay(agy_conv, pid)
            return {"agent": "agy", "session_id": agy_conv, "host": socket.gethostname(), "pid": pid}
        fields = proc_stat(pid)
        pid = int(fields[1]) if fields else 0
    return None


def claude_socket(target: dict) -> str | None:
    """Inbox socket of the live Claude Code session on this host with the target's session id, else its name."""
    if target.get("pid"):
        data = read_json(claude_sessions() / f"{target['pid']}.json")
        if isinstance(data, dict) and data.get("sessionId") == target.get("session_id") and \
                live_local_session(data) and data.get("messagingSocketPath") and \
                os.path.exists(data["messagingSocketPath"]):
            return data["messagingSocketPath"]
    try:
        candidates = parallel_read(read_json, list(claude_sessions().glob("*.json")))
    except LaneError as exc:
        raise OSError(f"Claude session discovery failed: {exc}") from exc
    by_name = []
    for data in candidates:
        if not isinstance(data, dict):
            continue
        sock = data.get("messagingSocketPath")
        if not sock or not os.path.exists(sock) or not live_local_session(data):
            continue
        if target.get("session_id") and data.get("sessionId") == target["session_id"]:
            return sock
        if target.get("name") and data.get("name") == target["name"]:
            by_name.append((data.get("updatedAt") or 0, sock))
    return max(by_name)[1] if by_name else None


def post_to_claude(sock: str, text: str) -> str:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        deadline = time.monotonic() + min(5, RELAY_TIMEOUT_S)
        connection.settimeout(max(0.001, deadline - time.monotonic()))
        connection.connect(sock)
        message = {"type": "user", "message": {"role": "user", "content": text}}
        try:
            connection.settimeout(max(0.001, deadline - time.monotonic()))
            connection.sendall((json.dumps(message) + "\n").encode())
            connection.shutdown(socket.SHUT_WR)
        except OSError as exc:
            raise DeliveryUncertain(f"Claude may have accepted the post: {exc}") from exc
        try:
            connection.settimeout(max(0.001, deadline - time.monotonic()))
            return connection.recv(4096).decode(errors="replace").strip()
        except OSError:
            # The socket accepted the complete post. Its optional response is not a consumption receipt.
            return ""


def read_exactly(stream, size: int) -> bytes:
    data = stream.read(size)
    if len(data) < size:
        raise OSError("the Codex app-server closed the connection")
    return data


def apply_mask(data: bytes, key: bytes) -> bytes:
    return bytes(byte ^ key[index % 4] for index, byte in enumerate(data))


def websocket_send(connection: socket.socket, text: str, masked: bool = True) -> None:
    """Send one WebSocket text frame (clients mask their frames, servers do not)."""
    data = text.encode()
    size = len(data)
    length = bytes([size]) if size < 126 else bytes([126]) + size.to_bytes(2, "big") if size < 65536 \
        else bytes([127]) + size.to_bytes(8, "big")
    key = os.urandom(4) if masked else b""
    connection.sendall(bytes([0x81, length[0] | (0x80 if masked else 0)]) + length[1:] + key
                       + (apply_mask(data, key) if masked else data))


def websocket_receive(stream) -> str:
    """Read one WebSocket text message, skipping control frames."""
    parts = []
    while True:
        first, second = read_exactly(stream, 2)
        size = second & 0x7F
        if size >= 126:
            size = int.from_bytes(read_exactly(stream, 2 if size == 126 else 8), "big")
        key = read_exactly(stream, 4) if second & 0x80 else b""
        data = read_exactly(stream, size)
        if first & 0x0F == 8:
            raise OSError("the Codex app-server closed the connection")
        if first & 0x0F < 8:
            parts.append(apply_mask(data, key) if key else data)
            if first & 0x80:
                return b"".join(parts).decode()


@contextmanager
def codex_app_server(timeout: float = 10.0):
    """JSON-RPC to this host's Codex app-server daemon, which speaks WebSocket on its Unix control socket. Yields
    request(method, params), which returns the result or raises OSError."""
    path = os.path.realpath(codex_home() / "app-server-control" / "app-server-control.sock")
    deadline = time.monotonic() + min(timeout, RELAY_TIMEOUT_S)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(max(0.001, deadline - time.monotonic()))
        try:
            connection.connect(path)
        except OSError as exc:
            raise OSError(f"no Codex app-server daemon is running on {socket.gethostname()} ({exc})") from exc
        key = base64.b64encode(os.urandom(16)).decode()
        connection.sendall(f"GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                           f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n".encode())
        with connection.makefile("rb") as stream:
            head = [stream.readline()]
            while head[-1] not in (b"\r\n", b""):
                head.append(stream.readline())
            accept = base64.b64encode(hashlib.sha1((key + WEBSOCKET_GUID).encode()).digest())
            if b" 101 " not in head[0] or accept not in b"".join(head):
                raise OSError(f"the Codex app-server refused the WebSocket upgrade: {head[0]!r}")
            ids = itertools.count(1)

            def request(method: str, params: dict) -> dict:
                request_id = next(ids)
                mutates = method in ("turn/steer", "thread/queue/add")
                try:
                    connection.settimeout(max(0.001, deadline - time.monotonic()))
                    websocket_send(connection, json.dumps({"id": request_id, "method": method, "params": params}))
                except OSError as exc:
                    if mutates:
                        raise DeliveryUncertain(f"{method} may have reached Codex: {exc}") from exc
                    raise
                while True:
                    try:
                        if time.monotonic() >= deadline:
                            raise socket.timeout("Codex delivery deadline expired")
                        connection.settimeout(max(0.001, deadline - time.monotonic()))
                        reply = json.loads(websocket_receive(stream))
                    except (OSError, ValueError) as exc:
                        if mutates:
                            raise DeliveryUncertain(f"{method} has no confirmed reply: {exc}") from exc
                        raise OSError(f"unreadable reply from the Codex app-server: {exc}") from exc
                    if reply.get("id") != request_id or "method" in reply:
                        continue
                    error = reply.get("error")
                    if error:
                        detail = error.get("message", error) if isinstance(error, dict) else error
                        raise OSError(f"{method} failed: {detail}")
                    return reply.get("result") or {}

            request("initialize", {"clientInfo": {"name": "lanemsg", "version": "1"},
                                   "capabilities": {"experimentalApi": True}})
            websocket_send(connection, json.dumps({"method": "initialized"}))
            yield request


def read_thread(request, thread: str) -> dict:
    return request("thread/read", {"threadId": thread}).get("thread") or {}


def steer(request, thread: str, text: str, message_id: str) -> bool:
    """Steer the text into the thread's running turn; False when the thread runs no turn, the turn ended meanwhile,
    or the app-server does not know the thread."""
    try:
        if (read_thread(request, thread).get("status") or {}).get("type") != "active":
            return False
        turn = (request("thread/turns/list", {"threadId": thread, "limit": 1}).get("data") or [{}])[0]
        if turn.get("status") != "inProgress":
            return False
        request("turn/steer", {"threadId": thread, "expectedTurnId": turn.get("id"),
                               "input": [{"type": "text", "text": text}], "clientUserMessageId": message_id})
        return True
    except DeliveryUncertain:
        raise
    except OSError:
        return False


def thread_label(request, thread: str) -> str:
    """How the main session knows the thread: a subagent's path and nickname; the source of other threads is a
    plain string such as "cli"."""
    try:
        source = read_thread(request, thread).get("source")
    except OSError:
        source = None
    spawn = ((source.get("subAgent") or {}).get("thread_spawn") or {}) if isinstance(source, dict) else {}
    nickname = f" ({spawn['agent_nickname']})" if spawn.get("agent_nickname") else ""
    return f"subagent {spawn['agent_path']}{nickname}" if spawn.get("agent_path") else f"thread {thread}"


def post_to_codex(target: dict, text: str, message_id: str, threads=()) -> str:
    """Steer the message into the running turn of the first of `threads`, the session's threads that should get it,
    that runs one. Otherwise the main session gets it, with a note naming the intended thread: steered into its
    running turn, or queued as its next turn, which the app-server starts at once."""
    session = target["session_id"]
    with codex_app_server() as request:
        for thread in threads:
            if steer(request, thread, text, message_id):
                return f"steered into the running turn of Codex thread {thread}"
        if threads:
            text += f"\n(lanemsg: meant for your {thread_label(request, threads[0])}, which runs no turn now.)"
        status = (read_thread(request, session).get("status") or {}).get("type")
        if status == "active" and steer(request, session, text, message_id):
            return f"steered into the running turn of Codex session {session}"
        if status not in ("active", "idle"):
            raise OSError(f"Codex session {session} is {status or 'unknown'} on {socket.gethostname()}")
        request("thread/queue/add", {"threadId": session, "input": [{"type": "text", "text": text}],
                                     "clientUserMessageId": message_id})
        return f"queued as the next turn of Codex session {session}"


def post_to_agy(target: dict, text: str) -> str:
    sock_path = agy_socket_path(target["session_id"])
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        deadline = time.monotonic() + min(10, RELAY_TIMEOUT_S)
        conn.settimeout(max(0.001, deadline - time.monotonic()))
        try:
            conn.connect(str(sock_path))
        except OSError as exc:
            raise OSError(f"no live agy relay for {target['session_id']} on {socket.gethostname()}: {exc}") from exc
        try:
            conn.settimeout(max(0.001, deadline - time.monotonic()))
            conn.sendall((json.dumps({"type": "message", "text": text}) + "\n").encode())
            conn.shutdown(socket.SHUT_WR)
            chunks = []
            while True:
                conn.settimeout(max(0.001, deadline - time.monotonic()))
                chunk = conn.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
        except OSError as exc:
            raise DeliveryUncertain(f"agy relay may have accepted the post: {exc}") from exc
        try:
            reply = json.loads(b"".join(chunks).decode())
        except ValueError as exc:
            raise DeliveryUncertain(f"unreadable reply from agy relay: {exc}") from exc
        if not isinstance(reply, dict) or not reply.get("ok"):
            raise OSError(reply.get("error") if isinstance(reply, dict) and reply.get("error") else "agy relay failed")
        return "sent to agy conversation"


def post_to_orchestrator(target: dict, text: str, message_id: str, threads=()) -> str:
    """Deliver one message to the orchestrator's session, which must run on this host."""
    if target.get("agent") == "codex":
        return post_to_codex(target, text, message_id, threads)
    if target.get("agent") == "agy":
        return post_to_agy(target, text)
    sock = claude_socket(target)
    if not sock:
        raise OSError(f"no live Claude session on {socket.gethostname()} is registered as this lane's orchestrator")
    return post_to_claude(sock, text)


_UNREACHABLE_MARKERS = ("No route to host", "Connection timed out", "Could not resolve hostname")
_UNREACHABLE_COUNTS: dict = {}
_SKIPPED_HOSTS: set = set()


def run_on(host: str, args: list, stdin_text: str = "") -> str:
    if host in _SKIPPED_HOSTS:
        raise OSError(f"relay to {host} skipped: unreachable")
    try:
        return _run_on(host, args, stdin_text)
    except OSError as exc:
        if any(marker in str(exc) for marker in _UNREACHABLE_MARKERS):
            _UNREACHABLE_COUNTS[host] = _UNREACHABLE_COUNTS.get(host, 0) + 1
            if _UNREACHABLE_COUNTS[host] >= 3:
                _SKIPPED_HOSTS.add(host)
                print(f"lanemsg: skipping host {host} after 3 consecutive unreachable ssh failures", file=sys.stderr)
        else:
            _UNREACHABLE_COUNTS.pop(host, None)
        raise


def _run_on(host: str, args: list, stdin_text: str = "") -> str:
    """Run this script with `args` on another host over ssh and return the last line it prints. An orchestrator's
    session can be reached only from the host where it runs."""
    forwarded = [f"{key}={os.environ[key]}" for key in (
        "LANEMSG_RUNS_ROOT", "LANEMSG_REGISTRY", "LANEMSG_CLAUDE_SESSIONS", "LANEMSG_NOTE_HOLD_S",
        "LANEMSG_RELAY_TIMEOUT_S", "LANEMSG_SCAN_TIMEOUT_S", "LANEMSG_PARALLELISM",
        "LANEMSG_COALESCE_S", "LANEMSG_COALESCE_DIR", "LANEMSG_AGY_RELAY_DIR") if key in os.environ]
    remote = shlex.join(["env", *forwarded, sys.executable, "-B", "-I", str(SELF), *args])
    try:
        result = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectionAttempts=1",
                                 "-o", f"ConnectTimeout={max(1, int(RELAY_TIMEOUT_S))}",
                                 "-o", "ServerAliveInterval=2", "-o", "ServerAliveCountMax=2", host, remote],
                                input=stdin_text, capture_output=True, text=True, timeout=RELAY_TIMEOUT_S)
        if result.returncode:
            raise OSError(result.stderr.strip()[-300:] or f"ssh exited with status {result.returncode}")
        _UNREACHABLE_COUNTS.pop(host, None)
        return result.stdout.strip().splitlines()[-1]
    except (OSError, subprocess.TimeoutExpired, IndexError) as exc:
        raise OSError(f"relay to {host} failed: {exc}") from exc


def relay_push(mailbox: Mailbox, host: str, min_age_s: float, flush: bool = False, coalesce: bool = False) -> list:
    """Run the push on the orchestrator's host."""
    line = run_on(host, ["push", "--min-age", str(min_age_s), *(["--flush"] if flush else []),
                         *(["--coalesce"] if coalesce else []), str(mailbox.path.resolve())])
    try:
        return json.loads(line)
    except ValueError as exc:
        raise OSError(f"relay to {host} failed: unexpected reply {line[:200]!r}") from exc


def parse_target(value: str) -> dict:
    """An orchestrator named by hand: `[claude:|codex:|agy:]<session id or Claude session name>[@<host>]`."""
    agent, _, rest = value.partition(":") if value.startswith(("claude:", "codex:", "agy:")) else ("claude", "", value)
    reference, _, host = rest.partition("@")
    key = "session_id" if agent in ("codex", "agy") or (len(reference) == 36 and reference.count("-") == 4) else "name"
    return {"agent": agent, key: reference, **({"host": host} if host else {})}


def describe(sender: dict) -> str:
    if sender.get("agent") in ("claude", "codex", "agy"):
        return f"orchestrator {sender.get('name') or sender['agent'] + ' session ' + str(sender.get('session_id'))}"
    if sender.get("agent") == "lane":
        return f"lane {sender.get('lane')} (attempt {sender.get('attempt')})"
    if sender.get("agent") == "file":
        return f"orchestrator (file {sender.get('file')})"
    return "orchestrator"


class Mailbox:
    def __init__(self, path, lane=None):
        self.path = Path(path)
        self._depth = 0
        self._lane = lane

    def dir(self, queue: str, state: str) -> Path:
        return self.path / queue / state

    @property
    def lane(self) -> dict:
        if self._lane is None:
            self._lane = read_json(self.path / "lane.json", {})
        return self._lane

    def create(self, name: str, run_root: Path) -> Mailbox:
        for queue in ("inbox", "outbox"):
            for state in ("tmp", "new", "cur", "done"):
                self.dir(queue, state).mkdir(parents=True, exist_ok=True)
        (self.path / "attempts").mkdir(exist_ok=True)
        lane_dir = self.path.parent.resolve()
        key = lane_key(lane_dir)
        info = {"key": key, "hash": hashlib.sha1(key.encode()).hexdigest()[:8], "name": name,
                "lane_dir": str(lane_dir), "run_root": str(Path(run_root).resolve()), "mail": str(self.path.resolve())}
        if self.lane != info:
            write_atomic(self.path / "lane.json", json.dumps(info, indent=2) + "\n")
        self._lane = info
        return self

    def log(self, event: str, **fields) -> None:
        line = json.dumps({"t": utc_now(), "event": event, **fields}) + "\n"
        descriptor = os.open(self.path / "events.jsonl", os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            os.write(descriptor, line.encode())
        finally:
            os.close(descriptor)

    @contextmanager
    def locked(self):
        if self._depth:
            self._depth += 1
            try:
                yield
            finally:
                self._depth -= 1
            return
        with open(self.path / ".lock", "a") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            self._depth = 1
            try:
                yield
            finally:
                self._depth = 0

    def state(self) -> dict:
        return read_json(self.path / "state.json", {})

    def update_state(self, change):
        with self.locked():
            state = self.state()
            result = change(state)
            write_atomic(self.path / "state.json", json.dumps(state, indent=1) + "\n")
            return result

    def write(self, queue: str, kind: str, body: str, sender: dict, reply_to: str | None = None,
              quote: str | None = None, hold: bool = False, wait: bool = False, **extra) -> dict:
        message = self.message(queue, kind, body, sender, reply_to, quote, hold, wait, **extra)
        self.publish(message)
        return message

    def message(self, queue: str, kind: str, body: str, sender: dict, reply_to: str | None = None,
                quote: str | None = None, hold: bool = False, wait: bool = False, **extra) -> dict:
        lane = self.lane
        stamp = datetime.now(timezone.utc)
        while True:
            message_id = f"{lane['hash']}-{stamp:%Y%m%dT%H%M%S}-{os.urandom(3).hex()}"
            temporary = self.dir(queue, "tmp") / f"{message_id}.json"
            try:
                descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
            except FileExistsError:
                continue
            if any((self.dir(queue, state) / f"{message_id}.json").exists() for state in ("new", "cur", "done")):
                os.close(descriptor)
                quarantine = self.dir(queue, "tmp") / "_quarantine"
                quarantine.mkdir(exist_ok=True)
                os.replace(temporary, quarantine / f"{message_id}.{time.time_ns()}")
            else:
                break
        message = {"id": message_id, "kind": kind,
                   "queue": queue, "lane": lane["key"], "sender": sender, "body": body, "reply_to": reply_to,
                   "quote": quote, "created": stamp.strftime("%Y-%m-%d %H:%M:%SZ"), "created_ts": stamp.timestamp()}
        message.update({flag: True for flag, value in (("hold", hold), ("wait", wait)) if value})
        message.update(extra)
        with os.fdopen(descriptor, "w") as stream:
            stream.write(json.dumps(message, indent=1) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        return message

    def publish(self, message: dict) -> None:
        """Publish a complete envelope. A reply journal can safely finish this after a crash."""
        queue, message_id = message["queue"], message["id"]
        if any((self.dir(queue, state) / f"{message_id}.json").exists() for state in ("new", "cur", "done")):
            return
        path = self.dir(queue, "new") / f"{message_id}.json"
        temporary = self.dir(queue, "tmp") / f"{message_id}.json"
        if not temporary.exists():
            write_atomic(temporary, json.dumps(message, indent=1) + "\n")
        retrying(lambda: os.rename(temporary, path))
        sync_dir(path.parent)
        sync_dir(temporary.parent)
        try:
            self.log("sent", id=message_id, queue=queue, kind=message["kind"],
                     reply_to=message.get("reply_to"), sender=message["sender"])
        except OSError as exc:
            print(f"lanemsg: {message_id} is queued; event logging failed: {exc}", file=sys.stderr)

    def count(self, queue: str, state: str) -> int:
        try:
            with os.scandir(self.dir(queue, state)) as entries:
                return sum(entry.name.endswith(".json") for entry in entries)
        except FileNotFoundError:
            return 0

    def has(self, queue: str, state: str) -> bool:
        try:
            with os.scandir(self.dir(queue, state)) as entries:
                return any(entry.name.endswith(".json") for entry in entries)
        except FileNotFoundError:
            return False

    def list(self, queue: str, states=("new", "cur")) -> list:
        items = []
        for state in states:
            try:
                entries = list(os.scandir(self.dir(queue, state)))
            except FileNotFoundError:
                continue
            for entry in entries:
                message = read_record(Path(entry.path)) if entry.name.endswith(".json") else None
                if message:
                    items.append((state, message))
        return sorted(items, key=lambda item: (item[1].get("created_ts", 0), item[1]["id"]))

    def find(self, message_id: str):
        for queue in ("inbox", "outbox"):
            for state in ("new", "cur", "done"):
                path = self.dir(queue, state) / f"{message_id}.json"
                if path.exists():
                    message = read_record(path)
                    if message:
                        return queue, state, message
        return None

    def move(self, message_id: str, queue: str, to_state: str, from_states=("new", "cur")) -> bool:
        for state in from_states:
            if state == to_state:
                continue
            try:
                retrying(lambda: os.rename(self.dir(queue, state) / f"{message_id}.json",
                                           self.dir(queue, to_state) / f"{message_id}.json"))
                sync_dir(self.dir(queue, to_state))
                sync_dir(self.dir(queue, state))
                return True
            except FileNotFoundError:
                continue
        return False

    def session_for(self, attempt) -> str | None:
        return (read_json(self.path / "attempts" / f"{attempt}.json") or {}).get("session_id")

    def reset_binding(self, attempt) -> None:
        """Set aside a binding left by an earlier run that reused this attempt number."""
        path = self.path / "attempts" / f"{attempt}.json"
        if path.exists():
            os.replace(path, path.with_name(f"{attempt}.stale-{int(time.time())}.json.old"))

    def reserve_attempt(self) -> int:
        """Claim the next unused attempt number; O_EXCL gives concurrent launches different numbers."""
        names = (re.fullmatch(r"(\d+)\.(json|launch)", path.name) for path in (self.path / "attempts").iterdir())
        attempt = max((int(match.group(1)) for match in names if match), default=0) + 1
        while True:
            try:
                os.close(os.open(self.path / "attempts" / f"{attempt}.launch", os.O_CREAT | os.O_EXCL | os.O_WRONLY))
                return attempt
            except FileExistsError:
                attempt += 1

    def bind(self, attempt, session_id: str) -> bool:
        """Bind the attempt to the first session that reports in; True if this session owns the attempt."""
        if not session_id:
            return False
        path = self.path / "attempts" / f"{attempt}.json"
        if not path.exists():
            temporary = path.with_name(f".{attempt}.{os.getpid()}.tmp")
            temporary.write_text(json.dumps({"session_id": session_id, "bound": utc_now(),
                                             "devin_pid": os.getppid()}) + "\n")
            try:
                os.link(temporary, path)
            except FileExistsError:
                pass
            else:
                self.log("session_bound", attempt=str(attempt), session=session_id)
            finally:
                quarantine = path.parent / "_quarantine"
                quarantine.mkdir(exist_ok=True)
                os.replace(temporary, quarantine / f"{temporary.name}.{time.time_ns()}")
        return self.session_for(attempt) == session_id

    def orchestrator(self) -> dict | None:
        return read_record(self.path / "orchestrator.json")

    def set_orchestrator(self, target: dict, how: str) -> None:
        target = {key: target[key] for key in ("agent", "session_id", "thread_id", "name", "host", "pid")
                  if target.get(key)}
        current = self.orchestrator() or {}
        if all(current.get(key) == value for key, value in target.items()):
            return
        write_atomic(self.path / "orchestrator.json", json.dumps({**target, "set_by": how, "set_at": utc_now()}) + "\n")
        self.log("orchestrator_set", how=how, **target)

    def deliver(self, attempt, session_id: str | None, how: str) -> list:
        """Claim the lane's undelivered messages for this session, oldest first."""
        def _deliver_state(message: dict) -> str:
            if message["kind"] == "reply":
                return "done"
            if message["kind"] == "note" and not message.get("ack") and (message.get("sender") or {}).get("agent") != "file":
                return "done"
            return "cur"
        delivered = [message for _, message in self.list("inbox", ("new",))
                     if self.move(message["id"], "inbox", _deliver_state(message), ("new",))]
        if delivered:
            def record(state):
                for message in delivered:
                    state.setdefault("delivered", {})[message["id"]] = {
                        "session": session_id, "attempt": str(attempt), "at": utc_now(), "how": how}
            self.update_state(record)
            for message in delivered:
                self.log("delivered", id=message["id"], kind=message["kind"], session=session_id,
                         attempt=str(attempt), how=how)
        return delivered

    def open_for_lane(self) -> list:
        return [message for _, message in self.list("inbox", ("cur",))]

    def open_questions(self) -> list:
        return [message for _, message in self.list("outbox") if message["kind"] == "ask"]


def recipient_threads(mailbox: Mailbox, message: dict, target: dict) -> list:
    """Threads of the orchestrator's session that should get the message before its main thread does: the thread
    that asked the question the message answers, then the thread that launched the lane."""
    asked = mailbox.find(message["reply_to"]) if message.get("reply_to") else None
    asker = (asked[2].get("sender") or {}) if asked else {}
    threads = [asker.get("thread_id") if asker.get("session_id") == target.get("session_id") else None,
               target.get("thread_id")]
    return [thread for thread in dict.fromkeys(threads) if thread and thread != target.get("session_id")]


def held(message: dict, now: float) -> bool:
    """A routine lane note waits until another message goes out or NOTE_HOLD_S has passed."""
    return bool(message.get("hold")) and now - message.get("created_ts", 0) < NOTE_HOLD_S


def post_receipted(path: Path, record: dict, post) -> dict:
    """The caller holds the delivery lock. Retain uncertain posts instead of replaying them."""
    if record["status"] == "posting":
        record.update(status="uncertain", error="delivery stopped after recording its intent; "
                      "check the receiving session before acknowledging this message")
        write_atomic(path, json.dumps(record, indent=1) + "\n")
    if record["status"] in ("delivered", "uncertain"):
        return record
    record.update(status="posting", attempts=record.get("attempts", 0) + 1, updated=utc_now())
    write_atomic(path, json.dumps(record, indent=1) + "\n")
    try:
        response = post()
    except DeliveryUncertain as exc:
        record.update(status="uncertain", error=str(exc))
    except OSError as exc:
        record.update(status="pending", error=str(exc))
    except Exception as exc:
        record.update(status="uncertain", error=f"{type(exc).__name__}: {exc}")
    else:
        record.update(status="delivered", response=str(response)[:300], error=None)
    record["updated"] = utc_now()
    write_atomic(path, json.dumps(record, indent=1) + "\n")
    return record


def push_failure(mailbox: Mailbox, messages: list, error: str, target) -> None:
    def record(state):
        failures = state.setdefault("push_failures", {})
        for message in messages:
            if failures.get(message["id"]) != error:
                failures[message["id"]] = error
                mailbox.log("push_failed", id=message["id"], error=error, target=target)
    mailbox.update_state(record)


def coalesce_key(target: dict, threads: list) -> str:
    fields = [target.get("agent"), target.get("session_id"), target.get("name"), list(threads)]
    return hashlib.sha256(json.dumps(fields).encode()).hexdigest()[:24]


def coalesce_bucket(target: dict, threads: list) -> Path:
    return coalesce_root() / coalesce_key(target, threads)


def _archive_coalesce_pending(pending_file: Path, bucket: Path) -> None:
    done_dir = bucket / "done"
    done_dir.mkdir(parents=True, exist_ok=True)
    try:
        os.replace(pending_file, done_dir / f"{pending_file.stem}.{time.time_ns()}.json")
    except FileNotFoundError:
        pass


def _write_coalesce_pending(bucket: Path, mailbox: Mailbox, target: dict, threads: list,
                            flush: bool = False, min_age_s: float = 0.0, urgent: bool = False) -> Path:
    root = coalesce_root()
    root.mkdir(parents=True, exist_ok=True)
    os.chmod(root, 0o700)
    for directory in (bucket, bucket / "pending", bucket / "done"):
        directory.mkdir(parents=True, exist_ok=True)
        os.chmod(directory, 0o700)
    target_path = bucket / "target.json"
    if not target_path.exists():
        write_atomic(target_path, json.dumps({"target": target, "threads": list(threads)}, indent=1) + "\n")
    pending_path = bucket / "pending" / f"{mailbox.lane['hash']}.json"
    existing = read_record(pending_path)
    effective_flush = bool(flush or (existing and existing.get("flush")))
    effective_urgent = bool(urgent or (existing and existing.get("urgent")))
    effective_min_age = (min(float(min_age_s), float(existing["min_age_s"]))
                         if existing and "min_age_s" in existing else float(min_age_s))
    write_atomic(pending_path, json.dumps({
        "mail": str(mailbox.path.resolve()),
        "flush": effective_flush,
        "urgent": effective_urgent,
        "min_age_s": effective_min_age,
        "queued_at": time.time(),
    }, indent=1) + "\n")
    return pending_path


def enqueue_coalesce(mailbox: Mailbox, target: dict, threads: list, flush: bool = False,
                     min_age_s: float = 0.0) -> str:
    bucket = coalesce_bucket(target, threads)
    _write_coalesce_pending(bucket, mailbox, target, threads, flush=flush, min_age_s=min_age_s, urgent=False)
    already_running = False
    try:
        with open(bucket / ".flusher.lock", "a+") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                already_running = True
            else:
                fcntl.flock(handle, fcntl.LOCK_UN)
    except OSError:
        pass
    if not already_running:
        subprocess.Popen(
            [sys.executable, "-B", "-I", str(SELF), "flush-coalesce",
             "--bucket", str(bucket), "--delay", str(COALESCE_S), "--retry-for", str(RETRY_FOR_S)],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            close_fds=True, start_new_session=True,
        )
    return COALESCED_SENTINEL


def flush_coalesce_bucket(bucket: Path, delay_s: float = 0.0, retry_for_s: float = 0.0,
                          lock_timeout_s: float = 0.0) -> list:
    if not bucket.exists():
        return []
    deadline = time.monotonic() + max(0.0, retry_for_s)
    all_pushed = []
    first_pass = True
    while True:
        retry_delay = RETRY_DELAY_S
        had_error = False
        try:
            with file_lock(bucket / ".flusher.lock", timeout_s=lock_timeout_s):
                while True:
                    pending_files = sorted((bucket / "pending").glob("*.json"))
                    if not pending_files:
                        break
                    if first_pass and delay_s > 0:
                        urgent_present = any((read_json(p) or {}).get("urgent") for p in pending_files)
                        if not urgent_present:
                            wake_path = bucket / ".wake"
                            before_wake = read_text(wake_path)
                            sleep_end = time.monotonic() + delay_s
                            while time.monotonic() < sleep_end:
                                if read_text(wake_path) != before_wake:
                                    break
                                time.sleep(min(0.05, max(0.0, sleep_end - time.monotonic())))
                    first_pass = False
                    target_info = read_record(bucket / "target.json")
                    if not target_info or not target_info.get("target"):
                        break
                    target = target_info["target"]
                    threads = target_info.get("threads") or []
                    pending_files = sorted((bucket / "pending").glob("*.json"))
                    if not pending_files:
                        break
                    entries_by_mail = {}
                    for pfile in pending_files:
                        entry = read_record(pfile)
                        if not entry or not entry.get("mail"):
                            _archive_coalesce_pending(pfile, bucket)
                            continue
                        mail_key = str(Path(entry["mail"]).resolve())
                        prev = entries_by_mail.get(mail_key)
                        if prev:
                            prev_file, prev_entry = prev
                            entry["flush"] = bool(entry.get("flush") or prev_entry.get("flush"))
                            entry["min_age_s"] = min(float(entry.get("min_age_s", 0.0)),
                                                     float(prev_entry.get("min_age_s", 0.0)))
                            _archive_coalesce_pending(prev_file, bucket)
                        entries_by_mail[mail_key] = (pfile, entry)
                    ordered = sorted(entries_by_mail.items(), key=lambda kv: kv[0])
                    if not ordered:
                        break
                    participating = []
                    with ExitStack() as stack:
                        locked_items = []
                        for mail_key, (pfile, entry) in ordered:
                            mailbox = Mailbox(Path(mail_key))
                            try:
                                stack.enter_context(file_lock(mailbox.path / ".push.lock", timeout_s=2.0))
                            except LaneError as exc:
                                if str(exc).startswith("busy:"):
                                    continue
                                raise
                            locked_items.append((mailbox, pfile, entry))
                        for mailbox, pfile, entry in locked_items:
                            directory = mailbox.path / "delivery"
                            directory.mkdir(exist_ok=True)
                            current_path = directory / "current.json"
                            record = read_record(current_path)
                            if record:
                                found = [mailbox.find(mid) for mid in record["ids"]]
                                if any(item is None for item in found):
                                    raise LaneError(f"a delivery journal names a missing message: {current_path}")
                                batch = [item[2] for item in found]
                                if record["status"] == "posting":
                                    post_receipted(current_path, record, lambda: "")
                                    push_failure(mailbox, batch, record.get("error", "delivery uncertain"),
                                                 record.get("target"))
                                    _archive_coalesce_pending(pfile, bucket)
                                    continue
                                if record["status"] == "uncertain":
                                    _archive_coalesce_pending(pfile, bucket)
                                    continue
                                if record["status"] in ("delivered", "acknowledged") or all(item[1] != "new" for item in found):
                                    if record["status"] == "delivered":
                                        for msg in batch:
                                            if mailbox.move(msg["id"], "outbox",
                                                            "cur" if msg["kind"] == "ask" else "done", ("new",)):
                                                mailbox.log("pushed", id=msg["id"], target=record["target"],
                                                            response=record.get("response", record["status"]))
                                                all_pushed.append(msg["id"])
                                        mailbox.update_state(lambda state, b=batch: [
                                            state.setdefault("push_failures", {}).pop(m["id"], None) for m in b])
                                    else:
                                        record["status"] = "acknowledged"
                                    write_atomic(current_path, json.dumps(record, indent=1) + "\n")
                                    os.replace(current_path, directory / f"{record['ids'][0]}.json")
                                    sync_dir(directory)
                                    record = None
                                else:
                                    cur_target = mailbox.orchestrator()
                                    if cur_target != record["target"]:
                                        record.update(
                                            target=cur_target,
                                            threads=recipient_threads(mailbox, batch[0], cur_target) if cur_target else [],
                                        )
                                    if record["target"] != target or (record.get("threads") or []) != threads:
                                        _archive_coalesce_pending(pfile, bucket)
                                        continue
                                    participating.append({
                                        "mailbox": mailbox, "dir": directory, "current": current_path,
                                        "record": record, "batch": batch, "pending": pfile, "entry": entry,
                                    })
                                    continue
                            now = time.time()
                            min_age = float(entry.get("min_age_s", 0.0))
                            flush_flag = bool(entry.get("flush"))
                            due = [m for _, m in mailbox.list("outbox", ("new",))
                                   if now - m.get("created_ts", 0) >= min_age]
                            if not due or (not flush_flag and all(held(m, now) for m in due)):
                                _archive_coalesce_pending(pfile, bucket)
                                continue
                            cur_target = mailbox.orchestrator()
                            if cur_target != target or recipient_threads(mailbox, due[0], cur_target) != threads:
                                _archive_coalesce_pending(pfile, bucket)
                                continue
                            batch = list(itertools.takewhile(
                                lambda m: recipient_threads(mailbox, m, cur_target) == threads, due))
                            record = {
                                "ids": [m["id"] for m in batch],
                                "target": target,
                                "threads": threads,
                                "text": "\n\n".join(format_for_orchestrator(m, mailbox) for m in batch),
                                "status": "pending",
                                "attempts": 0,
                            }
                            participating.append({
                                "mailbox": mailbox, "dir": directory, "current": current_path,
                                "record": record, "batch": batch, "pending": pfile, "entry": entry,
                            })
                        if not participating:
                            break
                        combined_text = "\n\n".join(item["record"]["text"] for item in participating)
                        for item in participating:
                            rec = item["record"]
                            rec.update(status="posting", attempts=rec.get("attempts", 0) + 1, updated=utc_now())
                            write_atomic(item["current"], json.dumps(rec, indent=1) + "\n")
                        try:
                            response = post_to_orchestrator(target, combined_text,
                                                            participating[0]["record"]["ids"][0], threads)
                        except DeliveryUncertain as exc:
                            err = str(exc)
                            for item in participating:
                                rec = item["record"]
                                rec.update(status="uncertain", error=err, updated=utc_now())
                                write_atomic(item["current"], json.dumps(rec, indent=1) + "\n")
                                push_failure(item["mailbox"], item["batch"], err, target)
                                _archive_coalesce_pending(item["pending"], bucket)
                            had_error = True
                            break
                        except OSError as exc:
                            err = str(exc)
                            for item in participating:
                                rec = item["record"]
                                rec.update(status="pending", error=err, updated=utc_now())
                                write_atomic(item["current"], json.dumps(rec, indent=1) + "\n")
                                push_failure(item["mailbox"], item["batch"], err, target)
                            had_error = True
                            response = None
                        except Exception as exc:
                            err = f"{type(exc).__name__}: {exc}"
                            for item in participating:
                                rec = item["record"]
                                rec.update(status="uncertain", error=err, updated=utc_now())
                                write_atomic(item["current"], json.dumps(rec, indent=1) + "\n")
                                push_failure(item["mailbox"], item["batch"], err, target)
                                _archive_coalesce_pending(item["pending"], bucket)
                            had_error = True
                            break
                        else:
                            coalesced_n = len(participating)
                            for item in participating:
                                rec, mb, bch = item["record"], item["mailbox"], item["batch"]
                                rec.update(status="delivered", response=str(response)[:300], error=None, updated=utc_now())
                                write_atomic(item["current"], json.dumps(rec, indent=1) + "\n")
                                os.replace(item["current"], item["dir"] / f"{rec['ids'][0]}.json")
                                sync_dir(item["dir"])
                                extra_log = {"coalesced_lanes": coalesced_n} if coalesced_n > 1 else {}
                                for msg in bch:
                                    mb.move(msg["id"], "outbox", "cur" if msg["kind"] == "ask" else "done", ("new",))
                                    mb.log("pushed", id=msg["id"], target=target,
                                           response=rec.get("response", rec["status"]), **extra_log)
                                    all_pushed.append(msg["id"])
                                mb.update_state(lambda state, mids=[m["id"] for m in bch]: [
                                    state.setdefault("push_failures", {}).pop(mid, None) for mid in mids])
                                rem_now = time.time()
                                rem_min = float(item["entry"].get("min_age_s", 0.0))
                                rem_due = [m for _, m in mb.list("outbox", ("new",))
                                           if rem_now - m.get("created_ts", 0) >= rem_min]
                                if not rem_due or (not item["entry"].get("flush") and all(held(m, rem_now) for m in rem_due)):
                                    _archive_coalesce_pending(item["pending"], bucket)
                            continue
                    if had_error:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        time.sleep(min(retry_delay, remaining))
                        retry_delay = min(30.0, retry_delay * 2)
        except LaneError as exc:
            if str(exc).startswith("busy:"):
                return all_pushed
            raise
        if had_error or not any((bucket / "pending").glob("*.json")):
            return all_pushed
    return all_pushed


def push_pending(mailbox: Mailbox, min_age_s: float = 0.0, relay: bool = True, flush: bool = False,
                 coalesce: bool = False) -> list:
    """Deliver ordered batches with durable receipts, outside the shared state lock."""
    if not mailbox.has("outbox", "new"):
        return []
    now = time.time()
    due = [message for _, message in mailbox.list("outbox", ("new",))
           if now - message.get("created_ts", 0) >= min_age_s]
    if not due or (not flush and all(held(message, now) for message in due)):
        return []
    target = mailbox.orchestrator()
    host = (target or {}).get("host")
    urgent = any(message.get("wait") for message in due)
    use_coalesce = bool(coalesce and not urgent and COALESCE_S > 0)
    if relay and host and host != socket.gethostname():
        try:
            return relay_push(mailbox, host, min_age_s, flush, coalesce=use_coalesce)
        except OSError as exc:
            push_failure(mailbox, [m for _, m in mailbox.list("outbox", ("new",))], str(exc), target)
            return []
    if target:
        threads0 = recipient_threads(mailbox, due[0], target)
        if use_coalesce:
            enqueue_coalesce(mailbox, target, threads0, flush=flush, min_age_s=min_age_s)
            return [COALESCED_SENTINEL]
        bucket = coalesce_bucket(target, threads0)
        pending_dir = bucket / "pending"
        if pending_dir.exists() and any(pending_dir.glob("*.json")):
            candidate_ids = [m["id"] for m in due]
            _write_coalesce_pending(bucket, mailbox, target, threads0, flush=flush,
                                    min_age_s=min_age_s, urgent=True)
            write_atomic(bucket / ".wake", f"{time.time_ns()}\n")
            flushed = flush_coalesce_bucket(bucket, delay_s=0.0, retry_for_s=0.0, lock_timeout_s=2.0)
            mine = [mid for mid in candidate_ids
                    if mid in flushed or (mailbox.find(mid) or ("", "new", None))[1] != "new"]
            if mine and not mailbox.has("outbox", "new"):
                return mine
    directory = mailbox.path / "delivery"
    directory.mkdir(exist_ok=True)
    current = directory / "current.json"
    pushed = []
    try:
        with file_lock(mailbox.path / ".push.lock"):
            while True:
                record = read_record(current)
                if record:
                    found = [mailbox.find(message_id) for message_id in record["ids"]]
                    if any(item is None for item in found):
                        raise LaneError(f"a delivery journal names a missing message: {current}")
                    batch = [item[2] for item in found]
                    if all(item[1] != "new" for item in found):
                        record["status"] = "acknowledged"
                    elif record["status"] == "pending" and target != record["target"]:
                        record.update(target=target, threads=recipient_threads(mailbox, batch[0], target)
                                      if target else [])
                else:
                    now = time.time()
                    due = [message for _, message in mailbox.list("outbox", ("new",))
                           if now - message.get("created_ts", 0) >= min_age_s]
                    if not due or (not flush and all(held(message, now) for message in due)):
                        break
                    # Group only adjacent destinations so A, B, A stays in creation order.
                    threads = recipient_threads(mailbox, due[0], target) if target else []
                    batch = list(itertools.takewhile(
                        lambda message: (recipient_threads(mailbox, message, target) if target else []) == threads, due))
                    record = {"ids": [m["id"] for m in batch], "target": target, "threads": threads,
                              "text": "\n\n".join(format_for_orchestrator(m, mailbox) for m in batch),
                              "status": "pending", "attempts": 0}
                if record["status"] not in ("delivered", "acknowledged"):
                    def post():
                        if not record["target"]:
                            raise OSError("no orchestrator session is registered for this lane")
                        return post_to_orchestrator(record["target"], record["text"], record["ids"][0],
                                                    record["threads"])
                    record = post_receipted(current, record, post)
                if record["status"] not in ("delivered", "acknowledged"):
                    push_failure(mailbox, batch, record.get("error", "delivery pending"), record["target"])
                    break
                for message in batch:
                    mailbox.move(message["id"], "outbox", "cur" if message["kind"] == "ask" else "done", ("new",))
                    mailbox.log("pushed", id=message["id"], target=record["target"],
                                response=record.get("response", record["status"]))
                    pushed.append(message["id"])
                if current.exists():
                    write_atomic(current, json.dumps(record, indent=1) + "\n")
                    os.replace(current, directory / f"{record['ids'][0]}.json")
                    sync_dir(directory)
            if pushed:
                mailbox.update_state(lambda state: [state.setdefault("push_failures", {}).pop(mid, None)
                                                    for mid in pushed])
    except LaneError as exc:
        if not str(exc).startswith("busy:"):
            raise
    return pushed


def notes_due(mailbox: Mailbox) -> bool:
    """True when the lane's oldest undelivered message has waited NOTE_HOLD_S, checked at most once per
    HOOK_PUSH_INTERVAL_S. Message ids carry their UTC creation time, so the check reads no message files."""
    try:
        with os.scandir(mailbox.dir("outbox", "new")) as entries:
            stamps = [entry.name.split("-")[1] for entry in entries if entry.name.endswith(".json")]
    except (FileNotFoundError, IndexError):
        return False
    marker = mailbox.path / ".hook_push"
    try:
        if not stamps or time.time() - marker.stat().st_mtime < HOOK_PUSH_INTERVAL_S:
            return False
    except FileNotFoundError:
        pass
    try:
        oldest = datetime.strptime(min(stamps), "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc).timestamp()
    except ValueError:
        oldest = 0.0
    if time.time() - oldest < NOTE_HOLD_S:
        return False
    marker.touch()
    return True


def push_quietly(mailbox: Mailbox, flush: bool = False) -> None:
    """Hooks enqueue delivery work; local sessions can block just as remote sessions can."""
    try:
        start_delivery(mailbox, flush=flush)
    except Exception:
        mailbox.log("push_failed", error=traceback.format_exc()[-300:])


def heartbeat_file(mailbox: Mailbox, explicit: str | None) -> Path | None:
    """The file a waiting lane keeps fresh: the one named on the command line, else the lane's
    out/HEARTBEAT.log when it exists (the file lane watchdogs read)."""
    if explicit:
        return Path(explicit)
    default = Path(mailbox.lane.get("lane_dir") or mailbox.path.parent) / "out" / "HEARTBEAT.log"
    return default if default.exists() else None


def claim_answer(mailbox: Mailbox, attempt, question_id: str, reply_id: str) -> str | None:
    """The answer's text, claimed for this session so the hooks do not deliver it a second time."""
    found = mailbox.find(reply_id)
    if not found:
        return None
    _, state, message = found
    note = " (your context may already show it)"
    if state == "new" and mailbox.move(reply_id, "inbox", "done", ("new",)):
        session = mailbox.session_for(attempt)
        mailbox.update_state(lambda current: current.setdefault("delivered", {}).__setitem__(
            reply_id, {"session": session, "attempt": str(attempt), "at": utc_now(), "how": "ask --wait"}))
        mailbox.log("delivered", id=reply_id, kind="reply", session=session, attempt=str(attempt), how="ask --wait")
        note = ""
    return f"ANSWER from {describe(message['sender'])} to your question {question_id}{note}:\n{clip(message['body'])}"


def read_answer(mailbox: Mailbox, attempt, question_id: str, reply_id: str) -> str | None:
    """claim_answer for a sandboxed Codex lane, which cannot move files: the lane's hook records the claim."""
    found = mailbox.find(reply_id)
    if not found:
        return None
    request = proxy_request(mailbox, attempt, ["claim", question_id, reply_id])
    return f"ANSWER from {describe(found[2]['sender'])} to your question {question_id}:\n" \
           f"{clip(found[2]['body'])}\n{request}"


def wait_for_answer(mailbox: Mailbox, attempt, question_id: str, timeout_s: float, heartbeat: Path | None,
                    proxy: bool = False) -> str:
    """Block until the orchestrator answers, then return the answer. While waiting, keep the waiter marker fresh
    (it tells `reply` that the lane needs no relaunch) and append to the lane's heartbeat file; a sandboxed Codex
    lane (proxy) only reads."""
    waiting, answered = mailbox.path / "waiting" / question_id, mailbox.path / "answered" / question_id
    if proxy:
        heartbeat = None
    else:
        waiting.parent.mkdir(exist_ok=True)
    try:
        previous, restore = signal.signal(signal.SIGTERM, lambda *_: sys.exit(143)), True
    except ValueError:
        previous, restore = None, False
    start, marked, beat = time.time(), 0.0, 0.0
    try:
        while True:
            now = time.time()
            if not proxy and now - marked >= WAITER_FRESH_S / 4:
                waiting.touch()
                marked = now
            if heartbeat and now - beat >= WAIT_HEARTBEAT_S:
                with open(heartbeat, "a") as stream:
                    stream.write(f"{utc_now()} | waiting for the orchestrator's answer to {question_id}\n")
                beat = now
            reply_id = read_text(answered)
            claim = read_answer if proxy else claim_answer
            answer = claim(mailbox, attempt, question_id, reply_id) if reply_id else None
            if answer:
                return answer
            if now - start >= timeout_s:
                raise LaneError(f"no answer after {span(timeout_s)}; question {question_id} stays open. "
                                f"{answered} appears when the orchestrator answers, and the answer also reaches your "
                                "next session. Continue with other work, or record your progress and end your turn "
                                "as your brief directs.")
            time.sleep(WAIT_POLL_S)
    finally:
        if restore:
            signal.signal(signal.SIGTERM, previous)
        try:
            os.utime(waiting, (0, 0))
        except OSError:
            pass


def describe_short(sender: dict) -> str:
    agent = sender.get("agent")
    if agent in ("claude", "codex", "agy"):
        return sender.get("name") or f"orch {agent}"
    if agent == "file":
        return f"file {sender.get('file')}"
    if agent == "lane":
        return f"lane {sender.get('lane')}#{sender.get('attempt')}"
    return "orch"


def format_for_lane(messages: list, header: str) -> str:
    lines = [header]
    for message in messages:
        lines.append(f"--- {message['kind'].upper()} {message['id']} ({describe_short(message['sender'])})")
        if message.get("reply_to"):
            lines.append(f"(re {message['reply_to']}: \"{clip(message.get('quote') or '', 80)}\")")
        lines.append(clip(message["body"]))
        if message["kind"] == "ask":
            lines.append(f">>> {command()} reply {message['id']} \"<ans>\"")
        elif message["kind"] == "note" and (message.get("ack") or (message.get("sender") or {}).get("agent") == "file"):
            lines.append(f">>> {command()} ack {message['id']}")
    return "\n".join(lines)


def format_for_orchestrator(message: dict, mailbox: Mailbox) -> str:
    """Compact on purpose: the orchestrator rereads every message on each later turn. The lane's name and the
    message id (whose prefix is the lane's hash) both work as the <lane> of `send` and `ask`."""
    lane, sender = mailbox.lane, message["sender"]
    name = lane.get("name") or lane["key"]
    att = sender.get("attempt")
    title = {"ask": "QUESTION", "note": "NOTE", "reply": "ANSWER"}[message["kind"]]
    if message["kind"] == "ask":
        wait_tag = " (waiting; no relaunch)" if message.get("wait") else ""
        head = f"[lanemsg] {title} {name}#{att}{wait_tag} | {command()} reply {message['id']}"
    elif message["kind"] == "reply" and message.get("quote"):
        head = f"[lanemsg] {title} {name}#{att} (re \"{clip(message['quote'], 80)}\") | {message['id']}"
    else:
        head = f"[lanemsg] {title} {name}#{att} | {message['id']}"
    return f"{head}\n{clip(message['body'])}"


def identity_block(mailbox: Mailbox, attempt) -> str:
    cli = command()
    if os.environ.get("LANEMSG_ENGINE", "devin") == "codex":
        return "\n".join([
            f"[lanemsg] You are lane `{mailbox.lane['key']}` (attempt {attempt}). Orchestrator messages arrive as [lanemsg] blocks.",
            f"Commands (run each alone, <{REQUEST_LIMIT // 2} chars): `{cli} reply <id> \"<ans>\"` | "
            f"`{cli} send [--now] \"<msg>\"` (held <={span(NOTE_HOLD_S)} unless --now) | "
            f"`{cli} ask \"<q>\"` then `{cli} wait` to wait <={span(WAIT_S)} (no polling) | `{cli} ack <id>` (only if prompted).",
            "Message only for questions, blockers, or final results. Put details in files; batch questions with defaults.",
        ])
    return "\n".join([
        f"[lanemsg] You are lane `{mailbox.lane['key']}` (attempt {attempt}). Orchestrator messages arrive as [lanemsg] blocks.",
        f"Commands: `{cli} reply <id> \"<ans>\"` | `{cli} send [--now] \"<msg>\"` (held <={span(NOTE_HOLD_S)} unless --now) | "
        f"`{cli} ask \"<q>\"` (`ask --wait` blocks <={span(WAIT_S)} w/ heartbeat; no polling) | `{cli} ack <id>` (only if prompted).",
        "Message only for questions, blockers, or final results. Put details in files; batch questions with defaults.",
    ])


def open_items_block(mailbox: Mailbox, session_id: str | None) -> str:
    """Open messages this session has not seen yet (all of them when session_id is None), plus the lane's
    unanswered questions. Shown messages count as delivered to the session."""
    delivered = mailbox.state().get("delivered", {})
    earlier = [message for message in mailbox.open_for_lane()
               if session_id is None or delivered.get(message["id"], {}).get("session") != session_id]
    parts = []
    if earlier:
        parts.append(format_for_lane(earlier, "[lanemsg] Still open from earlier sessions (answer or ack each one "
                                              "you have already handled):"))
        if session_id:
            def record(state):
                for message in earlier:
                    state.setdefault("delivered", {}).setdefault(message["id"], {})["session"] = session_id
            mailbox.update_state(record)
    questions = mailbox.open_questions()
    if questions:
        parts.append("[lanemsg] Your questions still waiting for the orchestrator: " + "; ".join(
            f"{question['id']}: {clip(question['body'], 300)}" for question in questions))
    return "\n".join(parts)


def subagent_hold(call: dict) -> float:
    return BACKGROUND_SUBAGENT_HOLD_S if call["background"] else FOREGROUND_SUBAGENT_HOLD_S


def subagent_running(state: dict, session_id: str) -> bool:
    """Devin subagents report hook events under the parent's session and prompt ids, so the hooks hold
    delivery while a run_subagent call is open (for a bounded time, in case its end is never reported)."""
    calls = state.get("subagents", {}).get(session_id, {})
    return any(time.time() - call["since"] < subagent_hold(call) for call in calls.values())


def track_subagent(mailbox: Mailbox, event: str, session_id: str, payload: dict) -> None:
    tool, tool_use_id = payload.get("tool_name"), payload.get("tool_use_id") or "unknown"
    tool_input = payload.get("tool_input") or {}
    output = str((payload.get("tool_response") or {}).get("output") or "")

    def change(state):
        calls, now = state.setdefault("subagents", {}).setdefault(session_id, {}), time.time()
        if event == "PreToolUse" and tool == SUBAGENT_TOOL:
            calls[tool_use_id] = {"background": False, "since": now}
        elif event == "PostToolUse" and tool == SUBAGENT_TOOL:
            calls.pop(tool_use_id, None)
            started = re.search(r"agent_id=(\w+)", output)
            if tool_input.get("is_background") and started and "completed" not in output:
                calls[f"agent:{started.group(1)}"] = {"background": True, "since": now}
        elif event == "PostToolUse" and tool_input.get("agent_id"):
            agent = str(tool_input["agent_id"])
            if re.search(rf"Subagent {re.escape(agent)}\b.*\b(completed|failed|cancel)", output):
                calls.pop(f"agent:{agent}", None)
        for key in [key for key, call in calls.items() if now - call["since"] >= subagent_hold(call)]:
            calls.pop(key)
    mailbox.update_state(change)


def run_hook(event: str, payload: dict) -> dict | None:
    mail_dir, attempt = os.environ.get("LANEMSG_DIR"), os.environ.get("LANEMSG_ATTEMPT")
    if not mail_dir or not attempt or not (Path(mail_dir) / "lane.json").exists():
        return None
    mailbox = Mailbox(Path(mail_dir))
    engine = os.environ.get("LANEMSG_ENGINE", "devin")
    cursor, codex, agy, claude = (engine == "cursor"), (engine == "codex"), (engine == "agy"), (engine == "claude")
    if agy:
        session_id = str(payload.get("conversationId") or payload.get("session_id") or "")
    elif cursor:
        session_id = str(payload.get("conversation_id") or payload.get("session_id") or "")
    else:
        session_id = str(payload.get("session_id") or "")
    if cursor and (payload.get("subagent_id") or payload.get("parent_conversation_id")):
        return None
    if claude and payload.get("agent_id"):
        return None
    subagent_call = (engine == "devin") and payload.get("tool_name") in SUBAGENT_TOOLS
    import_file_notes(mailbox)
    if event in ("PostToolUse", "PostToolUseFailure", "UserPromptSubmit", "PreInvocation") and notes_due(mailbox):
        push_quietly(mailbox)
    if codex and event == "PostToolUse":
        return codex_post_tool_use(mailbox, attempt, session_id, payload)
    was_unbound = ((agy and event == "PreInvocation") or (claude and event == "UserPromptSubmit")) \
        and mailbox.session_for(attempt) is None
    if event in ("PostToolUse", "PostToolUseFailure") and not subagent_call and not mailbox.has("inbox", "new") \
            and not mailbox.state().get("reinject", {}).get(session_id):
        return None
    if event == "PreInvocation" and not was_unbound and not mailbox.has("inbox", "new") \
            and not mailbox.state().get("reinject", {}).get(session_id):
        return None
    if not mailbox.bind(attempt, session_id):
        return None
    if event in ("PreToolUse", "PostToolUse") and subagent_call:
        track_subagent(mailbox, event, session_id, payload)
        if event == "PreToolUse":
            return None
    elif event in ("PostToolUse", "Stop") and engine == "devin" and subagent_running(mailbox.state(), session_id):
        return None
    if event in ("PostCompaction", "PostCompact"):
        mailbox.update_state(lambda state: state.setdefault("reinject", {}).__setitem__(session_id, "compact"))
        return None
    if event == "StopFailure":
        push_quietly(mailbox, flush=True)
        return None
    if event == "Stop":
        push_quietly(mailbox, flush=True)
        if cursor and payload.get("status") in ("aborted", "error"):
            return None
        if agy and payload.get("terminationReason") in AGY_STOP_SKIP_REASONS:
            return None
        return stop_decision(mailbox, attempt, session_id)
    if event == "SessionStart":
        def start(state):
            state.get("subagents", {}).pop(session_id, None)
            state.get("reinject", {}).pop(session_id, None)
            state.setdefault("identity", {})[str(attempt)] = IDENTITY_VERSION
            if cursor:
                state.setdefault("reinject", {})[session_id] = True
        mailbox.update_state(start)
        compacted = (codex or claude) and payload.get("source") in ("compact", "clear")
        if cursor:
            # sessionStart can be fire-and-forget. Leave the inbox for the next hook, which the model does read.
            text = identity_block(mailbox, attempt)
            return {"hookSpecificOutput": {"hookEventName": event, "additionalContext": text}} if text else None
        parts = [identity_block(mailbox, attempt), open_items_block(mailbox, None if compacted else session_id)]
    elif event in ("UserPromptSubmit", "PostToolUse", "PostToolUseFailure", "PreInvocation"):
        if was_unbound:
            mailbox.update_state(lambda state: state.setdefault("identity", {}).__setitem__(str(attempt), IDENTITY_VERSION))
            parts = [identity_block(mailbox, attempt), open_items_block(mailbox, session_id)]
        else:
            reinject = mailbox.update_state(lambda state: state.get("reinject", {}).pop(session_id, None))
            parts = [identity_block(mailbox, attempt),
                     open_items_block(mailbox, None if reinject == "compact" else session_id)] if reinject else []
    else:
        return None
    new = mailbox.deliver(attempt, session_id, event)
    if new:
        parts.append(format_for_lane(new, "[lanemsg] New message(s) from the orchestrator:"))
    text = "\n".join(part for part in parts if part)
    return {"hookSpecificOutput": {"hookEventName": event, "additionalContext": text}} if text else None


def codex_post_tool_use(mailbox: Mailbox, attempt, session_id: str, payload: dict) -> dict | None:
    """Codex runs this after each tool call of the lane, including its subagents' calls, which carry agent_id. It
    carries out the requests that sandboxed lanemsg commands printed, then delivers new messages to the lane's main
    thread only, so a subagent never takes the orchestrator's messages."""
    requests = lane_requests(payload)
    if not requests and not mailbox.has("inbox", "new"):
        return None
    if not mailbox.bind(attempt, session_id):
        return None
    parts = [run_requests(mailbox, attempt, requests)] if requests else []
    new = [] if payload.get("agent_id") else mailbox.deliver(attempt, session_id, "PostToolUse")
    if new:
        parts.append(format_for_lane(new, "[lanemsg] New message(s) from the orchestrator:"))
    text = "\n".join(part for part in parts if part)
    return {"hookSpecificOutput": {"hookEventName": "PostToolUse", "additionalContext": text}} if text else None


def output_strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from output_strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from output_strings(item)


def lane_requests(payload: dict) -> list:
    """The requests that sandboxed lanemsg commands of this lane attempt printed in a shell command's output."""
    if payload.get("tool_name") != "Bash":
        return []
    lane, attempt, found = os.environ.get("LANEMSG_DIR"), os.environ.get("LANEMSG_ATTEMPT"), []
    key = Mailbox(Path(lane)).lane.get("key")
    for text in output_strings(payload.get("tool_response")):
        for line in text.splitlines():
            start = line.find(REQUEST_TAG)
            if start < 0:
                continue
            try:
                request, _ = json.JSONDecoder().raw_decode(line[start + len(REQUEST_TAG):].strip())
            except ValueError:
                continue
            if isinstance(request, dict) and request.get("lane") == key and request.get("attempt") == attempt \
                    and isinstance(request.get("id"), str) and isinstance(request.get("argv"), list):
                found.append(request)
    return found


def run_requests(mailbox: Mailbox, attempt, requests: list) -> str:
    """Carry out each request once, outside the sandbox, as the lane would have run the command itself."""
    def claim(state):
        done, now = state.setdefault("requests", {}), time.time()
        for request_id in [request_id for request_id, at in done.items() if now - at > 7 * 86400]:
            done.pop(request_id)
        fresh = [request for request in requests if request["id"] not in done]
        for request in fresh:
            done[request["id"]] = now
        return fresh
    results = [run_request(mailbox, attempt, request) for request in mailbox.update_state(claim)]
    return "[lanemsg] Your lanemsg command ran outside the sandbox: " + "\n".join(results) if results else ""


def run_request(mailbox: Mailbox, attempt, request: dict) -> str:
    global IN_HOOK
    argv = [str(item) for item in request["argv"]]
    name = argv[0] if argv else ""
    IN_HOOK = True
    try:
        if name == "claim" and len(argv) == 3:
            claim_answer(mailbox, attempt, argv[1], argv[2])
            return f"recorded the answer to {argv[1]} as read"
        if name not in REQUEST_COMMANDS:
            return f"refused a request for `{name}`"
        args = build_parser().parse_args(argv)
        return {"send": lambda: cmd_send(args, "note"), "ask": lambda: cmd_send(args, "ask"),
                "reply": lambda: cmd_reply(args), "ack": lambda: cmd_ack(args)}[name]()
    except SystemExit:
        return f"lanemsg {name}: invalid arguments"
    except (LaneError, OSError, ValueError) as exc:
        return f"lanemsg {name} failed: {exc}"
    finally:
        IN_HOOK = False


def proxied() -> bool:
    """True inside a sandboxed Codex lane, whose commands cannot write the mailbox or reach the orchestrator."""
    mail = os.environ.get("LANEMSG_DIR")
    if IN_HOOK or not mail or os.environ.get("LANEMSG_ENGINE") != "codex":
        return False
    return os.environ.get("CODEX_SANDBOX_NETWORK_DISABLED") == "1" or \
        not os.access(Path(mail) / "outbox" / "tmp", os.W_OK)


def proxy_request(mailbox: Mailbox, attempt, argv: list) -> str:
    line = REQUEST_TAG + " " + json.dumps({"lane": mailbox.lane["key"], "attempt": str(attempt),
                                           "id": os.urandom(8).hex(), "argv": argv}, ensure_ascii=False)
    if len(line) > REQUEST_LIMIT:
        raise LaneError(f"the message is too long for a sandboxed Codex lane ({len(line)} of {REQUEST_LIMIT} "
                        "characters); shorten it and put details in your files or final report")
    return line


def proxy_command(args) -> str:
    """send, ask, reply, ack and inbox inside a sandboxed Codex lane: print the request that the lane's
    PostToolUse hook carries out once this command finishes."""
    mailbox, attempt = lane_context()
    name = args.command.split(":")[-1]
    if name == "inbox":
        return (open_items_block(mailbox, None) or "no open messages") + \
            "\n(new messages appear in your context after this command)"
    argv = {"send": lambda: ["send", *(["--now"] if args.now else []), "--", body_from(args.words)],
            "ask": lambda: ["ask", "--", body_from(args.words)],
            "reply": lambda: ["reply", "--", args.id, body_from(args.words)],
            "ack": lambda: ["ack", "--", args.id, *args.words]}[name]()
    then = f" Then run `{command()} wait` on its own to block until the answer arrives." \
        if name == "ask" and args.wait else ""
    return f"queued: this Codex sandbox keeps lanemsg from writing its mailbox, so the request below is carried out " \
           f"when this command finishes and the result appears in your context.{then}\n" \
           f"{proxy_request(mailbox, attempt, argv)}"


def cmd_wait(args) -> str:
    context = lane_context()
    if not context:
        raise LaneError("wait works only inside a lane")
    mailbox, attempt = context
    asked = [message["id"] for _, message in mailbox.list("outbox", ("new", "cur", "done"))
             if message["kind"] == "ask" and str(message["sender"].get("attempt")) == str(attempt)]
    question = args.id or (asked[-1] if asked else None)
    if not question:
        raise LaneError(f"you have no open question; ask one first with `{command()} ask \"<text>\"`")
    print(f"waiting up to {span(args.timeout)} for the answer to {question}", flush=True)
    return wait_for_answer(mailbox, attempt, question, args.timeout, heartbeat_file(mailbox, args.heartbeat),
                           proxy=proxied())


def stop_decision(mailbox: Mailbox, attempt, session_id: str) -> dict | None:
    def block(messages: list, header: str) -> dict:
        if os.environ.get("LANEMSG_ENGINE") in ("codex", "claude"):
            header += " Your launcher records your last message, so end by repeating your final report for your " \
                      "original task."
        return {"decision": "block", "reason": format_for_lane(messages, header)}
    new = mailbox.deliver(attempt, session_id, "Stop")
    if new:
        return block(new, "[lanemsg] New message(s) from the orchestrator arrived; handle them before you stop.")
    unanswered = [message for message in mailbox.open_for_lane() if message["kind"] == "ask"]
    if not unanswered:
        return None

    def remind(state):
        counts, due = state.setdefault("stop_reminders", {}), []
        for message in unanswered:
            if counts.get(message["id"], 0) < MAX_STOP_REMINDERS:
                counts[message["id"]] = counts.get(message["id"], 0) + 1
                due.append(message)
        return due
    due = mailbox.update_state(remind)
    if not due:
        return None
    return block(due, "[lanemsg] The orchestrator is waiting for your answer; reply before you stop.")


def present_hook(event: str, output: dict | None) -> dict | None:
    """Cursor reads `additional_context` and `followup_message`; agy reads `injectSteps` and `decision`."""
    engine = os.environ.get("LANEMSG_ENGINE", "devin")
    if engine == "agy":
        if event == "Stop":
            reason = output.get("reason") if output else None
            if output and output.get("decision") == "block" and isinstance(reason, str) and reason.strip():
                return {"decision": "continue", "reason": reason}
            return {"decision": "stop"}
        text = ((output or {}).get("hookSpecificOutput") or {}).get("additionalContext")
        if isinstance(text, str) and text:
            return {"injectSteps": [{"systemMessage": {"systemMessage": text}}]}
        return {}
    if engine != "cursor" or not output:
        return output
    if event == "Stop":
        reason = output.get("reason")
        if output.get("decision") == "block" and isinstance(reason, str) and reason.strip():
            return {"followup_message": reason}
        return None
    text = (output.get("hookSpecificOutput") or {}).get("additionalContext")
    return {"additional_context": text} if isinstance(text, str) and text else None


def hook_main(event: str, engine: str | None = None) -> int:
    previous_engine = os.environ.get("LANEMSG_ENGINE") if engine else None
    if engine:
        os.environ["LANEMSG_ENGINE"] = engine
    try:
        raw = sys.stdin.read()
        output = present_hook(event, run_hook(event, json.loads(raw) if raw.strip() else {}))
        if output is not None:
            print(json.dumps(output))
    except Exception:
        try:
            with open(Path(os.environ["LANEMSG_DIR"]) / "hook_errors.log", "a") as stream:
                stream.write(f"{utc_now()} {event}\n{traceback.format_exc()}\n")
        except Exception:
            pass
        if os.environ.get("LANEMSG_ENGINE") == "agy":
            print(json.dumps({"decision": "stop"} if event == "Stop" else {}))
    finally:
        if engine:
            if previous_engine is None:
                os.environ.pop("LANEMSG_ENGINE", None)
            else:
                os.environ["LANEMSG_ENGINE"] = previous_engine
    return 0


def import_file_notes(mailbox: Mailbox) -> None:
    """Turn ORCHESTRATOR_NOTE_*.md files (the file channel) into inbox notes. On the first scan of a mailbox,
    notes already acknowledged in HEARTBEAT (the file channel's receipt) are recorded but not sent again."""
    lane_dir = mailbox.path.parent
    try:
        mtime = lane_dir.stat().st_mtime
    except OSError:
        return
    state = mailbox.state()
    if state.get("notes_scanned_mtime") == mtime and state.get("notes_scanned_at", 0) > mtime + 2:
        return
    with mailbox.locked():
        state = mailbox.state()
        acked = ""
        if "imported_notes" not in state:
            acked = "".join(path.read_text(errors="ignore") for path in (lane_dir / "HEARTBEAT.md", lane_dir / "HEARTBEAT.log")
                            if path.exists())
        seen = state.setdefault("imported_notes", {})
        for path in sorted(lane_dir.glob("ORCHESTRATOR_NOTE_*.md")):
            if path.name in seen:
                continue
            if f"ACK {path.name}" in acked or f"ACK {path.stem}" in acked:
                seen[path.name] = "acknowledged before the mailbox existed"
            else:
                seen[path.name] = mailbox.write("inbox", "note", path.read_text().strip() or path.name,
                                                {"agent": "file", "file": path.name})["id"]
        state.update(notes_scanned_mtime=mtime, notes_scanned_at=time.time())
        write_atomic(mailbox.path / "state.json", json.dumps(state, indent=1) + "\n")


def file_channel_ack(mailbox: Mailbox, message: dict) -> None:
    """Acknowledge an imported note the way the file channel expects: an ACK line in HEARTBEAT.md."""
    if message.get("sender", {}).get("agent") == "file":
        with open(mailbox.path.parent / "HEARTBEAT.md", "a") as stream:
            stream.write(f"{utc_now()} | ACK {message['sender']['file']} {utc_now()}\n")


def register_lane(lane_dir: Path, name: str, run_root: Path, orchestrator: str = "") -> Mailbox:
    mailbox = Mailbox(Path(lane_dir) / "mail").create(name, run_root)
    import_file_notes(mailbox)
    lane = mailbox.lane
    entry = registry() / f"{lane['hash']}.json"
    if read_json(entry) != lane:
        entry.parent.mkdir(parents=True, exist_ok=True)
        write_atomic(entry, json.dumps(lane, indent=2) + "\n")
    if orchestrator and not mailbox.orchestrator():
        mailbox.set_orchestrator(parse_target(orchestrator), "lane registration")
    return mailbox


def registered_lanes() -> list:
    lanes = parallel_read(read_record, list(registry().glob("*.json")))
    return sorted((lane for lane in lanes if isinstance(lane, dict) and lane.get("key")), key=lambda lane: lane["key"])


def lane_status(lane: dict) -> str:
    lane_dir = Path(lane["lane_dir"])
    if (lane_dir / "DONE.json").exists():
        return "done"
    if (lane_dir / "FAILURE_FLAG.json").exists():
        return "failed"
    state = read_json(Path(lane["run_root"]) / "_controller" / "STATE.json") or {}
    return state.get("lanes", {}).get(lane["name"], {}).get("status", "unknown")


def resolve_lane(reference: str) -> Mailbox:
    path = Path(reference)
    if path.is_absolute() and (path / "mail" / "lane.json").exists():
        return Mailbox(path / "mail")
    # Registry filenames already index exact keys, hashes, and message-id prefixes.
    key = reference.strip("/")
    prefix = reference.split("-", 1)[0]
    digest = prefix if re.fullmatch(r"[0-9a-f]{8}", prefix) else hashlib.sha1(key.encode()).hexdigest()[:8]
    lane = read_json(registry() / f"{digest}.json")
    if lane and (prefix == lane.get("hash") or key == lane.get("key")):
        return Mailbox(lane["mail"], lane)
    direct = runs_root() / key / "mail"
    if not path.is_absolute() and "/" in key and (direct / "lane.json").exists():
        return Mailbox(direct)
    lanes = registered_lanes()
    matches = [lane for lane in lanes if reference in (lane["key"], lane["hash"])] or [
        lane for lane in lanes if lane["key"].endswith("/" + reference.strip("/")) or lane["name"] == reference]
    if len(matches) > 1:
        live = [lane for lane in matches if lane_status(lane) not in ("done", "failed")]
        matches = live if len(live) == 1 else matches
    if not matches:
        raise LaneError(f"no registered lane matches {reference!r}; list them with `{command()} lanes --all`")
    if len(matches) > 1:
        raise LaneError(f"{reference!r} matches several lanes: " + ", ".join(lane["key"] for lane in matches))
    return Mailbox(Path(matches[0]["mail"]), matches[0])


def mailbox_for_message(message_id: str) -> Mailbox:
    if message_id.split("-", 1)[0] == TELL_HASH:
        return tell_mailbox(create=False)
    lane = read_json(registry() / f"{message_id.split('-', 1)[0]}.json")
    if not lane:
        raise LaneError(f"no registered lane owns message {message_id}")
    return Mailbox(Path(lane["mail"]), lane)


def lane_context():
    mail_dir = os.environ.get("LANEMSG_DIR")
    return (Mailbox(Path(mail_dir)), os.environ.get("LANEMSG_ATTEMPT", "?")) if mail_dir else None


def lane_sender(mailbox: Mailbox, attempt) -> dict:
    return {"agent": "lane", "lane": mailbox.lane["key"], "attempt": attempt,
            "engine": os.environ.get("LANEMSG_ENGINE", "devin"), "session_id": mailbox.session_for(attempt)}


def receiver_gone(target: dict) -> bool:
    """True only when this host can tell that the session receiving the lane's messages has ended."""
    if not target.get("session_id"):
        return True
    if target.get("host") and target["host"] != socket.gethostname():
        return False
    if target.get("agent") == "codex":
        try:
            with codex_app_server(timeout=5) as request:
                status = (read_thread(request, target["session_id"]).get("status") or {}).get("type")
        except OSError:
            return True
        return status not in ("active", "idle")
    if target.get("agent") == "agy":
        return not ping_agy_relay(agy_socket_path(target["session_id"]))
    return claude_socket({"session_id": target["session_id"]}) is None


def orchestrator_sender(mailbox: Mailbox, defer: bool = False) -> tuple:
    """The writing session, and a note for it when another session receives the lane's messages. A writer takes
    the lane over only when the lane has no receiver or this host can tell that the receiver has ended, so one
    orchestrator writing to another's lane cannot redirect that lane's questions; `adopt` takes a lane over
    explicitly. Within one session the lane keeps the thread that launched it."""
    session, note = orchestrator_ancestor(), ""
    if defer:
        return session or {"agent": "other", "host": socket.gethostname(), "pid": os.getppid()}, note
    current = mailbox.orchestrator() or {}
    if session and current.get("session_id") != session["session_id"]:
        if receiver_gone(current):
            mailbox.set_orchestrator(session, "orchestrator wrote to the lane")
        else:
            note = f"; the lane still reports to {describe(current)}, so its messages and answers go there " \
                   f"(`{command()} adopt {mailbox.lane.get('name') or mailbox.lane['key']}` takes it over)"
    return session or {"agent": "other", "host": socket.gethostname(), "pid": os.getppid()}, note


def reconcile_sender(mailbox: Mailbox, message: dict) -> None:
    """Preserve receiver ownership checks without making the writing session perform them."""
    sender = message.get("sender") or {}
    if message["queue"] != "inbox" or sender.get("agent") not in ("claude", "codex", "agy"):
        return
    current = mailbox.orchestrator() or {}
    set_at = current.get("set_at", "")
    created = datetime.fromtimestamp(message["created_ts"], timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if set_at > created:
        return
    if current.get("session_id") != sender.get("session_id") and receiver_gone(current):
        mailbox.set_orchestrator(sender, "orchestrator wrote to the lane")


def body_from(words: list) -> str:
    text = sys.stdin.read() if words == ["-"] else " ".join(words)
    if not text.strip():
        raise LaneError("the message text is empty")
    return text.strip()


def lane_delivery_hint(mailbox: Mailbox) -> str:
    status = lane_status(mailbox.lane)
    return {"running": "it reaches the lane at its next tool call",
            "parked": "the lane reads it when it is resumed",
            "waiting": "the lane reads it when it starts",
            "done": "WARNING: the lane is finished and will not read it",
            "failed": "WARNING: the lane has failed and will not read it"}.get(
        status, "it reaches the lane at its next tool call, or when the lane next starts or resumes")


def push_report(mailbox: Mailbox, message: dict) -> str:
    """Whether the message reached the orchestrator. The push's own result comes first: after a push relayed to
    another host, this host's NFS cache can still list the moved message as new."""
    if message["id"] in push_pending(mailbox) or (mailbox.find(message["id"]) or ("", "?", None))[1] != "new":
        return "delivered to the orchestrator's session"
    if held(message, time.time()):
        return f"held: it goes out with your next message or within {span(NOTE_HOLD_S)} " \
               f"(`{command()} send --now` releases the hold)"
    return "queued: delivery has not been confirmed"


def send_report(mailbox: Mailbox, message: dict, wait: bool) -> str:
    if not wait:
        return start_delivery(mailbox, message["id"])
    report = push_report(mailbox, message)
    if (mailbox.dir("outbox", "new") / f"{message['id']}.json").exists():
        report += "; " + start_delivery(mailbox, message["id"])
    return report


def cmd_send(args, kind: str) -> str:
    context = lane_context() if not args.orchestrator else None
    wait = getattr(args, "wait", False)
    if context:
        mailbox, attempt = context
        hold = kind == "note" and not getattr(args, "now", False) and NOTE_HOLD_S > 0 and \
            mailbox.state().get("identity", {}).get(str(attempt)) == IDENTITY_VERSION
        message = mailbox.write("outbox", kind, body_from(args.words), lane_sender(mailbox, attempt), hold=hold,
                                wait=wait and kind == "ask")
        report = f"sent {kind} {message['id']}; {send_report(mailbox, message, wait)}"
        if not (wait and kind == "ask"):
            return report
        print(f"{report}\nwaiting up to {span(args.timeout)} for the answer", flush=True)
        return wait_for_answer(mailbox, attempt, message["id"], args.timeout, heartbeat_file(mailbox, args.heartbeat))
    if wait and kind == "ask":
        raise LaneError("--wait works only inside a lane")
    if len(args.words) < 2:
        raise LaneError(f"usage: {command()} {kind} <lane> <text>")
    mailbox = resolve_lane(args.words[0])
    sender, note = orchestrator_sender(mailbox, defer=not wait)
    extra = {"ack": True} if kind == "note" and getattr(args, "ack", False) else {}
    message = mailbox.write("inbox", kind, body_from(args.words[1:]), sender, **extra)
    hint = lane_delivery_hint(mailbox) if wait else start_delivery(mailbox, message["id"])
    return f"sent {kind} {message['id']} -> {mailbox.lane.get('name') or mailbox.lane['key']}; {hint}{note}"


def cmd_reply(args) -> str:
    context = lane_context() if not args.orchestrator else None
    mailbox, attempt = context if context else (mailbox_for_message(args.id), None)
    queue = "inbox" if context else "outbox"
    replies = mailbox.path / "replies"
    replies.mkdir(exist_ok=True)
    journal = replies / f"{args.id}.json"
    wait = getattr(args, "wait", False)
    note = ""
    with file_lock(replies / f"{args.id}.lock", timeout_s=2):
        found = mailbox.find(args.id)
        if not found or found[0] != queue:
            raise LaneError(f"message {args.id} is not addressed to you")
        original = found[2]
        message = read_record(journal)
        answered = None if context else mailbox.path / "answered" / args.id
        try:
            earlier = answered.read_text().strip() if answered else None
        except FileNotFoundError:
            earlier = None
        if not message and earlier:
            previous = mailbox.find(earlier)
            if not previous:
                raise LaneError(f"answer {earlier} is missing; retained {args.id} for inspection")
            message = previous[2]
        if not message:
            if found[1] == "done" and original["kind"] == "ask":
                raise LaneError(f"{args.id} was already answered; use `send` for a follow-up")
            sender, note = (lane_sender(mailbox, attempt), "") if context else \
                orchestrator_sender(mailbox, defer=not wait)
            message = mailbox.message("outbox" if context else "inbox", "reply", body_from(args.words), sender,
                                      reply_to=args.id, quote=clip(original["body"], 300))
            write_atomic(journal, json.dumps(message, indent=1) + "\n")
        mailbox.publish(message)
        reply_id = message["id"]
        if answered and earlier != reply_id:
            answered.parent.mkdir(exist_ok=True)
            write_atomic(answered, reply_id + "\n")
        mailbox.move(args.id, queue, "done")
        mailbox.log("answered", id=args.id, reply=reply_id)
    done = f"replied {reply_id} to {args.id}"
    if context:
        file_channel_ack(mailbox, original)
        return f"{done}; {send_report(mailbox, message, wait)}"
    try:
        waiting = time.time() - (mailbox.path / "waiting" / args.id).stat().st_mtime < WAITER_FRESH_S
    except OSError:
        waiting = False
    hint = "lane waiting in its session; do not relaunch" if waiting else (
        lane_delivery_hint(mailbox) if wait else "queued for lane")
    if not wait:
        start_delivery(mailbox, reply_id)
    return f"{done}; {hint}{note}"


def cmd_ack(args) -> str:
    context = lane_context() if not args.orchestrator else None
    mailbox = context[0] if context else mailbox_for_message(args.id)
    queue = "inbox" if context else "outbox"
    found = mailbox.find(args.id)
    if not found or found[0] != queue:
        raise LaneError(f"message {args.id} is not addressed to you")
    if context and found[2]["kind"] == "ask":
        raise LaneError(f"{args.id} is a question; answer it with `{command()} reply {args.id} \"<text>\"`")
    if not mailbox.move(args.id, queue, "done"):
        return f"{args.id} was already closed"
    mailbox.log("acked", id=args.id, note=" ".join(args.words) or None)
    if context:
        file_channel_ack(mailbox, found[2])
    return f"closed {args.id}"


def cmd_inbox(args) -> str:
    context = lane_context() if not args.orchestrator else None
    if context:
        mailbox, attempt = context
        import_file_notes(mailbox)
        still_open = open_items_block(mailbox, None)
        new = [] if args.peek else mailbox.deliver(attempt, mailbox.session_for(attempt), "inbox command")
        parts = [format_for_lane(new, "[lanemsg] New message(s) from the orchestrator:") if new else "", still_open]
        return "\n".join(part for part in parts if part) or "no open messages"
    mailboxes = [resolve_lane(args.lane)] if args.lane else [Mailbox(Path(lane["mail"])) for lane in registered_lanes()]
    out = []
    for mailbox in mailboxes:
        if not mailbox.lane:
            continue
        states = ("new", "cur", "done") if args.all else ("new", "cur")
        for state, message in mailbox.list("outbox", states):
            label = "held" if state == "new" and message.get("hold") else state
            out.append(f"[{label}] " + format_for_orchestrator(message, mailbox))
            if state == "new" and not args.peek:
                mailbox.move(message["id"], "outbox", "cur" if message["kind"] == "ask" else "done", ("new",))
                mailbox.log("read", id=message["id"], how="inbox command")
    return "\n\n".join(out) or "no open messages from lanes"


def cmd_show(args) -> str:
    context = lane_context() if not args.orchestrator else None
    mailbox = context[0] if context else mailbox_for_message(args.id)
    found = mailbox.find(args.id)
    if not found:
        raise LaneError(f"message {args.id} not found")
    return json.dumps({"queue": found[0], "state": found[1], **found[2]}, indent=1)


def summarize(mailbox: Mailbox) -> dict:
    lane = mailbox.lane
    counts = {f"{queue}_{state}": mailbox.count(queue, state) for queue in ("inbox", "outbox")
              for state in ("new", "cur")}
    attempts = sorted((path.stem, (read_json(path) or {}).get("session_id"))
                      for path in (mailbox.path / "attempts").glob("*.json"))
    return {"lane": lane["key"], "status": lane_status(lane), "orchestrator": mailbox.orchestrator(),
            **counts, "sessions": dict(attempts),
            "open_questions": [question["id"] for question in mailbox.open_questions()]}


def cmd_status(args) -> str:
    context = lane_context() if not args.orchestrator else None
    if context:
        return json.dumps(summarize(context[0]), indent=1)
    if args.lane:
        mailbox = resolve_lane(args.lane)
        events = (mailbox.path / "events.jsonl")
        if events.exists():
            with open(events, "rb") as stream:
                stream.seek(max(0, os.fstat(stream.fileno()).st_size - 16384))
                tail = stream.read().decode(errors="replace").splitlines()[-8:]
        else:
            tail = []
        return json.dumps(summarize(mailbox), indent=1) + "\nrecent events:\n" + "\n".join(tail)
    return cmd_lanes(argparse.Namespace(all=False))


def cmd_lanes(args) -> str:
    def row(lane):
        status = lane_status(lane)
        if not args.all and status in ("done", "failed"):
            return ""
        mailbox = Mailbox(Path(lane["mail"]), lane)
        return (f"{status:8} {lane['key']}  to-lane new/open {mailbox.count('inbox', 'new')}/"
                f"{mailbox.count('inbox', 'cur')}  from-lane new/open {mailbox.count('outbox', 'new')}/"
                f"{mailbox.count('outbox', 'cur')}")
    rows = [text for text in parallel_read(row, registered_lanes()) if text]
    return "\n".join(rows) or ("no registered lanes" if args.all else "no live lanes (use --all to include finished ones)")


def hook_command(event: str) -> str:
    """A hook that does nothing unless its process's environment names a lane (set by the lane's launcher)."""
    script = f'test -n "$LANEMSG_HOOK" || exit 0; exec "${{LANEMSG_PYTHON:-{PYTHON}}}" -I "$LANEMSG_HOOK" hook {event}'
    return f"sh -c {shlex.quote(script)}"


def hooks_config() -> dict:
    """Generic Devin hooks."""
    def entry(event: str, matcher: str = "") -> list:
        return [{"matcher": matcher, "hooks": [{"type": "command", "command": hook_command(event), "timeout": 30}]}]
    config = {event: entry(event) for event in ("SessionStart", "UserPromptSubmit", "PostToolUse", "Stop",
                                                "PostCompaction")}
    config["PreToolUse"] = entry("PreToolUse", f"^{SUBAGENT_TOOL}$")
    return config


# Cursor event name, and the lanemsg hook event its command runs. `stop` has no follow-up cap here; lanemsg's
# own reminder limit decides when the lane may end.
CURSOR_HOOK_EVENTS = (
    ("sessionStart", "SessionStart"),
    ("beforeSubmitPrompt", "UserPromptSubmit"),
    ("postToolUse", "PostToolUse"),
    ("preCompact", "PostCompaction"),
    ("stop", "Stop"),
)


def cursor_hooks_config() -> dict:
    """Cursor CLI hooks. They exit immediately unless the process is a lanemsg lane."""
    config = {}
    for cursor_event, internal in CURSOR_HOOK_EVENTS:
        entry = {"command": hook_command(internal), "timeout": 30}
        if cursor_event == "stop":
            entry["loop_limit"] = None
        config[cursor_event] = [entry]
    return config


def cursor_hooks_path(project: str | None = None) -> Path:
    return Path(project).resolve() / ".cursor" / "hooks.json" if project else Path.home() / ".cursor" / "hooks.json"


def cursor_hooks_installed() -> bool:
    return "LANEMSG_HOOK" in (read_text(cursor_hooks_path()) or "")


def agy_hook_command(event: str) -> str:
    noop = 'printf "%s\\n" "{\\"decision\\":\\"stop\\"}"' if event == "Stop" else 'printf "{}\\n"'
    script = f'test -n "$LANEMSG_HOOK" || {{ {noop}; exit 0; }}; exec "${{LANEMSG_PYTHON:-{PYTHON}}}" -I "$LANEMSG_HOOK" hook {event}'
    return f"sh -c {shlex.quote(script)}"


def agy_hooks_config() -> dict:
    return {"lanemsg": {
        event: [{"type": "command", "command": agy_hook_command(event), "timeout": 30}]
        for event in AGY_HOOK_EVENTS
    }}


def agy_hooks_path(project: str | None = None) -> Path:
    return Path(project).resolve() / ".agents" / "hooks.json" if project else Path.home() / ".gemini" / "config" / "hooks.json"


def agy_hooks_installed() -> bool:
    return "LANEMSG_HOOK" in (read_text(agy_hooks_path()) or "") or \
        "LANEMSG_HOOK" in (read_text(Path.cwd() / ".agents" / "hooks.json") or "")


def claude_hook_command(event: str) -> str:
    """Claude Code hook: exits immediately outside a lane; forces engine=claude inside one."""
    script = (f'test -n "$LANEMSG_HOOK" || exit 0; '
              f'exec "${{LANEMSG_PYTHON:-{PYTHON}}}" -B -I "$LANEMSG_HOOK" hook --engine claude {event}')
    return f"sh -c {shlex.quote(script)}"


def claude_hooks_config() -> dict:
    """Claude Code hooks (also shared with gemini_agent.sh and nv_agent.sh)."""
    return {
        event: [{"matcher": "", "hooks": [{"type": "command", "command": claude_hook_command(event), "timeout": 30}]}]
        for event in CLAUDE_HOOK_EVENTS
    }


def claude_hooks_path(project: str | None = None) -> Path:
    return Path(project).resolve() / ".claude" / "settings.json" if project else Path.home() / ".claude" / "settings.json"


def claude_hooks_installed(executable: str | None = None) -> bool:
    paths = [
        claude_hooks_path(),
        Path.cwd() / ".claude" / "settings.json",
        Path.cwd() / ".claude" / "settings.local.json",
    ]
    if executable:
        resolved = Path(os.path.realpath(executable))
        if resolved.name in ("gemini_agent.sh", "nv_agent.sh"):
            paths.append(resolved.parent / "gemini_lanemsg_hooks.json")
    return any("LANEMSG_HOOK" in (read_text(path) or "") for path in paths)


def lane_engine(executable: str) -> str:
    """Which CLI this launch is. `agent` counts only when it resolves to the Cursor `cursor-agent` binary."""
    name = Path(executable).name
    if name == "codex":
        return "codex"
    resolved = os.path.realpath(executable)
    resolved_name = Path(resolved).name
    if name == "agy" or resolved_name == "agy":
        return "agy"
    if resolved_name == "cursor-agent" or f"{os.sep}cursor-agent{os.sep}" in resolved:
        return "cursor"
    if name == "claude" or resolved_name == "claude" or f"{os.sep}claude{os.sep}versions{os.sep}" in resolved \
            or name in CLAUDE_WRAPPERS or resolved_name in CLAUDE_WRAPPERS:
        return "claude"
    return "devin"


def codex_hook_flags() -> list:
    """`-c` overrides that give one Codex process lanemsg's hooks; no other Codex session runs them. Subagent
    threads report under the lane's session id and carry agent_id. A compacted session runs SessionStart again."""
    flags = []
    for event in CODEX_HOOK_EVENTS:
        limit = "" if event == "Stop" else f", additionalContextLimit = {CODEX_CONTEXT_LIMIT}"
        flags += ["-c", f'hooks.{event}=[{{ matcher = "", hooks = [{{ type = "command", '
                        f'command = {json.dumps(hook_command(event))}, timeout = 30{limit} }}] }}]']
    return flags


def trust_codex_hooks(codex: str, flags: list) -> dict:
    """Trust exactly the hooks that `flags` define, as Codex's own /hooks review does: list them with their
    current hashes, then record the hashes through Codex's config writer. Returns {hook key: hash}."""
    process = subprocess.Popen([codex, *flags, "app-server"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.DEVNULL, text=True)
    timer = threading.Timer(60, process.kill)
    timer.start()
    ids = itertools.count(1)

    def send(message: dict) -> None:
        process.stdin.write(json.dumps(message) + "\n")
        process.stdin.flush()

    def request(method: str, params: dict) -> dict:
        request_id = next(ids)
        send({"id": request_id, "method": method, "params": params})
        while True:
            line = process.stdout.readline()
            if not line:
                raise OSError(f"codex app-server exited during {method}")
            reply = json.loads(line)
            if reply.get("id") == request_id and "method" not in reply:
                if reply.get("error"):
                    raise OSError(f"{method} failed: {reply['error']}")
                return reply.get("result") or {}
    try:
        request("initialize", {"clientInfo": {"name": "lanemsg", "version": "1"},
                               "capabilities": {"experimentalApi": True}})
        send({"method": "initialized"})
        listed = request("hooks/list", {"cwds": [os.getcwd()]}).get("data") or []
        hooks = [hook for entry in listed for hook in entry.get("hooks") or []
                 if hook.get("source") == "sessionFlags" and "LANEMSG_HOOK" in (hook.get("command") or "")]
        if len(hooks) != len(CODEX_HOOK_EVENTS):
            raise OSError(f"codex lists {len(hooks)} of lanemsg's {len(CODEX_HOOK_EVENTS)} hooks")
        untrusted = {hook["key"]: {"trusted_hash": hook["currentHash"]}
                     for hook in hooks if hook.get("trustStatus") != "trusted"}
        if untrusted:
            request("config/batchWrite", {"edits": [{"keyPath": "hooks.state", "value": untrusted,
                                                     "mergeStrategy": "upsert"}], "reloadUserConfig": True})
        return {hook["key"]: hook["currentHash"] for hook in hooks}
    finally:
        timer.cancel()
        process.stdin.close()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()


def ensure_codex_trust(codex: str, flags: list, force: bool = False) -> str:
    """Trust lanemsg's Codex hooks once per definition; a cache of their hashes makes later launches a text check
    of Codex's config. Returns a note when it wrote the trust."""
    config = codex_home() / "config.toml"
    digest = hashlib.sha256(json.dumps([str(config.resolve()), flags]).encode()).hexdigest()[:16]
    cache = DATA_ROOT / "codex_hook_trust.json"

    def trusted() -> bool:
        known, text = (read_json(cache, {}) or {}).get(digest) or {}, read_text(config) or ""
        return bool(known) and all(key in text and value in text for key, value in known.items())
    if not force and trusted():
        return ""
    with file_lock(DATA_ROOT / ".codex_trust.lock", timeout_s=120):
        if not force and trusted():
            return ""
        hashes = trust_codex_hooks(codex, flags)
        write_atomic(cache, json.dumps({**(read_json(cache, {}) or {}), digest: hashes}, indent=1) + "\n")
    return f"lanemsg's Codex hooks are trusted in {config}"


def install_cursor_hooks(project: str | None) -> str:
    """Merge the hooks into <project>/.cursor/hooks.json, or into ~/.cursor/hooks.json. Other hooks stay."""
    path = cursor_hooks_path(project)
    config = read_json(path) if path.exists() else {"version": 1, "hooks": {}}
    hooks = config.get("hooks", {}) if isinstance(config, dict) else None
    if not isinstance(config, dict) or not isinstance(hooks, dict):
        raise LaneError(f"{path} does not hold a JSON object of hooks; fix it by hand first")
    merged = dict(hooks)
    for event, entries in cursor_hooks_config().items():
        merged[event] = [item for item in merged.get(event, []) if "LANEMSG_HOOK" not in json.dumps(item)] + entries
    path.parent.mkdir(parents=True, exist_ok=True)
    write_atomic(path, json.dumps({**config, "version": config.get("version", 1), "hooks": merged}, indent=2) + "\n")
    return f"installed lanemsg hooks in {path}"


def install_agy_hooks(project: str | None) -> str:
    path = agy_hooks_path(project)
    config = read_json(path) if path.exists() else {}
    if not isinstance(config, dict):
        raise LaneError(f"{path} does not hold a JSON object of hooks; fix it by hand first")
    merged = {**config, **agy_hooks_config()}
    path.parent.mkdir(parents=True, exist_ok=True)
    write_atomic(path, json.dumps(merged, indent=2) + "\n")
    return f"installed lanemsg hooks in {path}"


def install_claude_hooks(project: str | None) -> str:
    """Merge Claude Code hooks into <project>/.claude/settings.json, or into ~/.claude/settings.json. Other settings and hooks stay."""
    path = claude_hooks_path(project)
    config = read_json(path) if path.exists() else {}
    hooks = config.get("hooks", {}) if isinstance(config, dict) else None
    if not isinstance(config, dict) or not isinstance(hooks, dict):
        raise LaneError(f"{path} does not hold a JSON object of hooks; fix it by hand first")
    merged = dict(hooks)
    if "PreToolUse" in merged and isinstance(merged["PreToolUse"], list):
        cleaned = [item for item in merged["PreToolUse"] if "LANEMSG_HOOK" not in json.dumps(item)]
        if len(cleaned) != len(merged["PreToolUse"]):
            if cleaned:
                merged["PreToolUse"] = cleaned
            else:
                merged.pop("PreToolUse")
    for event, entries in claude_hooks_config().items():
        merged[event] = [item for item in merged.get(event, []) if "LANEMSG_HOOK" not in json.dumps(item)] + entries
    path.parent.mkdir(parents=True, exist_ok=True)
    write_atomic(path, json.dumps({**config, "hooks": merged}, indent=2) + "\n")
    return f"installed lanemsg hooks in {path}"


def cmd_install_hooks(args) -> str:
    """Merge the hooks into <project>/.devin/hooks.v1.json, or into the user's Devin config (all projects); with
    --codex, trust the hooks that `lanemsg run` gives Codex lanes; with --cursor/--agy/--claude, merge their hooks."""
    if sum(bool(flag) for flag in (args.codex, args.cursor, args.agy, args.claude)) > 1:
        raise LaneError("install-hooks takes only one of --codex, --cursor, --agy, and --claude")
    if args.claude:
        return install_claude_hooks(args.project)
    if args.agy:
        return install_agy_hooks(args.project)
    if args.cursor:
        return install_cursor_hooks(args.project)
    if args.codex:
        codex = shutil.which("codex")
        if not codex:
            raise LaneError("no codex executable on PATH")
        return ensure_codex_trust(codex, codex_hook_flags(), force=True)
    path = Path(args.project).resolve() / ".devin" / "hooks.v1.json" if args.project else devin_user_config()
    config = read_json(path) if path.exists() else {}
    hooks = config if args.project else config.get("hooks", {}) if isinstance(config, dict) else None
    if not isinstance(config, dict) or not isinstance(hooks, dict):
        raise LaneError(f"{path} does not hold a JSON object of hooks; fix it by hand first")
    merged = dict(hooks)
    for event, entries in hooks_config().items():
        merged[event] = [item for item in merged.get(event, []) if "LANEMSG_HOOK" not in json.dumps(item)] + entries
    path.parent.mkdir(parents=True, exist_ok=True)
    write_atomic(path, json.dumps(merged if args.project else {**config, "hooks": merged}, indent=2) + "\n")
    return f"installed lanemsg hooks in {path}"


def cmd_adopt(args) -> str:
    session = orchestrator_ancestor()
    if not session:
        raise LaneError("adopt must run inside the Claude Code, Codex, or agy session that will receive the lanes' messages")
    mailboxes = [resolve_lane(reference) for reference in args.lanes]
    for mailbox in mailboxes:
        mailbox.set_orchestrator(session, "adopt")
        start_delivery(mailbox, flush=True)
    return f"{describe(session)} now receives messages from: " + ", ".join(mailbox.lane["key"] for mailbox in mailboxes)


def cmd_register(args) -> str:
    lane_dir = (runs_root() / args.lane_dir).resolve()
    lane_dir.mkdir(parents=True, exist_ok=True)
    mailbox = register_lane(lane_dir, args.name or lane_dir.name, Path(args.run_root or lane_dir.parent))
    session = parse_target(args.session) if args.session else orchestrator_ancestor()
    if session:
        mailbox.set_orchestrator(session, "register")
    key = shlex.quote(mailbox.lane["key"])
    receiver = describe(session) if session else f"nobody yet; run `{command()} adopt {key}` inside the orchestrator"
    return f"registered lane {key}; its messages go to {receiver}\n" \
           f"launch an attempt with: {command()} run {key} -- devin -p --prompt-file <brief>"


def cmd_run(args) -> str:
    """Replace this process with an attempt of the lane, its identity in the environment (never returns)."""
    argv = args.argv[1:] if args.argv[:1] == ["--"] else args.argv
    if not argv:
        raise LaneError(f"usage: {command()} run <lane> -- <command> [arguments]")
    mailbox, executable = resolve_lane(args.lane), shutil.which(argv[0])
    if not executable:
        raise LaneError(f"cannot run {argv[0]}: no such executable")
    launcher = orchestrator_ancestor()
    if launcher:
        mailbox.set_orchestrator(launcher, "run")
    engine = lane_engine(executable)
    if engine == "cursor" and not cursor_hooks_installed():
        print(f"lanemsg: WARNING: Cursor hooks are not installed, so this lane will not see messages; "
              f"run `{command()} install-hooks --cursor` and relaunch", file=sys.stderr, flush=True)
    if engine == "agy" and not agy_hooks_installed():
        print(f"lanemsg: WARNING: AGY hooks are not installed, so this lane will not see messages; "
              f"run `{command()} install-hooks --agy` and relaunch", file=sys.stderr, flush=True)
    if engine == "claude" and not claude_hooks_installed(executable):
        print(f"lanemsg: WARNING: Claude Code hooks are not installed, so this lane will not see messages; "
              f"run `{command()} install-hooks --claude` and relaunch", file=sys.stderr, flush=True)
    if engine == "codex":
        flags = codex_hook_flags()
        try:
            note = ensure_codex_trust(executable, flags)
        except (OSError, ValueError) as exc:
            note = f"WARNING: lanemsg could not trust its Codex hooks ({exc}), so this lane will not see messages; " \
                   f"run `{command()} install-hooks --codex` and relaunch"
        if note:
            print(f"lanemsg: {note}", file=sys.stderr, flush=True)
        at = next((index + 1 for index, word in enumerate(argv[1:], 1) if word in ("exec", "e")), 1)
        argv = [*argv[:at], *flags, *argv[at:]]
    attempt = mailbox.reserve_attempt()
    mailbox.log("launched", attempt=str(attempt), engine=engine, host=socket.gethostname(), argv=argv)
    env = {**os.environ, "LANEMSG_DIR": str(mailbox.path.resolve()), "LANEMSG_ATTEMPT": str(attempt),
           "LANEMSG_HOOK": str(SELF), "LANEMSG_PYTHON": sys.executable, "LANEMSG_ENGINE": engine}
    try:
        os.execve(executable, argv, env)
    except OSError as exc:
        raise LaneError(f"cannot run {argv[0]}: {exc}") from exc


def cmd_push(args) -> str:
    mail = Path(args.mail)
    if not (mail / "lane.json").exists():
        raise LaneError(f"{mail} is not a lane mailbox")
    return json.dumps(push_pending(Mailbox(mail), args.min_age, relay=args.relay, flush=args.flush,
                                   coalesce=args.coalesce))


def known_orchestrators(within_s: float = 0) -> list:
    """The orchestrator sessions that registered lanes name, most recently active first; with within_s, only those
    with a lane that logged an event in the last within_s seconds."""
    def inspect(lane):
        mailbox = Mailbox(Path(lane["mail"]), lane)
        target = mailbox.orchestrator() or {}
        try:
            active = (mailbox.path / "events.jsonl").stat().st_mtime
        except FileNotFoundError:
            return None
        return target, active

    sessions = {}
    for item in parallel_read(inspect, registered_lanes()):
        if item is None:
            continue
        target, active = item
        if target.get("session_id"):
            identity = (target["agent"], target["session_id"])
            entry = sessions.setdefault(identity, {**target, "lanes": 0, "active": 0.0})
            if active > entry["active"]:
                entry.update(target)
            entry.update(lanes=entry["lanes"] + 1, active=max(entry["active"], active))
    found = sorted(sessions.values(), key=lambda entry: -entry["active"])
    return [entry for entry in found if not within_s or time.time() - entry["active"] < within_s]


def cmd_orchestrators(args) -> str:
    return "\n".join(f"{entry['agent']} session {entry['session_id']} on {entry.get('host') or '?'}: {entry['lanes']} "
                     f"lanes, last lane activity {datetime.fromtimestamp(entry['active'], timezone.utc):%Y-%m-%d %H:%MZ}"
                     for entry in known_orchestrators()) or "no registered lane names an orchestrator session"


def tell_mailbox(create: bool = True) -> Mailbox:
    """Broadcasts use the same Maildir envelope in a mailbox beside the selected registry."""
    path = registry().parent / "tell" / "mail"
    lane = {"key": TELL_KEY, "hash": TELL_HASH, "name": "orchestrators",
            "lane_dir": str(path.parent), "run_root": str(path.parent), "mail": str(path)}
    mailbox = Mailbox(path, lane)
    if create and not all(mailbox.dir("outbox", state).exists() for state in ("tmp", "new")):
        for state in ("tmp", "new"):
            mailbox.dir("outbox", state).mkdir(parents=True, exist_ok=True)
        sync_dir(path / "outbox")
        sync_dir(path)
        sync_dir(path.parent)
        sync_dir(path.parent.parent)
    return mailbox


def prepare_tell_delivery(mailbox: Mailbox) -> None:
    """The worker creates delivery metadata; the sender needs only tmp/ and new/."""
    if getattr(mailbox, "_tell_ready", False):
        return
    for queue_name in ("inbox", "outbox"):
        for state in ("tmp", "new", "cur", "done"):
            mailbox.dir(queue_name, state).mkdir(parents=True, exist_ok=True)
        sync_dir(mailbox.path / queue_name)
    (mailbox.path / "attempts").mkdir(exist_ok=True)
    if not (mailbox.path / "lane.json").exists():
        write_atomic(mailbox.path / "lane.json", json.dumps(mailbox.lane, indent=1) + "\n")
    sync_dir(mailbox.path)
    mailbox._tell_ready = True


def target_key(target: dict) -> str:
    fields = [target.get("agent"), target.get("session_id")] if target.get("session_id") else \
        [target.get("agent"), target.get("name"), target.get("host")]
    return hashlib.sha256(json.dumps(fields).encode()).hexdigest()[:24]


def tell_targets(message: dict) -> list:
    selector = message["tell"]["session"]
    if selector == "all":
        return known_orchestrators(TELL_ACTIVE_S)
    if ":" in selector or "@" in selector:
        return [parse_target(selector)]
    return [entry for entry in known_orchestrators() if entry["session_id"] == selector] or \
        [parse_target(f"codex:{selector}")]


def tell_receipt(mailbox: Mailbox, message_id: str, target: dict) -> Path:
    return mailbox.path / "delivery" / f"{message_id}.{target_key(target)}.json"


def deliver_tell_target(mailbox: Mailbox, message: dict, target: dict, relay: bool = True) -> dict:
    path = tell_receipt(mailbox, message["id"], target)
    existing = read_record(path)
    if existing and existing["status"] in ("delivered", "uncertain"):
        return existing
    host = target.get("host")
    if relay and host and host != socket.gethostname() and not message["tell"].get("here"):
        try:
            return json.loads(run_on(host, ["tell-deliver", str(mailbox.path), message["id"],
                                            json.dumps(target)]))
        except (OSError, ValueError) as exc:
            # The receiver owns its receipt. A failed SSH acknowledgment must not overwrite it.
            return {"status": "pending", "error": str(exc), "target": target}
    try:
        with file_lock(path.with_suffix(".lock")):
            record = read_record(path) or {"status": "pending", "target": target, "ids": [message["id"]]}
            created = datetime.fromtimestamp(message["created_ts"], timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            text = f"[lanemsg] NOTE from {message['tell']['sender']} | {created}\n{clip(message['body'])}"
            return post_receipted(path, record, lambda: post_to_orchestrator(target, text, message["id"]))
    except LaneError as exc:
        if not str(exc).startswith("busy:"):
            raise
        return {"status": "pending", "error": "a delivery worker holds the recipient lock", "target": target}


def push_tells(mailbox: Mailbox) -> list:
    """Freeze each recipient set once; retry failed hosts without repeating successful recipients."""
    prepare_tell_delivery(mailbox)
    directory = mailbox.path / "delivery"
    directory.mkdir(exist_ok=True)
    manifests = mailbox.path / "targets"
    manifests.mkdir(exist_ok=True)
    pushed, blocked = [], set()
    try:
        with file_lock(mailbox.path / ".tell.lock"):
            for _, message in mailbox.list("outbox", ("new",)):
                manifest_path = manifests / f"{message['id']}.json"
                manifest = read_record(manifest_path)
                if manifest is None:
                    try:
                        targets = tell_targets(message)
                        if not targets:
                            raise LaneError("no orchestrator session was active in the last day; message retained")
                    except (OSError, ValueError, LaneError) as exc:
                        mailbox.update_state(lambda state: state.setdefault("push_failures", {}).__setitem__(
                            message["id"], str(exc)))
                        break
                    manifest = {"id": message["id"], "targets": targets}
                    write_atomic(manifest_path, json.dumps(manifest, indent=1) + "\n")
                targets = manifest["targets"]
                ready = [target for target in targets if target_key(target) not in blocked]
                with ThreadPoolExecutor(max_workers=PARALLELISM) as executor:
                    results = list(executor.map(lambda target: deliver_tell_target(mailbox, message, target), ready))
                failed = []
                for target, result in zip(ready, results):
                    if result["status"] != "delivered":
                        blocked.add(target_key(target))
                        failed.append(result.get("error", result["status"]))
                if len(ready) == len(targets) and not failed:
                    mailbox.move(message["id"], "outbox", "done", ("new",))
                    mailbox.log("pushed", id=message["id"], recipients=len(targets))
                    mailbox.update_state(lambda state: state.setdefault("push_failures", {}).pop(message["id"], None))
                    pushed.append(message["id"])
                elif failed:
                    mailbox.update_state(lambda state: state.setdefault("push_failures", {}).__setitem__(
                        message["id"], "; ".join(failed)))
    except LaneError as exc:
        if not str(exc).startswith("busy:"):
            raise
    return pushed


def tell_deliverable(mailbox: Mailbox) -> bool:
    """True when a queued tell still has an undelivered target on a host that is not skipped."""
    for _, message in mailbox.list("outbox", ("new",)):
        manifest = read_record(mailbox.path / "targets" / f"{message['id']}.json")
        if manifest is None:
            return True
        for target in manifest["targets"]:
            receipt = read_record(tell_receipt(mailbox, message["id"], target))
            if (receipt or {}).get("status") in ("delivered", "uncertain"):
                continue
            if target.get("host") not in _SKIPPED_HOSTS:
                return True
    return False


def start_delivery(mailbox: Mailbox, message_id: str | None = None, flush: bool = False) -> str:
    argv = [sys.executable, "-B", "-I", str(SELF), "deliver", "--mail", str(mailbox.path),
            *(["--message", message_id] if message_id else []), *(["--flush"] if flush else [])]
    try:
        subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         close_fds=True, start_new_session=True)
    except OSError as exc:
        return f"queued durably; worker could not start ({exc}); run `{command()} delivery {message_id} --retry`"
    return "queued" if message_id else "delivery scheduled"


def cmd_deliver(args) -> str:
    if not args.mail and not args.lane:
        raise LaneError(f"usage: {command()} deliver <lane> [--retry-for <seconds>]")
    control = tell_mailbox(create=False)
    mailbox = (control if Path(args.mail) == control.path else Mailbox(Path(args.mail))) if args.mail else \
        (tell_mailbox() if args.lane == TELL_KEY else resolve_lane(args.lane))
    if not mailbox.lane:
        raise LaneError(f"{mailbox.path} is not a mailbox")
    if args.message:
        found = mailbox.find(args.message)
        if found:
            reconcile_sender(mailbox, found[2])
    deadline, delay = time.monotonic() + args.retry_for, RETRY_DELAY_S
    while True:
        try:
            with file_lock(mailbox.path / ".delivery-worker.lock"):
                while True:
                    if mailbox.lane["key"] == TELL_KEY:
                        push_tells(mailbox)
                    else:
                        pushed = push_pending(mailbox, flush=args.flush, coalesce=(COALESCE_S > 0))
                        if pushed == [COALESCED_SENTINEL]:
                            return "coalesced on orchestrator host"
                    if not mailbox.has("outbox", "new"):
                        break
                    current = read_record(mailbox.path / "delivery" / "current.json")
                    if current and current["status"] == "uncertain":
                        return "delivery is uncertain; the message and receipt remain in the mailbox"
                    if _SKIPPED_HOSTS and ((not tell_deliverable(mailbox)) if mailbox.lane["key"] == TELL_KEY else
                                           (mailbox.orchestrator() or {}).get("host") in _SKIPPED_HOSTS):
                        return "host skipped after 3 unreachable ssh failures; messages remain queued"
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return "retry window ended; messages remain queued (delivery <id> --retry resumes them)"
                    time.sleep(min(delay, remaining))
                    delay = min(30, delay * 2)
        except LaneError as exc:
            if not str(exc).startswith("busy:"):
                raise
            return "another worker is delivering this mailbox"
        # Check after releasing the lock so an enqueue during worker shutdown cannot lose its wakeup.
        if not mailbox.has("outbox", "new") or time.monotonic() >= deadline:
            return "delivery pass finished"


def cmd_delivery(args) -> str:
    mailbox = mailbox_for_message(args.id)
    found = mailbox.find(args.id)
    if not found:
        raise LaneError(f"message {args.id} not found")
    queue_name, state, message = found
    result = {"id": args.id, "queue": queue_name, "state": state,
              "delivery": "delivered" if state in ("cur", "done") else "pending"}
    if message.get("tell"):
        manifest = read_record(mailbox.path / "targets" / f"{args.id}.json")
        result["recipients"] = [
            {"target": target, **(read_record(tell_receipt(mailbox, args.id, target)) or {"status": "pending"})}
            for target in (manifest or {}).get("targets", [])]
        if any(item["status"] == "uncertain" for item in result["recipients"]):
            result["delivery"] = "uncertain"
    else:
        record = read_record(mailbox.path / "delivery" / "current.json")
        if record and args.id in record["ids"]:
            result.update(delivery=record["status"], receipt=record)
        elif state == "new" and held(message, time.time()):
            result["delivery"] = "held"
    error = mailbox.state().get("push_failures", {}).get(args.id)
    if error:
        result["last_error"] = error
    if args.retry:
        result["retry"] = start_delivery(mailbox, args.id)
    return json.dumps(result, indent=1)


def cmd_tell_deliver(args) -> str:
    mailbox = Mailbox(args.mail)
    found = mailbox.find(args.id)
    target = json.loads(args.target)
    manifest = read_record(mailbox.path / "targets" / f"{args.id}.json")
    if not found or not manifest or target not in manifest["targets"]:
        raise LaneError("the delivery target is not in the committed recipient set")
    return json.dumps(deliver_tell_target(mailbox, found[2], target, relay=False))


def cmd_tell(args) -> str:
    body = body_from(args.words)
    caller = None if args.sender else orchestrator_ancestor()
    sender = args.sender or (describe(caller) if caller else f"an agent on {socket.gethostname()}")
    mailbox = tell_mailbox()
    message = mailbox.write("outbox", "note", body, caller or {"agent": "other", "host": socket.gethostname()},
                            tell={"session": args.session, "sender": sender, "here": args.here})
    if args.wait:
        push_tells(mailbox)
        if (mailbox.dir("outbox", "new") / f"{message['id']}.json").exists():
            start_delivery(mailbox, message["id"])
        return cmd_delivery(argparse.Namespace(id=message["id"], retry=False))
    return f"sent note {message['id']}; {start_delivery(mailbox, message['id'])}"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="lanemsg", description=__doc__.split("\n\n")[0])
    parser.add_argument("--orchestrator", action="store_true",
                        help="act as the orchestrator even if LANEMSG_DIR is set")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("send", "ask"):
        sub = commands.add_parser(name, help=f"{name} a message (orchestrator: {name} <lane> <text>)")
        sub.add_argument("words", nargs="+")
        if name == "send":
            sub.add_argument("--now", action="store_true", help="lanes: deliver the note at once instead of holding it")
            sub.add_argument("--wait", action="store_true", help="attempt delivery before returning")
            sub.add_argument("--ack", action="store_true",
                             help="orchestrator: keep note open in cur until the lane runs ack")
        else:
            sub.add_argument("--wait", action="store_true", help="lanes: block until the orchestrator answers")
            sub.add_argument("--timeout", type=float, default=WAIT_S, help="seconds --wait waits (default %(default)s)")
            sub.add_argument("--heartbeat", help="file to append a line to every few minutes while waiting "
                                                 "(default: the lane's out/HEARTBEAT.log when it exists)")
    sub = commands.add_parser("wait", help="lanes: block until the orchestrator answers a question (default: the latest)")
    sub.add_argument("id", nargs="?")
    sub.add_argument("--timeout", type=float, default=WAIT_S, help="seconds to wait (default %(default)s)")
    sub.add_argument("--heartbeat", help="file to append a line to every few minutes while waiting "
                                         "(default: the lane's out/HEARTBEAT.log when it exists)")
    sub = commands.add_parser("reply", help="answer a message")
    sub.add_argument("id")
    sub.add_argument("words", nargs="+")
    sub.add_argument("--wait", action="store_true", help="attempt delivery before returning")
    sub = commands.add_parser("ack", help="close a message without answering it")
    sub.add_argument("id")
    sub.add_argument("words", nargs="*")
    sub = commands.add_parser("inbox", help="show open messages and mark new ones read")
    sub.add_argument("lane", nargs="?")
    sub.add_argument("--all", action="store_true")
    sub.add_argument("--peek", action="store_true", help="do not mark anything read")
    sub = commands.add_parser("show", help="print one message")
    sub.add_argument("id")
    sub = commands.add_parser("status", help="mailbox status for one lane, or all live lanes")
    sub.add_argument("lane", nargs="?")
    sub = commands.add_parser("lanes", help="list registered lanes")
    sub.add_argument("--all", action="store_true")
    sub = commands.add_parser("register", help="create a lane's mailbox; the calling session becomes its orchestrator")
    sub.add_argument("lane_dir", help=f"lane directory; a relative path goes under the lanes root, {runs_root()}")
    sub.add_argument("--name", help="short lane name (default: the directory's name)")
    sub.add_argument("--run-root", help="directory that holds the run's lanes (default: the lane directory's parent)")
    sub.add_argument("--session", help="orchestrator session, when register does not run inside it: "
                                       "[claude:|codex:|agy:]<session id or Claude session name>[@<host>]")
    sub = commands.add_parser("run", help="launch an attempt of a lane: run <lane> -- devin -p --prompt-file <brief>")
    sub.add_argument("lane")
    sub.add_argument("argv", nargs=argparse.REMAINDER)
    sub = commands.add_parser("adopt", help="make this Claude Code or Codex session the orchestrator of these lanes")
    sub.add_argument("lanes", nargs="+")
    sub = commands.add_parser("install-hooks", help="merge the generic Devin hooks into <project>/.devin/hooks.v1.json"
                                                    ", or into ~/.config/devin/config.json without a project")
    sub.add_argument("project", nargs="?")
    sub.add_argument("--codex", action="store_true", help="trust the hooks that `run` gives Codex lanes, in Codex's config")
    sub.add_argument("--cursor", action="store_true",
                     help="merge Cursor CLI hooks into ~/.cursor/hooks.json, or <project>/.cursor/hooks.json")
    sub.add_argument("--agy", action="store_true",
                     help="merge Antigravity (agy) hooks into ~/.gemini/config/hooks.json, or <project>/.agents/hooks.json")
    sub.add_argument("--claude", action="store_true",
                     help="merge Claude Code hooks into ~/.claude/settings.json, or <project>/.claude/settings.json")
    sub = commands.add_parser("orchestrators", help="list the orchestrator sessions that registered lanes name")
    sub = commands.add_parser("tell", help="send a note straight to orchestrator sessions: tell <session|all> <text>")
    sub.add_argument("session", help="'all' (every session with lane activity in the last day), a session id, "
                                     "or [claude:|codex:]<session id>[@<host>]")
    sub.add_argument("words", nargs="+")
    sub.add_argument("--from", dest="sender", help="who is writing (default: the calling session, or this host)")
    sub.add_argument("--here", action="store_true", help=argparse.SUPPRESS)
    sub.add_argument("--wait", action="store_true", help="discover recipients and attempt delivery before returning")
    sub = commands.add_parser("delivery", help="show one message's delivery receipt")
    sub.add_argument("id")
    sub.add_argument("--retry", action="store_true", help="resume queued delivery without creating another message")
    sub = commands.add_parser("deliver", help="retry a lane's queued deliveries in the foreground")
    sub.add_argument("lane", nargs="?", help=f"lane key, or {TELL_KEY} for queued orchestrator notes")
    sub.add_argument("--mail", help=argparse.SUPPRESS)
    sub.add_argument("--message", help=argparse.SUPPRESS)
    sub.add_argument("--retry-for", type=float, default=RETRY_FOR_S, help="retry window in seconds (default %(default)s)")
    sub.add_argument("--flush", action="store_true", help="also deliver held notes")
    sub = commands.add_parser("tell-deliver", help=argparse.SUPPRESS)
    sub.add_argument("mail")
    sub.add_argument("id")
    sub.add_argument("target")
    sub = commands.add_parser("push", help="post a lane's undelivered messages from this host (run by the ssh relay)")
    sub.add_argument("mail")
    sub.add_argument("--min-age", type=float, default=0.0)
    sub.add_argument("--flush", action="store_true", help="also post held notes")
    sub.add_argument("--coalesce", action="store_true", help=argparse.SUPPRESS)
    sub.add_argument("--relay", action="store_true", help=argparse.SUPPRESS)
    sub = commands.add_parser("flush-coalesce", help=argparse.SUPPRESS)
    sub.add_argument("--bucket", required=True)
    sub.add_argument("--delay", type=float, default=0.0)
    sub.add_argument("--retry-for", type=float, default=RETRY_FOR_S)
    sub = commands.add_parser("agy-relay", help=argparse.SUPPRESS)
    sub.add_argument("--conv", required=True)
    sub.add_argument("--sock", required=True)
    sub.add_argument("--parent-pid", type=int, default=0)
    sub = commands.add_parser("hook", help="Devin, Codex, Cursor, Claude Code, and agy hook entry point (reads event payload on stdin)")
    sub.add_argument("event")
    sub.add_argument("--engine", choices=("devin", "codex", "cursor", "agy", "claude"),
                     help="override LANEMSG_ENGINE for this hook invocation")
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "hook":
        return hook_main(args.event, engine=args.engine)
    if args.command in (*REQUEST_COMMANDS, "inbox") and not args.orchestrator and proxied():
        args.command = "proxy:" + args.command
    handlers = {"send": lambda: cmd_send(args, "note"), "ask": lambda: cmd_send(args, "ask"),
                "wait": lambda: cmd_wait(args),
                **{f"proxy:{name}": lambda: proxy_command(args) for name in (*REQUEST_COMMANDS, "inbox")},
                "reply": lambda: cmd_reply(args), "ack": lambda: cmd_ack(args), "inbox": lambda: cmd_inbox(args),
                "show": lambda: cmd_show(args), "status": lambda: cmd_status(args), "lanes": lambda: cmd_lanes(args),
                "register": lambda: cmd_register(args), "run": lambda: cmd_run(args),
                "adopt": lambda: cmd_adopt(args), "install-hooks": lambda: cmd_install_hooks(args),
                "orchestrators": lambda: cmd_orchestrators(args), "tell": lambda: cmd_tell(args),
                "delivery": lambda: cmd_delivery(args), "deliver": lambda: cmd_deliver(args),
                "tell-deliver": lambda: cmd_tell_deliver(args),
                "push": lambda: cmd_push(args),
                "flush-coalesce": lambda: json.dumps(flush_coalesce_bucket(
                    Path(args.bucket), delay_s=args.delay, retry_for_s=args.retry_for)),
                "agy-relay": lambda: cmd_agy_relay(args)}
    try:
        print(handlers[args.command]())
    except (LaneError, OSError, ValueError) as exc:
        print(f"lanemsg: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
