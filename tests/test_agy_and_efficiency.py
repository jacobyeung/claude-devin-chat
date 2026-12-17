from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
import lanemsg  # noqa: E402


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    for key in (
        "LANEMSG_DIR", "LANEMSG_ATTEMPT", "LANEMSG_ENGINE", "LANEMSG_HOOK", "LANEMSG_PYTHON",
        "CODEX_SESSION_ID", "CODEX_THREAD_ID", "CODEX_SANDBOX_NETWORK_DISABLED",
        "ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN",
        "ANTIGRAVITY_AGENTAPI_EXE", "LANEMSG_COALESCE_S", "LANEMSG_COALESCE_DIR", "LANEMSG_AGY_RELAY_DIR",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(lanemsg, "COALESCE_S", 0.0)
    (tmp_path / "no_claude").mkdir()
    monkeypatch.setenv("LANEMSG_RUNS_ROOT", str(tmp_path / "runs"))
    monkeypatch.setenv("LANEMSG_REGISTRY", str(tmp_path / "registry"))
    monkeypatch.setenv("LANEMSG_CLAUDE_SESSIONS", str(tmp_path / "no_claude"))
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    monkeypatch.setenv("LANEMSG_COALESCE_DIR", str(tmp_path / "coalesce"))
    monkeypatch.setenv("LANEMSG_AGY_RELAY_DIR", tempfile.mkdtemp(prefix="agylm", dir="/tmp"))


@pytest.fixture
def lane(tmp_path):
    def create(name="alpha", run="r1"):
        lane_dir = tmp_path / "runs" / run / "ctrl" / name
        lane_dir.mkdir(parents=True)
        return lanemsg.register_lane(lane_dir, name, lane_dir.parent)
    return create


def as_lane(monkeypatch, mailbox, attempt=1, engine="agy"):
    monkeypatch.setenv("LANEMSG_DIR", str(mailbox.path))
    monkeypatch.setenv("LANEMSG_ATTEMPT", str(attempt))
    monkeypatch.setenv("LANEMSG_ENGINE", engine)


def as_orchestrator(monkeypatch):
    for key in ("LANEMSG_DIR", "LANEMSG_ATTEMPT", "LANEMSG_ENGINE"):
        monkeypatch.delenv(key, raising=False)


def cli(capsys, *argv):
    code = lanemsg.main(list(argv))
    captured = capsys.readouterr()
    return code, captured.out.strip(), captured.err.strip()


def names(mailbox, queue, state):
    return sorted(path.stem for path in mailbox.dir(queue, state).glob("*.json"))


@pytest.fixture
def fake_claude(tmp_path, monkeypatch):
    sessions = tmp_path / "claude_sessions"
    sessions.mkdir()
    sock_path = os.path.join(tempfile.mkdtemp(prefix="lm", dir="/tmp"), "cc.sock")
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(sock_path)
    server.listen()
    received = []

    def serve():
        while True:
            try:
                conn, _ = server.accept()
            except OSError:
                return
            with conn:
                data = b""
                while True:
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data += chunk
                received.append(json.loads(data.decode()))
                conn.sendall(b'{"ok":true}\n')

    threading.Thread(target=serve, daemon=True).start()
    start = Path(f"/proc/{os.getpid()}/stat").read_text().rsplit(")", 1)[1].split()[19]
    orch_id = "11111111-2222-3333-4444-555555555555"
    (sessions / f"{os.getpid()}.json").write_text(json.dumps({
        "pid": os.getpid(), "procStart": start, "sessionId": orch_id,
        "name": "fake-orch", "messagingSocketPath": sock_path,
    }))
    monkeypatch.setenv("LANEMSG_CLAUDE_SESSIONS", str(sessions))
    yield received, orch_id
    server.close()


# ---- Lever 4: AGY worker hooks, install-hooks --agy, lane_engine ----

def test_agy_hooks_example_and_idempotent_install(tmp_path, monkeypatch):
    assert json.loads((REPO / "examples" / "agy-hooks.json").read_text()) == lanemsg.agy_hooks_config()

    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    cfg_path = home / ".gemini" / "config" / "hooks.json"
    cfg_path.parent.mkdir(parents=True)
    other = {"PreToolUse": [{"matcher": "run_command", "hooks": [{"command": "true"}]}]}
    cfg_path.write_text(json.dumps({"other-hook": other}))
    cfg_path.chmod(0o600)

    for _ in range(2):
        assert lanemsg.main(["install-hooks", "--agy"]) == 0
    installed = json.loads(cfg_path.read_text())
    assert installed["other-hook"] == other
    assert installed["lanemsg"] == lanemsg.agy_hooks_config()["lanemsg"]
    assert cfg_path.stat().st_mode & 0o777 == 0o600

    clean_env = {k: v for k, v in os.environ.items() if not k.startswith("LANEMSG_")}
    for ev, expected in (("SessionStart", {}), ("PreInvocation", {}), ("Stop", {"decision": "stop"})):
        cmd = installed["lanemsg"][ev][0]["command"]
        res = subprocess.run(cmd, shell=True, input="{}", capture_output=True, text=True, env=clean_env)
        assert res.returncode == 0
        assert json.loads(res.stdout) == expected

    project = tmp_path / "project"
    assert lanemsg.main(["install-hooks", "--agy", str(project)]) == 0
    assert json.loads((project / ".agents" / "hooks.json").read_text()) == lanemsg.agy_hooks_config()
    assert lanemsg.main(["install-hooks", "--agy", "--codex"]) == 1
    assert lanemsg.main(["install-hooks", "--agy", "--cursor"]) == 1


def test_agy_worker_lane_lifecycle(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="agy")

    def run_agy_hook(event, payload):
        monkeypatch.setattr(sys, "stdin", __import__("io").StringIO(json.dumps(payload)))
        assert lanemsg.hook_main(event) == 0
        return json.loads(capsys.readouterr().out)

    started = run_agy_hook("SessionStart", {"conversationId": "agy-conv-1"})
    msg_text = started["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "You are lane `r1/ctrl/alpha` (attempt 1)" in msg_text
    assert mailbox.session_for(1) == "agy-conv-1"

    assert run_agy_hook("PreInvocation", {"conversationId": "agy-conv-1", "invocationNum": 1}) == {}

    as_orchestrator(monkeypatch)
    cli(capsys, "send", "alpha", "use split B")
    as_lane(monkeypatch, mailbox, engine="agy")

    # Subagent with a different conversationId must NOT steal the message
    assert run_agy_hook("PreInvocation", {"conversationId": "agy-subagent-99", "invocationNum": 1}) == {}
    assert len(names(mailbox, "inbox", "new")) == 1

    delivered = run_agy_hook("PreInvocation", {"conversationId": "agy-conv-1", "invocationNum": 2})
    injected = delivered["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "use split B" in injected
    assert names(mailbox, "inbox", "new") == []
    # Routine note auto-closed on delivery
    assert len(names(mailbox, "inbox", "done")) == 1 and names(mailbox, "inbox", "cur") == []

    # Clean Stop returns {"decision": "stop"}
    assert run_agy_hook("Stop", {"conversationId": "agy-conv-1", "terminationReason": "NO_TOOL_CALL"}) == {
        "decision": "stop"
    }

    # Open ask triggers {"decision": "continue", "reason": ...}, unless terminationReason is ERROR/USER_CANCELED
    as_orchestrator(monkeypatch)
    cli(capsys, "ask", "alpha", "ready to merge?")
    as_lane(monkeypatch, mailbox, engine="agy")

    assert run_agy_hook("Stop", {"conversationId": "agy-conv-1", "terminationReason": "ERROR"}) == {
        "decision": "stop"
    }
    assert run_agy_hook("Stop", {"conversationId": "agy-conv-1", "terminationReason": "USER_CANCELED"}) == {
        "decision": "stop"
    }
    cont = run_agy_hook("Stop", {"conversationId": "agy-conv-1", "terminationReason": "NO_TOOL_CALL"})
    assert cont["decision"] == "continue" and "ready to merge?" in cont["reason"]


def test_agy_preinvocation_binds_if_session_start_skipped(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="agy")
    monkeypatch.setattr(sys, "stdin", __import__("io").StringIO(json.dumps({"conversationId": "agy-conv-late"})))
    assert lanemsg.hook_main("PreInvocation") == 0
    out = json.loads(capsys.readouterr().out)
    assert "You are lane `r1/ctrl/alpha`" in out["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert mailbox.session_for(1) == "agy-conv-late"


def test_agy_lane_engine_detection_and_run_warning(tmp_path, monkeypatch, capsys, lane):
    lane()
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.chdir(tmp_path)
    bindir = tmp_path / "bin"
    bindir.mkdir()
    agy_bin = bindir / "agy"
    agy_bin.write_text("#!/bin/sh\nexit 0\n")
    agy_bin.chmod(0o755)
    alias_bin = bindir / "agy-wrapper"
    alias_bin.symlink_to(agy_bin)
    monkeypatch.setenv("PATH", f"{bindir}{os.pathsep}{os.environ.get('PATH', '')}")
    assert lanemsg.lane_engine(str(agy_bin)) == "agy"
    assert lanemsg.lane_engine(str(alias_bin)) == "agy"

    launched = []
    monkeypatch.setattr(lanemsg.os, "execve", lambda path, argv, env: launched.append((argv, env)))
    code, _, err = cli(capsys, "run", "alpha", "--", "agy", "-p", "hi")
    assert code == 0 and launched[-1][1]["LANEMSG_ENGINE"] == "agy" and "install-hooks --agy" in err

    assert lanemsg.main(["install-hooks", "--agy"]) == 0
    assert cli(capsys, "run", "alpha", "--", "agy", "-p", "hi")[2] == ""
    assert launched[-1][1]["LANEMSG_ENGINE"] == "agy"


# ---- Lever 4: AGY orchestrator relay, post_to_agy, tell ----

def test_agy_orchestrator_relay_and_tell_round_trip(tmp_path, lane, monkeypatch, capsys):
    conv_id = "conv-agy-orch-001"
    secret = "super-secret-csrf-token-xyz"
    log_file = tmp_path / "agentapi_calls.jsonl"
    fake_agentapi = tmp_path / "fake_agentapi.py"
    fake_agentapi.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        f"with open({str(log_file)!r}, 'a') as f:\n"
        "    f.write(json.dumps({'argv': sys.argv[1:], 'csrf': os.environ.get('ANTIGRAVITY_CSRF_TOKEN'), "
        "'ls': os.environ.get('ANTIGRAVITY_LS_ADDRESS')}) + '\\n')\n"
    )
    fake_agentapi.chmod(0o755)

    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", conv_id)
    monkeypatch.setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:45678")
    monkeypatch.setenv("ANTIGRAVITY_CSRF_TOKEN", secret)
    monkeypatch.setenv("ANTIGRAVITY_AGENTAPI_EXE", str(fake_agentapi))
    monkeypatch.setattr(lanemsg, "agy_process", lambda pid: pid == os.getppid())

    relay_pid = None
    try:
        orch = lanemsg.orchestrator_ancestor()
        assert orch == {"agent": "agy", "session_id": conv_id, "host": socket.gethostname(), "pid": os.getppid()}

        sock_path = lanemsg.agy_socket_path(conv_id)
        assert sock_path.is_symlink()
        real_sock = Path(os.path.realpath(sock_path))
        assert real_sock.stat().st_mode & 0o777 == 0o600
        relay_pid = int(real_sock.stem.rsplit(".", 1)[1])

        assert lanemsg.ping_agy_relay(sock_path) is True
        assert lanemsg.receiver_gone({"agent": "agy", "session_id": conv_id, "host": socket.gethostname()}) is False

        # Ensure secret NEVER appears on disk anywhere in relay dir or mailbox
        mailbox = lane()
        mailbox.set_orchestrator(orch, "test")
        for root_dir in (Path(os.environ["LANEMSG_AGY_RELAY_DIR"]), mailbox.path):
            for p in root_dir.rglob("*"):
                if p.is_file() and not p.is_socket():
                    assert secret not in p.read_text(errors="ignore")

        as_lane(monkeypatch, mailbox, engine="devin")
        assert lanemsg.post_to_agy(orch, "hello from lane") == "sent to agy conversation"

        assert lanemsg.parse_target(f"agy:{conv_id}@h1") == {
            "agent": "agy", "session_id": conv_id, "host": "h1"
        }
        assert f"agy session {conv_id}" in lanemsg.describe(orch)

        # tell targeting agy orchestrator directly
        as_orchestrator(monkeypatch)
        code, out, _ = cli(capsys, "tell", f"agy:{conv_id}", "--wait", "--from", "Tester", "stopped lane")
        assert code == 0 and '"delivery": "delivered"' in out

        calls = [json.loads(line) for line in log_file.read_text().splitlines()]
        assert len(calls) == 2
        assert calls[0]["argv"][:3] == ["send-message", "--title=lanemsg", conv_id]
        assert calls[0]["argv"][3] == "hello from lane"
        assert calls[0]["csrf"] == secret and calls[0]["ls"] == "127.0.0.1:45678"
        assert "stopped lane" in calls[1]["argv"][3]
    finally:
        if relay_pid:
            try:
                os.kill(relay_pid, signal.SIGTERM)
            except OSError:
                pass


# ---- Lever 2 & 3: Auto-close notes, --ack, terse framing, token budgets ----

def test_auto_close_notes_explicit_ack_and_file_channel(tmp_path, monkeypatch, capsys):
    lane_dir = tmp_path / "runs" / "r1" / "ctrl" / "alpha"
    lane_dir.mkdir(parents=True)
    mailbox = lanemsg.register_lane(lane_dir, "alpha", lane_dir.parent)

    # Routine note: auto-closes to done, no ack prompt
    assert cli(capsys, "send", "alpha", "routine fyi")[0] == 0
    # Explicit --ack note: stays in cur, emits >>> lanemsg ack
    assert cli(capsys, "send", "--ack", "alpha", "must confirm")[0] == 0

    as_lane(monkeypatch, mailbox, engine="devin")
    text = lanemsg.run_hook("SessionStart", {"session_id": "s1"})["hookSpecificOutput"]["additionalContext"]
    assert "routine fyi" in text and "must confirm" in text
    assert len(names(mailbox, "inbox", "done")) == 1
    ack_id, = names(mailbox, "inbox", "cur")
    assert f"ack {ack_id}" in text
    # Routine note has no ack line
    routine_id, = names(mailbox, "inbox", "done")
    assert f"ack {routine_id}" not in text

    # File-channel note stays in cur and writes ACK to HEARTBEAT.md
    (lane_dir / "ORCHESTRATOR_NOTE_10_x.md").write_text("file note body")
    text2 = lanemsg.run_hook("PostToolUse", {"session_id": "s1", "tool_name": "exec"})["hookSpecificOutput"]["additionalContext"]
    assert "file note body" in text2 and "file ORCHESTRATOR_NOTE_10_x.md" in text2
    file_id = [mid for mid in names(mailbox, "inbox", "cur") if mid != ack_id][0]
    assert f"ack {file_id}" in text2
    assert cli(capsys, "ack", file_id)[0] == 0
    assert "ACK ORCHESTRATOR_NOTE_10_x.md" in (lane_dir / "HEARTBEAT.md").read_text()


def test_terse_formatting_identity_budgets_and_skill_length(lane, monkeypatch):
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="devin")
    non_codex = lanemsg.identity_block(mailbox, 1)
    assert len(non_codex) < 550

    monkeypatch.setenv("LANEMSG_ENGINE", "codex")
    codex_id = lanemsg.identity_block(mailbox, 1)
    assert len(codex_id) < 650
    assert " wait " in codex_id and "ask --wait" not in codex_id

    long_uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    ask_msg = mailbox.write("outbox", "ask", "which split?", {
        "agent": "lane", "lane": mailbox.lane["key"], "attempt": 1, "session_id": long_uuid
    }, wait=True)
    formatted = lanemsg.format_for_orchestrator(ask_msg, mailbox)
    assert long_uuid not in formatted
    assert formatted.count(ask_msg["id"]) == 1
    assert "(waiting; no relaunch)" in formatted

    skill_text = (REPO / "skills" / "lanemsg" / "SKILL.md").read_text()
    assert len(skill_text) < 2600
    assert "invoke_subagent" in skill_text and "swarm" in skill_text


# ---- Lever 1: Cross-lane push coalescing ----

def test_cross_lane_coalescing_collapses_three_lanes_into_one_turn(lane, monkeypatch, fake_claude):
    received, orch_id = fake_claude
    monkeypatch.setattr(lanemsg, "COALESCE_S", 0.3)
    monkeypatch.setenv("LANEMSG_COALESCE_S", "0.3")

    m1, m2, m3 = lane("alpha"), lane("beta"), lane("gamma")
    target = {"agent": "claude", "session_id": orch_id, "host": socket.gethostname()}
    for mb, body in ((m1, "alpha done"), (m2, "beta done"), (m3, "gamma done")):
        mb.set_orchestrator(target, "test")
        mb.write("outbox", "note", body, {"agent": "lane", "lane": mb.lane["key"], "attempt": 1})
        res = lanemsg.push_pending(mb, coalesce=True)
        assert res == [lanemsg.COALESCED_SENTINEL]

    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if len(received) >= 1 and all(not mb.has("outbox", "new") for mb in (m1, m2, m3)):
            break
        time.sleep(0.05)

    assert len(received) == 1
    content = received[0]["message"]["content"]
    assert "alpha done" in content and "beta done" in content and "gamma done" in content
    for mb in (m1, m2, m3):
        assert names(mb, "outbox", "new") == []
        assert len(names(mb, "outbox", "done")) == 1


def test_urgent_ask_wait_flushes_immediately_with_coalesced_notes(lane, monkeypatch, fake_claude):
    received, orch_id = fake_claude
    monkeypatch.setattr(lanemsg, "COALESCE_S", 5.0)
    monkeypatch.setenv("LANEMSG_COALESCE_S", "5.0")

    m1, m2 = lane("alpha"), lane("beta")
    target = {"agent": "claude", "session_id": orch_id, "host": socket.gethostname()}
    m1.set_orchestrator(target, "test")
    m2.set_orchestrator(target, "test")

    m1.write("outbox", "note", "background note from alpha", {"agent": "lane", "lane": m1.lane["key"], "attempt": 1})
    assert lanemsg.push_pending(m1, coalesce=True) == [lanemsg.COALESCED_SENTINEL]

    t0 = time.monotonic()
    q = m2.write("outbox", "ask", "need answer right now", {"agent": "lane", "lane": m2.lane["key"], "attempt": 1},
                 wait=True)
    res = lanemsg.push_pending(m2, coalesce=True)
    elapsed = time.monotonic() - t0

    assert elapsed < 2.5
    assert q["id"] in res
    assert len(received) == 1
    content = received[0]["message"]["content"]
    assert "background note from alpha" in content and "need answer right now" in content
    assert names(m1, "outbox", "new") == [] and len(names(m1, "outbox", "done")) == 1
    assert names(m2, "outbox", "new") == [] and names(m2, "outbox", "cur") == [q["id"]]


def test_coalesce_zero_posts_immediately_without_bucket(lane, monkeypatch, fake_claude):
    received, orch_id = fake_claude
    monkeypatch.setattr(lanemsg, "COALESCE_S", 0.0)
    mb = lane("alpha")
    mb.set_orchestrator({"agent": "claude", "session_id": orch_id, "host": socket.gethostname()}, "test")
    msg = mb.write("outbox", "note", "instant note", {"agent": "lane", "lane": mb.lane["key"], "attempt": 1})
    assert lanemsg.push_pending(mb, coalesce=True) == [msg["id"]]
    assert len(received) == 1 and "instant note" in received[0]["message"]["content"]
    assert not Path(os.environ["LANEMSG_COALESCE_DIR"]).exists()

    env_zero = {**os.environ, "LANEMSG_COALESCE_S": "0"}
    out0 = subprocess.run([sys.executable, "-c", f"import sys; sys.path.insert(0, {str(REPO)!r}); import lanemsg; print(lanemsg.COALESCE_S)"],
                          capture_output=True, text=True, check=True, env=env_zero).stdout.strip()
    assert out0 == "0.0"

    env_empty = {**os.environ, "LANEMSG_COALESCE_S": ""}
    out_def = subprocess.run([sys.executable, "-c", f"import sys; sys.path.insert(0, {str(REPO)!r}); import lanemsg; print(lanemsg.COALESCE_S)"],
                           capture_output=True, text=True, check=True, env=env_empty).stdout.strip()
    assert out_def == "15.0"
