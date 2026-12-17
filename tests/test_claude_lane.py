from __future__ import annotations

import http.server
import io
import json
import os
import shutil
import socket
import socketserver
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


def as_lane(monkeypatch, mailbox, attempt=1, engine="claude"):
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


def run_claude_hook(monkeypatch, capsys, event, payload, engine_flag="claude"):
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(payload)))
    argv = ["hook", *(["--engine", engine_flag] if engine_flag else []), event]
    assert lanemsg.main(argv) == 0
    out = capsys.readouterr().out.strip()
    return json.loads(out) if out else None


@pytest.fixture
def fake_claude_orch(tmp_path, monkeypatch):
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


def test_claude_hooks_example_and_idempotent_install(tmp_path, monkeypatch):
    expected = {"hooks": lanemsg.claude_hooks_config()}
    assert json.loads((REPO / "examples" / "claude-hooks.json").read_text()) == expected
    wrapper_hooks = Path("/home/jjyeung/agent_project/agent/scripts/gemini_lanemsg_hooks.json")
    if wrapper_hooks.exists():
        assert json.loads(wrapper_hooks.read_text()) == expected

    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    cfg_path = home / ".claude" / "settings.json"
    cfg_path.parent.mkdir(parents=True)
    rm_guard = {"matcher": "Bash", "hooks": [{"type": "command", "command": "python3 rm_guard.py", "timeout": 15}]}
    stale_pre = {"matcher": "^run_subagent$", "hooks": [{"type": "command", "command": "sh -c 'test -n \"$LANEMSG_HOOK\" || exit 0'"}]}
    prompt_guard = {"hooks": [{"type": "command", "command": "bash reminder.sh", "timeout": 5}]}
    cfg_path.write_text(json.dumps({
        "model": "claude-fable-5-2[1m]",
        "permissions": {"defaultMode": "auto"},
        "hooks": {
            "PreToolUse": [rm_guard, stale_pre],
            "UserPromptSubmit": [prompt_guard],
        },
    }))
    cfg_path.chmod(0o600)

    for _ in range(2):
        assert lanemsg.main(["install-hooks", "--claude"]) == 0
    installed = json.loads(cfg_path.read_text())
    assert installed["model"] == "claude-fable-5-2[1m]"
    assert installed["permissions"] == {"defaultMode": "auto"}
    assert cfg_path.stat().st_mode & 0o777 == 0o600
    assert installed["hooks"]["PreToolUse"] == [rm_guard]
    assert installed["hooks"]["UserPromptSubmit"][0] == prompt_guard
    assert len(installed["hooks"]["UserPromptSubmit"]) == 2
    for ev, entries in lanemsg.claude_hooks_config().items():
        assert installed["hooks"][ev][-len(entries):] == entries

    clean_env = {k: v for k, v in os.environ.items() if not k.startswith("LANEMSG_")}
    for ev in lanemsg.CLAUDE_HOOK_EVENTS:
        cmd = installed["hooks"][ev][-1]["hooks"][0]["command"]
        res = subprocess.run(cmd, shell=True, input='{"session_id": "x"}', capture_output=True, text=True, env=clean_env)
        assert res.returncode == 0 and res.stdout == ""

    project = tmp_path / "project"
    assert lanemsg.main(["install-hooks", "--claude", str(project)]) == 0
    assert json.loads((project / ".claude" / "settings.json").read_text()) == expected
    assert lanemsg.main(["install-hooks", "--claude", "--codex"]) == 1
    assert lanemsg.main(["install-hooks", "--claude", "--cursor"]) == 1
    assert lanemsg.main(["install-hooks", "--claude", "--agy"]) == 1


def test_claude_worker_lifecycle_subagent_isolation_failure_and_compaction(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="claude")

    started = run_claude_hook(monkeypatch, capsys, "SessionStart", {"session_id": "cc-1", "source": "startup"})
    ctx = started["hookSpecificOutput"]["additionalContext"]
    assert "You are lane `r1/ctrl/alpha` (attempt 1)" in ctx
    assert "ask --wait" in ctx
    assert mailbox.session_for(1) == "cc-1"

    # Quiet when no new mail
    assert run_claude_hook(monkeypatch, capsys, "PostToolUse", {"session_id": "cc-1", "tool_name": "Bash"}) is None
    assert run_claude_hook(monkeypatch, capsys, "PostToolUseFailure", {"session_id": "cc-1", "tool_name": "Bash"}) is None

    # Orchestrator sends a note; Claude subagent (agent_id present) and nested session must NOT steal it
    as_orchestrator(monkeypatch)
    cli(capsys, "send", "alpha", "switch to split B")
    as_lane(monkeypatch, mailbox, engine="claude")

    assert run_claude_hook(
        monkeypatch, capsys, "PostToolUse",
        {"session_id": "cc-1", "agent_id": "sub-abc", "agent_type": "general-purpose", "tool_name": "Bash"},
    ) is None
    assert run_claude_hook(
        monkeypatch, capsys, "PostToolUseFailure",
        {"session_id": "cc-1", "agent_id": "sub-abc", "tool_name": "Bash"},
    ) is None
    assert run_claude_hook(
        monkeypatch, capsys, "PostToolUse",
        {"session_id": "cc-nested", "tool_name": "Bash"},
    ) is None
    assert len(names(mailbox, "inbox", "new")) == 1

    # Even if LANEMSG_ENGINE fell back to devin (e.g. wrapper script), --engine claude still isolates subagents!
    monkeypatch.setenv("LANEMSG_ENGINE", "devin")
    assert run_claude_hook(
        monkeypatch, capsys, "PostToolUse",
        {"session_id": "cc-1", "agent_id": "sub-abc", "tool_name": "Bash"},
        engine_flag="claude",
    ) is None
    assert len(names(mailbox, "inbox", "new")) == 1
    monkeypatch.setenv("LANEMSG_ENGINE", "claude")

    # Failed tool call in main session delivers the message with hookEventName=PostToolUseFailure
    delivered = run_claude_hook(
        monkeypatch, capsys, "PostToolUseFailure",
        {"session_id": "cc-1", "tool_name": "Bash", "error": "exit 1"},
    )
    assert delivered["hookSpecificOutput"]["hookEventName"] == "PostToolUseFailure"
    assert "switch to split B" in delivered["hookSpecificOutput"]["additionalContext"]
    assert names(mailbox, "inbox", "new") == []
    assert len(names(mailbox, "inbox", "done")) == 1

    # Orchestrator asks a question; test compaction recovery (PostCompact -> PostToolUse, and PostCompact -> SessionStart)
    as_orchestrator(monkeypatch)
    cli(capsys, "ask", "alpha", "which checkpoint?")
    as_lane(monkeypatch, mailbox, engine="claude")

    q_out = run_claude_hook(monkeypatch, capsys, "PostToolUse", {"session_id": "cc-1", "tool_name": "Read"})
    assert "which checkpoint?" in q_out["hookSpecificOutput"]["additionalContext"]

    # PostCompact sets reinject="compact" -> next PostToolUse resurfaces identity AND still-open question
    assert run_claude_hook(monkeypatch, capsys, "PostCompact", {"session_id": "cc-1"}) is None
    # Subagent must not consume reinject
    assert run_claude_hook(
        monkeypatch, capsys, "PostToolUse",
        {"session_id": "cc-1", "agent_id": "sub-xyz", "tool_name": "Read"},
    ) is None
    after_compact = run_claude_hook(monkeypatch, capsys, "PostToolUse", {"session_id": "cc-1", "tool_name": "Read"})
    ac_ctx = after_compact["hookSpecificOutput"]["additionalContext"]
    assert "You are lane `r1/ctrl/alpha`" in ac_ctx and "which checkpoint?" in ac_ctx

    # If PostCompact is immediately followed by SessionStart(source="compact"), no double reinjection occurs
    assert run_claude_hook(monkeypatch, capsys, "PostCompact", {"session_id": "cc-1"}) is None
    ss_compact = run_claude_hook(monkeypatch, capsys, "SessionStart", {"session_id": "cc-1", "source": "compact"})
    assert "which checkpoint?" in ss_compact["hookSpecificOutput"]["additionalContext"]
    assert run_claude_hook(monkeypatch, capsys, "PostToolUse", {"session_id": "cc-1", "tool_name": "Read"}) is None

    # StopFailure flushes held notes and never blocks
    flushed = []
    monkeypatch.setattr(lanemsg, "push_quietly", lambda mb, flush=False: flushed.append(flush))
    assert run_claude_hook(monkeypatch, capsys, "StopFailure", {"session_id": "cc-1"}) is None
    assert flushed == [True]

    # Stop blocks on unanswered ask with repeat-final-report hint (up to MAX_STOP_REMINDERS=2)
    stop1 = run_claude_hook(monkeypatch, capsys, "Stop", {"session_id": "cc-1", "stop_hook_active": False})
    assert stop1["decision"] == "block"
    assert "which checkpoint?" in stop1["reason"]
    assert "repeating your final report" in stop1["reason"]
    stop2 = run_claude_hook(monkeypatch, capsys, "Stop", {"session_id": "cc-1", "stop_hook_active": True})
    assert stop2["decision"] == "block"
    assert run_claude_hook(monkeypatch, capsys, "Stop", {"session_id": "cc-1", "stop_hook_active": True}) is None


def test_claude_user_prompt_submit_binds_if_session_start_skipped(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="claude")
    out = run_claude_hook(monkeypatch, capsys, "UserPromptSubmit", {"session_id": "cc-late", "prompt": "go"})
    assert out["hookSpecificOutput"]["hookEventName"] == "UserPromptSubmit"
    assert "You are lane `r1/ctrl/alpha`" in out["hookSpecificOutput"]["additionalContext"]
    assert mailbox.session_for(1) == "cc-late"


def test_claude_lane_engine_detection_and_run_warning(tmp_path, monkeypatch, capsys, lane):
    lane()
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.chdir(tmp_path)
    bindir = tmp_path / "bin"
    bindir.mkdir()
    versions = tmp_path / "share" / "claude" / "versions"
    versions.mkdir(parents=True)
    ver_bin = versions / "2.1.332"
    ver_bin.write_text("#!/bin/sh\nexit 0\n")
    ver_bin.chmod(0o755)
    claude_link = bindir / "claude"
    claude_link.symlink_to(ver_bin)

    scripts = tmp_path / "scripts"
    scripts.mkdir()
    gem = scripts / "gemini_agent.sh"
    gem.write_text("#!/bin/sh\nexit 0\n")
    gem.chmod(0o755)
    nv = scripts / "nv_agent.sh"
    nv.write_text("#!/bin/sh\nexit 0\n")
    nv.chmod(0o755)
    (bindir / "gemini-agent").symlink_to(gem)
    (bindir / "argon-agent").symlink_to(gem)
    (bindir / "nv-agent").symlink_to(nv)
    monkeypatch.setenv("PATH", f"{bindir}{os.pathsep}{os.environ.get('PATH', '')}")

    for exe in (claude_link, ver_bin, bindir / "gemini-agent", bindir / "argon-agent", bindir / "nv-agent", gem, nv):
        assert lanemsg.lane_engine(str(exe)) == "claude"

    launched = []
    monkeypatch.setattr(lanemsg.os, "execve", lambda path, argv, env: launched.append((argv, env)))
    code, _, err = cli(capsys, "run", "alpha", "--", "claude", "-p", "hi")
    assert code == 0 and launched[-1][1]["LANEMSG_ENGINE"] == "claude" and "install-hooks --claude" in err

    # Sibling gemini_lanemsg_hooks.json satisfies gemini-agent / nv-agent without warning
    (scripts / "gemini_lanemsg_hooks.json").write_text(json.dumps({"hooks": lanemsg.claude_hooks_config()}))
    code_g, _, err_g = cli(capsys, "run", "alpha", "--", "gemini-agent", "hi")
    assert code_g == 0 and launched[-1][1]["LANEMSG_ENGINE"] == "claude" and err_g == ""
    code_nv, _, err_nv = cli(capsys, "run", "alpha", "--", "nv-agent", "hi")
    assert code_nv == 0 and launched[-1][1]["LANEMSG_ENGINE"] == "claude" and err_nv == ""

    assert lanemsg.main(["install-hooks", "--claude"]) == 0
    code2, _, err2 = cli(capsys, "run", "alpha", "--", "claude", "-p", "hi")
    assert code2 == 0 and err2 == "" and launched[-1][1]["LANEMSG_ENGINE"] == "claude"


@pytest.mark.skipif(not shutil.which("claude"), reason="claude CLI not installed")
def test_real_claude_cli_end_to_end_midrun_lanemsg(tmp_path, lane, monkeypatch, fake_claude_orch):
    """End-to-end test against the real claude binary using a loopback mock Anthropic API server ($0 cost)."""
    received, orch_id = fake_claude_orch
    mailbox = lane("alpha")
    mailbox.set_orchestrator({"agent": "claude", "session_id": orch_id, "host": socket.gethostname()}, "test")

    fake_home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(fake_home))
    assert lanemsg.main(["install-hooks", "--claude"]) == 0

    # Also pass an identical hooks file via --settings (as gemini_agent.sh / nv_agent.sh do) to prove deduplication
    dup_settings = tmp_path / "dup_settings.json"
    dup_settings.write_text(json.dumps({"hooks": lanemsg.claude_hooks_config()}))

    # Pre-queue an orchestrator question that will arrive mid-run during turn 1
    seen_requests = []
    state = {"turn": 0, "qid": None}
    lanemsg_cmd = f"{sys.executable} -B -I {lanemsg.SELF}"

    class MockAnthropic(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))).decode())
            state["turn"] += 1
            t = state["turn"]
            req_dump = json.dumps(req)
            seen_requests.append((t, req_dump))

            if t == 1:
                # Worker sends a note to orchestrator while orchestrator concurrently sends an ask
                q_msg = mailbox.write("inbox", "ask", "confirm seed 42?", {"agent": "claude", "session_id": orch_id, "name": "fake-orch"})
                state["qid"] = q_msg["id"]
                cmd = f"{lanemsg_cmd} send --now --wait 'worker alive' && exit 1"
                content = [{"type": "tool_use", "id": "tu_1", "name": "Bash", "input": {"command": cmd}}]
                sr = "tool_use"
            elif t == 2:
                # Try to stop without replying -> Stop hook should block!
                content = [{"type": "text", "text": "initial report"}]
                sr = "end_turn"
            elif t == 3:
                # Now reply to the orchestrator's question
                cmd = f"{lanemsg_cmd} reply --wait {state['qid']} 'yes seed 42'"
                content = [{"type": "tool_use", "id": "tu_2", "name": "Bash", "input": {"command": cmd}}]
                sr = "tool_use"
            else:
                content = [{"type": "text", "text": "final report with answer"}]
                sr = "end_turn"

            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            evs = [("message_start", {"type": "message_start", "message": {
                "id": f"msg_{t}", "type": "message", "role": "assistant", "model": req.get("model", "claude-opus-5-5"),
                "content": [], "stop_reason": None, "stop_sequence": None, "usage": {"input_tokens": 10, "output_tokens": 1},
            }})]
            for idx, blk in enumerate(content):
                if blk["type"] == "text":
                    evs += [
                        ("content_block_start", {"type": "content_block_start", "index": idx, "content_block": {"type": "text", "text": ""}}),
                        ("content_block_delta", {"type": "content_block_delta", "index": idx, "delta": {"type": "text_delta", "text": blk["text"]}}),
                        ("content_block_stop", {"type": "content_block_stop", "index": idx}),
                    ]
                else:
                    evs += [
                        ("content_block_start", {"type": "content_block_start", "index": idx, "content_block": {
                            "type": "tool_use", "id": blk["id"], "name": blk["name"], "input": {}}}),
                        ("content_block_delta", {"type": "content_block_delta", "index": idx, "delta": {
                            "type": "input_json_delta", "partial_json": json.dumps(blk["input"])}}),
                        ("content_block_stop", {"type": "content_block_stop", "index": idx}),
                    ]
            evs += [
                ("message_delta", {"type": "message_delta", "delta": {"stop_reason": sr, "stop_sequence": None}, "usage": {"output_tokens": 5}}),
                ("message_stop", {"type": "message_stop"}),
            ]
            for ev_name, payload in evs:
                self.wfile.write(f"event: {ev_name}\ndata: {json.dumps(payload)}\n\n".encode())
            self.wfile.flush()

    class Server(socketserver.ThreadingTCPServer):
        allow_reuse_address = True

    srv = Server(("127.0.0.1", 0), MockAnthropic)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    try:
        env = {k: v for k, v in os.environ.items() if k not in ("ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN")}
        env.update({
            "HOME": str(fake_home),
            "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{port}",
            "ANTHROPIC_API_KEY": "sk-test-e2e",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
        })
        res = subprocess.run(
            [sys.executable, "-B", "-I", str(lanemsg.SELF), "run", "alpha", "--",
             "claude", "-p", "--permission-mode", "bypassPermissions",
             "--setting-sources", "user", "--settings", str(dup_settings),
             "--no-session-persistence", "start task"],
            cwd=str(tmp_path), env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60,
        )
        assert res.returncode == 0, f"stderr={res.stderr}"
        assert "final report with answer" in res.stdout
        assert state["turn"] == 4

        # Turn 1 received SessionStart identity EXACTLY ONCE (user settings + --settings deduplicated)
        assert seen_requests[0][1].count("You are lane `r1/ctrl/alpha` (attempt 1)") == 1
        # Turn 2 received the mid-run ask via PostToolUseFailure (Bash exited 1)
        assert "confirm seed 42?" in seen_requests[1][1]
        # Turn 3 received the Stop block reminder (with repeat-final-report note)
        assert "waiting for your answer" in seen_requests[2][1]
        assert "repeating your final report" in seen_requests[2][1]

        # Orchestrator received BOTH the mid-run worker note and the reply to its ask
        orch_texts = [m["message"]["content"] for m in received]
        assert any("worker alive" in txt for txt in orch_texts)
        assert any("yes seed 42" in txt for txt in orch_texts)
        assert names(mailbox, "inbox", "new") == [] and names(mailbox, "inbox", "cur") == []
        assert mailbox.session_for(1) is not None
    finally:
        srv.shutdown()
