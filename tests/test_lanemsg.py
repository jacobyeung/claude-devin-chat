from __future__ import annotations

import argparse
import base64
import contextlib
import errno
import hashlib
import io
import json
import os
import shlex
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

ORCHESTRATOR_ID = "11111111-2222-3333-4444-555555555555"
CODEX_ID = "01a1155a-bea1-7b21-ae0e-3fb92b820cf5"


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    for key in ("LANEMSG_DIR", "LANEMSG_ATTEMPT", "LANEMSG_ENGINE", "LANEMSG_HOOK", "LANEMSG_PYTHON",
                "CODEX_SESSION_ID", "CODEX_THREAD_ID", "CODEX_SANDBOX_NETWORK_DISABLED",
                "ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN",
                "LANEMSG_COALESCE_S", "LANEMSG_COALESCE_DIR", "LANEMSG_AGY_RELAY_DIR"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(lanemsg, "COALESCE_S", 0.0)
    (tmp_path / "no_claude").mkdir()
    monkeypatch.setenv("LANEMSG_RUNS_ROOT", str(tmp_path / "runs"))
    monkeypatch.setenv("LANEMSG_REGISTRY", str(tmp_path / "registry"))
    monkeypatch.setenv("LANEMSG_CLAUDE_SESSIONS", str(tmp_path / "no_claude"))
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    monkeypatch.setenv("LANEMSG_COALESCE_DIR", str(tmp_path / "coalesce"))
    monkeypatch.setenv("LANEMSG_AGY_RELAY_DIR", str(tmp_path / "agy_relay"))


@pytest.fixture
def lane(tmp_path):
    def create(name="alpha", run="r1"):
        lane_dir = tmp_path / "runs" / run / "ctrl" / name
        lane_dir.mkdir(parents=True)
        return lanemsg.register_lane(lane_dir, name, lane_dir.parent)
    return create


@pytest.fixture
def fake_claude(tmp_path, monkeypatch):
    """A Claude Code session stand-in: a session file for this test process and an inbox socket server."""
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
                connection, _ = server.accept()
            except OSError:
                return
            with connection:
                data = b""
                while True:
                    chunk = connection.recv(65536)
                    if not chunk:
                        break
                    data += chunk
                received.append(json.loads(data.decode()))
                connection.sendall(b'{"ok":true}\n')
    threading.Thread(target=serve, daemon=True).start()
    start = Path(f"/proc/{os.getpid()}/stat").read_text().rsplit(")", 1)[1].split()[19]
    (sessions / f"{os.getpid()}.json").write_text(json.dumps({
        "pid": os.getpid(), "procStart": start, "sessionId": ORCHESTRATOR_ID, "name": "fake-orch",
        "messagingSocketPath": sock_path}))
    monkeypatch.setenv("LANEMSG_CLAUDE_SESSIONS", str(sessions))
    yield received
    server.close()


@pytest.fixture
def fake_codex():
    """A Codex app-server daemon stand-in: JSON-RPC over WebSocket on the control socket in CODEX_HOME, which is
    a symlink to a short /tmp path as in a real installation."""
    control = Path(os.environ["CODEX_HOME"]) / "app-server-control"
    control.mkdir(parents=True)
    sock_path = os.path.join(tempfile.mkdtemp(prefix="lm", dir="/tmp"), "codex.sock")
    os.symlink(sock_path, control / "app-server-control.sock")
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(sock_path)
    server.listen()
    daemon = {"threads": {CODEX_ID: "idle"}, "sources": {}, "steer_error": None, "calls": []}

    def handle(connection):
        with connection, connection.makefile("rb") as stream:
            head = [stream.readline()]
            while head[-1] not in (b"\r\n", b""):
                head.append(stream.readline())
            key = next(line.split(b":", 1)[1].strip() for line in head if line.lower().startswith(b"sec-websocket-key"))
            accept = base64.b64encode(hashlib.sha1(key + lanemsg.WEBSOCKET_GUID.encode()).digest())
            connection.sendall(b"HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: Upgrade\r\n"
                               b"sec-websocket-accept: " + accept + b"\r\n\r\n")
            while True:
                try:
                    request = json.loads(lanemsg.websocket_receive(stream))
                except OSError:
                    return
                if "id" not in request:
                    continue
                daemon["calls"].append((request["method"], request["params"]))
                lanemsg.websocket_send(connection, json.dumps({"method": "configWarning", "params": {}}), masked=False)
                thread = request["params"].get("threadId")
                status = daemon["threads"].get(thread, "notLoaded")
                result = {"thread/read": {"thread": {"id": thread, "status": {"type": status},
                                                     "source": daemon["sources"].get(thread, "cli")}},
                          "thread/turns/list": {"data": [{"id": f"turn-of-{thread}", "status": "inProgress"
                                                          if status == "active" else "completed"}]},
                          }.get(request["method"], {})
                reply = {"id": request["id"], "result": result}
                if request["method"] == "turn/steer" and daemon["steer_error"]:
                    reply = {"id": request["id"], "error": {"code": -32600, "message": daemon["steer_error"]}}
                lanemsg.websocket_send(connection, json.dumps(reply), masked=False)

    def serve():
        while True:
            try:
                connection, _ = server.accept()
            except OSError:
                return
            handle(connection)
    threading.Thread(target=serve, daemon=True).start()
    yield daemon
    server.close()


def as_lane(monkeypatch, mailbox, attempt=1, engine="devin"):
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


def hook(event, session="sess-A", **payload):
    return lanemsg.run_hook(event, {"session_id": session, "hook_event_name": event, **payload})


def context(output):
    return output["hookSpecificOutput"]["additionalContext"]


def names(mailbox, queue, state):
    return sorted(path.stem for path in mailbox.dir(queue, state).glob("*.json"))


def test_messages_reach_a_new_session_with_identity_and_commands(lane, monkeypatch, capsys):
    mailbox = lane()
    assert cli(capsys, "send", "alpha", "use", "split", "B")[0] == 0
    assert cli(capsys, "ask", "r1/ctrl/alpha", "what is 2+2?")[0] == 0
    as_lane(monkeypatch, mailbox)
    text = context(hook("SessionStart", source="startup"))
    assert "You are lane `r1/ctrl/alpha` (attempt 1)" in text
    assert "use split B" in text and "what is 2+2?" in text
    assert " reply " in text and " ack " in text and "ask --wait" in text
    assert names(mailbox, "inbox", "new") == []
    assert len(names(mailbox, "inbox", "cur")) == 1 and len(names(mailbox, "inbox", "done")) == 1
    assert mailbox.session_for(1) == "sess-A"


def test_a_nested_session_cannot_take_the_lanes_messages(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    assert hook("SessionStart", source="startup") is not None
    as_orchestrator(monkeypatch)
    cli(capsys, "send", "alpha", "for the lane only")
    as_lane(monkeypatch, mailbox)
    assert hook("SessionStart", session="sess-NESTED", source="startup") is None
    assert hook("PostToolUse", session="sess-NESTED", tool_name="exec") is None
    assert hook("Stop", session="sess-NESTED", stop_hook_active=False) is None
    assert len(names(mailbox, "inbox", "new")) == 1
    assert "for the lane only" in context(hook("PostToolUse", tool_name="exec"))


def test_post_tool_use_is_silent_without_messages_and_delivers_each_message_once(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", source="startup")
    assert hook("PostToolUse", tool_name="exec") is None
    as_orchestrator(monkeypatch)
    cli(capsys, "send", "alpha", "mid-run note")
    as_lane(monkeypatch, mailbox)
    assert "mid-run note" in context(hook("PostToolUse", tool_name="exec"))
    assert hook("PostToolUse", tool_name="exec") is None


def test_stop_delivers_new_messages_then_reminds_about_questions_at_most_twice(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", source="startup")
    as_orchestrator(monkeypatch)
    cli(capsys, "ask", "alpha", "ready to merge?")
    as_lane(monkeypatch, mailbox)
    first = hook("Stop", stop_hook_active=False)
    assert first["decision"] == "block" and "ready to merge?" in first["reason"]
    reminders = [hook("Stop", stop_hook_active=True) for _ in range(3)]
    assert [bool(item) for item in reminders] == [True, True, False]
    assert "waiting for your answer" in reminders[0]["reason"]
    assert hook("Stop", stop_hook_active=False) is None


def test_open_messages_resurface_in_the_next_attempts_session(lane, monkeypatch, capsys):
    mailbox = lane()
    cli(capsys, "ask", "alpha", "which split?")
    as_lane(monkeypatch, mailbox, attempt=1)
    hook("SessionStart", source="startup")
    as_lane(monkeypatch, mailbox, attempt=2)
    text = context(hook("SessionStart", session="sess-B", source="startup"))
    assert "Still open from earlier sessions" in text and "which split?" in text
    as_lane(monkeypatch, mailbox, attempt=3)
    resumed = context(hook("SessionStart", session="sess-B", source="resume"))
    assert "which split?" not in resumed


def test_subagent_events_do_not_receive_or_answer_the_lanes_messages(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", source="startup")
    assert hook("PreToolUse", tool_name="run_subagent", tool_use_id="t1",
                tool_input={"task": "x", "is_background": False}) is None
    as_orchestrator(monkeypatch)
    cli(capsys, "ask", "alpha", "status?")
    as_lane(monkeypatch, mailbox)
    assert hook("PostToolUse", tool_name="exec", tool_use_id="t2") is None
    assert hook("Stop", stop_hook_active=False) is None
    assert len(names(mailbox, "inbox", "new")) == 1
    output = hook("PostToolUse", tool_name="run_subagent", tool_use_id="t1", tool_input={"is_background": False},
                  tool_response={"success": True, "output": "Subagent agent_id=ab12 completed successfully:\n\ndone"})
    assert "status?" in context(output)


def test_background_subagent_hold_ends_when_its_result_is_read(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", source="startup")
    hook("PreToolUse", tool_name="run_subagent", tool_use_id="t1", tool_input={"is_background": True})
    hook("PostToolUse", tool_name="run_subagent", tool_use_id="t1", tool_input={"is_background": True},
         tool_response={"success": True, "output": "Subagent agent_id=ab12 started in the background"})
    as_orchestrator(monkeypatch)
    cli(capsys, "send", "alpha", "note during background work")
    as_lane(monkeypatch, mailbox)
    assert hook("PostToolUse", tool_name="exec", tool_use_id="t2") is None
    output = hook("PostToolUse", tool_name="read_subagent", tool_use_id="t3", tool_input={"agent_id": "ab12"},
                  tool_response={"success": True, "output": "Subagent ab12 completed successfully:\n\nok"})
    assert "note during background work" in context(output)
    assert not lanemsg.subagent_running(mailbox.state(), "sess-A")


def test_compaction_reinjects_identity_at_the_next_tool_call(lane, monkeypatch):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", source="startup")
    assert hook("PostCompaction", summary="...") is None
    assert "You are lane" in context(hook("PostToolUse", tool_name="exec"))
    assert hook("PostToolUse", tool_name="exec") is None


def test_question_round_trip_through_the_orchestrators_claude_session(lane, monkeypatch, capsys, fake_claude):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", source="startup")
    mailbox.set_orchestrator({"agent": "claude", "session_id": ORCHESTRATOR_ID}, "test")
    code, out, _ = cli(capsys, "ask", "may I use 8 GPUs?")
    assert code == 0 and "delivered to the orchestrator" in out
    pushed = fake_claude[-1]["message"]["content"]
    question_id = names(mailbox, "outbox", "cur")[0]
    assert fake_claude[-1]["type"] == "user" and "may I use 8 GPUs?" in pushed
    assert f"reply {question_id}" in pushed and "QUESTION from lane alpha (attempt 1, session sess-A)" in pushed
    as_orchestrator(monkeypatch)
    code, out, _ = cli(capsys, "reply", question_id, "yes,", "until", "06:30")
    assert code == 0
    assert names(mailbox, "outbox", "cur") == [] and names(mailbox, "outbox", "done") == [question_id]
    as_lane(monkeypatch, mailbox)
    text = context(hook("PostToolUse", tool_name="exec"))
    assert "yes, until 06:30" in text and f"answer to your message {question_id}" in text
    assert names(mailbox, "inbox", "cur") == []
    assert mailbox.orchestrator()["session_id"] == ORCHESTRATOR_ID


def test_unpushed_messages_wait_and_are_posted_once_an_orchestrator_exists(lane, monkeypatch, capsys, fake_claude):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    code, out, _ = cli(capsys, "send", "finished step 1")
    assert code == 0 and "queued" in out
    assert lanemsg.push_pending(mailbox) == []
    events = [json.loads(line)["event"] for line in (mailbox.path / "events.jsonl").read_text().splitlines()]
    assert events.count("push_failed") == 1
    copy, = mailbox.path.parent.glob("TO_ORCHESTRATOR_*.md")
    assert "finished step 1" in copy.read_text() and "NOTE from lane alpha (attempt 1)" in copy.read_text()
    as_orchestrator(monkeypatch)
    assert "fake-orch now receives messages" in cli(capsys, "adopt", "alpha")[1]
    assert names(mailbox, "outbox", "new") == []
    assert "finished step 1" in fake_claude[-1]["message"]["content"]


def test_orchestrator_messages_record_their_claude_session_as_the_reply_target(lane, capsys, fake_claude):
    mailbox = lane()
    cli(capsys, "send", "alpha", "hello")
    assert {**mailbox.orchestrator(), "set_at": None} == {
        "agent": "claude", "session_id": ORCHESTRATOR_ID, "name": "fake-orch", "host": socket.gethostname(),
        "set_by": "orchestrator wrote to the lane", "set_at": None}
    sender = mailbox.list("inbox")[0][1]["sender"]
    assert sender["agent"] == "claude" and sender["name"] == "fake-orch"


def test_answered_questions_and_acks_on_questions_are_refused(lane, monkeypatch, capsys):
    mailbox = lane()
    cli(capsys, "ask", "alpha", "which seed?")
    question_id = names(mailbox, "inbox", "new")[0]
    as_lane(monkeypatch, mailbox)
    code, _, err = cli(capsys, "ack", question_id)
    assert code == 1 and "is a question" in err
    assert cli(capsys, "reply", question_id, "seed 7")[0] == 0
    code, _, err = cli(capsys, "reply", question_id, "seed 8")
    assert code == 1 and "already answered" in err
    assert len(names(mailbox, "outbox", "new")) == 1


def test_codex_lanes_read_messages_with_the_inbox_command(lane, monkeypatch, capsys):
    mailbox = lane()
    cli(capsys, "send", "--ack", "alpha", "please rebase")
    as_lane(monkeypatch, mailbox, engine="codex")
    out = cli(capsys, "inbox")[1]
    assert "please rebase" in out
    note_id = names(mailbox, "inbox", "cur")[0]
    assert "Still open" in cli(capsys, "inbox")[1]
    assert cli(capsys, "ack", note_id)[0] == 0
    assert cli(capsys, "inbox")[1] == "no open messages"


def test_orchestrator_inbox_lists_lane_messages_and_marks_them_read(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    cli(capsys, "ask", "need a decision")
    cli(capsys, "send", "fyi")
    as_orchestrator(monkeypatch)
    out = cli(capsys, "inbox")[1]
    assert "need a decision" in out and "fyi" in out
    assert len(names(mailbox, "outbox", "cur")) == 1 and len(names(mailbox, "outbox", "done")) == 1
    assert "need a decision" in cli(capsys, "inbox")[1]


def test_lane_references_resolve_by_suffix_and_report_ambiguity(lane, capsys):
    lane("router", run="r1")
    lane("router", run="r2")
    lane("other", run="r2")
    code, _, err = cli(capsys, "send", "router", "x")
    assert code == 1 and "matches several lanes" in err
    assert cli(capsys, "send", "r2/ctrl/router", "x")[0] == 0
    assert cli(capsys, "send", "other", "x")[0] == 0
    code, _, err = cli(capsys, "send", "missing", "x")
    assert code == 1 and "no registered lane" in err


def test_concurrent_readers_deliver_each_message_exactly_once(lane, capsys, tmp_path):
    mailbox = lane()
    for index in range(30):
        cli(capsys, "send", "alpha", f"message {index}")
    script = (f"import sys; sys.path.insert(0, {str(REPO)!r}); import lanemsg, json; "
              f"print(json.dumps([m['id'] for m in lanemsg.Mailbox({str(mailbox.path)!r}).deliver(1, 's', 'race')]))")
    procs = [subprocess.Popen([sys.executable, "-c", script], stdout=subprocess.PIPE, env=os.environ.copy())
             for _ in range(6)]
    claimed = [message for proc in procs for message in json.loads(proc.communicate()[0])]
    assert len(claimed) == 30 and len(set(claimed)) == 30
    assert names(mailbox, "inbox", "new") == []


def test_hooks_are_inert_outside_lanes_and_install_idempotently(tmp_path):
    project = tmp_path / "project"
    (project / ".devin").mkdir(parents=True)
    other = {"matcher": "exec", "hooks": [{"type": "command", "command": "true"}]}
    (project / ".devin" / "hooks.v1.json").write_text(json.dumps({"PostToolUse": [other]}))
    for _ in range(2):
        lanemsg.main(["install-hooks", str(project)])
    config = json.loads((project / ".devin" / "hooks.v1.json").read_text())
    assert config["PostToolUse"][0] == other and len(config["PostToolUse"]) == 2
    assert set(config) == {"SessionStart", "UserPromptSubmit", "PostToolUse", "Stop", "PostCompaction", "PreToolUse"}
    command = config["Stop"][0]["hooks"][0]["command"]
    env = {key: value for key, value in os.environ.items() if not key.startswith("LANEMSG_")}
    result = subprocess.run(command, shell=True, input='{"session_id": "x"}', capture_output=True, text=True, env=env)
    assert result.returncode == 0 and result.stdout == ""


def test_example_hooks_file_matches_what_install_hooks_writes():
    assert json.loads((REPO / "examples" / "hooks.v1.json").read_text()) == lanemsg.hooks_config()


def test_default_locations_are_on_the_trinity_data_directory(tmp_path, monkeypatch):
    for key in ("LANEMSG_RUNS_ROOT", "LANEMSG_REGISTRY", "LANEMSG_CLAUDE_SESSIONS", "CODEX_HOME"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    assert lanemsg.runs_root() == Path("/data2/jjyeung/lanemsg/lanes")
    assert lanemsg.registry() == Path("/data2/jjyeung/lanemsg/registry")
    assert lanemsg.claude_sessions() == tmp_path / "home" / ".claude" / "sessions"
    assert lanemsg.codex_home() == tmp_path / "home" / ".codex"
    command = lanemsg.hooks_config()["Stop"][0]["hooks"][0]["command"]
    assert "${LANEMSG_PYTHON:-/data2/jjyeung/envs/miniforge3/bin/python}" in command


def test_hook_failures_never_break_the_lane(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    monkeypatch.setattr(lanemsg, "run_hook", lambda event, payload: 1 / 0)
    monkeypatch.setattr(sys, "stdin", __import__("io").StringIO("{}"))
    assert lanemsg.hook_main("PostToolUse") == 0
    assert "ZeroDivisionError" in (mailbox.path / "hook_errors.log").read_text()


def test_stale_binding_from_a_reused_attempt_number_is_set_aside(lane, monkeypatch):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", session="old-run", source="startup")
    mailbox.reset_binding(1)
    assert hook("SessionStart", session="new-run", source="startup") is not None
    assert mailbox.session_for(1) == "new-run"


def test_file_channel_notes_reach_the_lane_and_acks_land_in_heartbeat(tmp_path, monkeypatch, capsys):
    lane_dir = tmp_path / "runs" / "r1" / "ctrl" / "alpha"
    lane_dir.mkdir(parents=True)
    (lane_dir / "ORCHESTRATOR_NOTE_00_old.md").write_text("old note the lane already handled")
    (lane_dir / "HEARTBEAT.md").write_text("2026-10-06T00:00:00Z | ACK ORCHESTRATOR_NOTE_00_old.md\n")
    mailbox = lanemsg.register_lane(lane_dir, "alpha", lane_dir.parent)
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", source="startup")
    assert hook("PostToolUse", tool_name="exec") is None
    (lane_dir / "ORCHESTRATOR_NOTE_20_new.md").write_text("switch to split C")
    text = context(hook("PostToolUse", tool_name="exec"))
    assert "switch to split C" in text and "file ORCHESTRATOR_NOTE_20_new.md" in text
    assert "old note" not in text
    note_id = names(mailbox, "inbox", "cur")[0]
    assert cli(capsys, "ack", note_id)[0] == 0
    assert "ACK ORCHESTRATOR_NOTE_20_new.md" in (lane_dir / "HEARTBEAT.md").read_text()
    assert hook("PostToolUse", tool_name="exec") is None


def test_mailboxes_created_before_the_file_bridge_get_only_unacknowledged_notes(lane, monkeypatch):
    mailbox = lane()
    mailbox.update_state(lambda state: state.pop("imported_notes", None))
    lane_dir = mailbox.path.parent
    (lane_dir / "ORCHESTRATOR_NOTE_00_rule.md").write_text("old rule")
    (lane_dir / "ORCHESTRATOR_NOTE_10_pending.md").write_text("pending instruction")
    (lane_dir / "HEARTBEAT.md").write_text("t | ACK ORCHESTRATOR_NOTE_00_rule 2026-10-06T01:00Z\n")
    as_lane(monkeypatch, mailbox)
    text = context(hook("SessionStart", source="startup"))
    assert "pending instruction" in text and "old rule" not in text
    assert set(mailbox.state()["imported_notes"]) == {"ORCHESTRATOR_NOTE_00_rule.md", "ORCHESTRATOR_NOTE_10_pending.md"}


def test_claude_session_files_from_other_hosts_are_ignored(lane, capsys, fake_claude, tmp_path, monkeypatch):
    sessions = Path(os.environ["LANEMSG_CLAUDE_SESSIONS"])
    path = sessions / f"{os.getpid()}.json"
    data = json.loads(path.read_text())
    assert lanemsg.orchestrator_ancestor()["session_id"] == ORCHESTRATOR_ID
    path.write_text(json.dumps({**data, "pidDomain": "linux:0000000000000000:pid:[1]"}))
    assert lanemsg.orchestrator_ancestor() is None
    assert lanemsg.claude_socket({"session_id": ORCHESTRATOR_ID}) is None
    path.write_text(json.dumps({**data, "pidDomain": lanemsg.pid_domain()}))
    assert lanemsg.claude_socket({"session_id": ORCHESTRATOR_ID}) == data["messagingSocketPath"]


def codex_orchestrator(mailbox, host=None):
    mailbox.set_orchestrator({"agent": "codex", "session_id": CODEX_ID, "host": host or socket.gethostname()}, "test")


def last_event(mailbox):
    return json.loads((mailbox.path / "events.jsonl").read_text().splitlines()[-1])


def test_a_codex_orchestrator_is_recorded_from_its_shell_environment(lane, monkeypatch, capsys):
    mailbox = lane()
    monkeypatch.setenv("CODEX_SESSION_ID", CODEX_ID)
    monkeypatch.setenv("CODEX_THREAD_ID", "thread-of-a-subagent")
    monkeypatch.setattr(lanemsg, "codex_process", lambda pid: pid == os.getppid())
    assert cli(capsys, "send", "alpha", "hello")[0] == 0
    orchestrator = mailbox.orchestrator()
    assert (orchestrator["agent"], orchestrator["session_id"], orchestrator["host"]) == \
        ("codex", CODEX_ID, socket.gethostname())
    sender = mailbox.list("inbox")[0][1]["sender"]
    assert sender["thread_id"] == "thread-of-a-subagent" and sender["pid"] == os.getppid()
    as_lane(monkeypatch, mailbox)
    assert f"from orchestrator codex session {CODEX_ID}" in context(hook("SessionStart", source="startup"))


def test_the_nearest_orchestrator_up_the_process_tree_wins(fake_claude, monkeypatch):
    monkeypatch.setenv("CODEX_SESSION_ID", CODEX_ID)
    monkeypatch.setattr(lanemsg, "codex_process", lambda pid: pid == os.getppid())
    assert lanemsg.orchestrator_ancestor()["agent"] == "claude"
    sessions = Path(os.environ["LANEMSG_CLAUDE_SESSIONS"])
    data = json.loads((sessions / f"{os.getpid()}.json").read_text())
    (sessions / f"{os.getpid()}.json").rename(sessions / "moved.json.old")
    start = Path(f"/proc/{os.getppid()}/stat").read_text().rsplit(")", 1)[1].split()[19]
    (sessions / f"{os.getppid()}.json").write_text(json.dumps({**data, "pid": os.getppid(), "procStart": start}))
    monkeypatch.setattr(lanemsg, "codex_process", lambda pid: pid == os.getpid())
    assert lanemsg.orchestrator_ancestor()["agent"] == "codex"


def test_lane_messages_queue_as_the_next_turn_of_an_idle_codex_session(lane, monkeypatch, capsys, fake_codex):
    mailbox = lane()
    codex_orchestrator(mailbox)
    as_lane(monkeypatch, mailbox)
    code, out, _ = cli(capsys, "send", "finished", "step", "1")
    assert code == 0 and "delivered to the orchestrator" in out
    note_id, = names(mailbox, "outbox", "done")
    assert [method for method, _ in fake_codex["calls"]] == ["initialize", "thread/read", "thread/queue/add"]
    params = fake_codex["calls"][-1][1]
    assert params["threadId"] == CODEX_ID and params["clientUserMessageId"] == note_id
    assert "finished step 1" in params["input"][0]["text"] and "NOTE from lane alpha (attempt 1)" in params["input"][0]["text"]


def test_lane_questions_steer_into_the_running_turn_of_a_codex_session(lane, monkeypatch, capsys, fake_codex):
    fake_codex["threads"][CODEX_ID] = "active"
    mailbox = lane()
    codex_orchestrator(mailbox)
    as_lane(monkeypatch, mailbox)
    assert cli(capsys, "ask", "may I use 8 GPUs?")[0] == 0
    method, params = fake_codex["calls"][-1]
    assert method == "turn/steer" and params["expectedTurnId"] == f"turn-of-{CODEX_ID}" and params["threadId"] == CODEX_ID
    assert "may I use 8 GPUs?" in params["input"][0]["text"] and len(names(mailbox, "outbox", "cur")) == 1
    assert "steered into the running turn" in last_event(mailbox)["response"]


def test_a_turn_that_ends_before_the_steer_lands_gets_the_message_queued(lane, monkeypatch, capsys, fake_codex):
    fake_codex.update(threads={CODEX_ID: "active"}, steer_error="expected turn is not active")
    mailbox = lane()
    codex_orchestrator(mailbox)
    as_lane(monkeypatch, mailbox)
    assert "delivered" in cli(capsys, "send", "results are in")[1]
    assert [method for method, _ in fake_codex["calls"]][-2:] == ["turn/steer", "thread/queue/add"]


def test_the_subagent_that_launched_a_lane_gets_its_messages_while_it_runs(lane, monkeypatch, capsys, fake_codex):
    subagent = "01a1155d-e848-70c3-857e-e905d38e5ada"
    fake_codex.update(threads={CODEX_ID: "active", subagent: "active"},
                      sources={subagent: {"subAgent": {"thread_spawn": {"agent_path": "/root/devin_main_plan",
                                                                        "agent_nickname": "Peirce"}}}})
    mailbox = lane()
    mailbox.set_orchestrator({"agent": "codex", "session_id": CODEX_ID, "thread_id": subagent,
                              "host": socket.gethostname()}, "test")
    as_lane(monkeypatch, mailbox)
    assert "delivered" in cli(capsys, "send", "epoch 3 finished")[1]
    method, params = fake_codex["calls"][-1]
    assert method == "turn/steer" and params["threadId"] == subagent
    fake_codex["threads"][subagent] = "idle"
    assert "delivered" in cli(capsys, "send", "epoch 4 finished")[1]
    method, params = fake_codex["calls"][-1]
    assert method == "turn/steer" and params["threadId"] == CODEX_ID
    assert "epoch 4 finished" in params["input"][0]["text"]
    assert "meant for your subagent /root/devin_main_plan (Peirce), which runs no turn now" in params["input"][0]["text"]


def test_an_answer_goes_to_the_thread_that_asked(lane, monkeypatch, capsys, fake_codex):
    launcher, asker = "launcher-thread", "asking-thread"
    fake_codex["threads"].update({CODEX_ID: "active", launcher: "active", asker: "active"})
    mailbox = lane()
    mailbox.set_orchestrator({"agent": "codex", "session_id": CODEX_ID, "thread_id": launcher,
                              "host": socket.gethostname()}, "test")
    monkeypatch.setenv("CODEX_SESSION_ID", CODEX_ID)
    monkeypatch.setenv("CODEX_THREAD_ID", asker)
    monkeypatch.setattr(lanemsg, "codex_process", lambda pid: pid == os.getppid())
    cli(capsys, "ask", "alpha", "which seed?")
    assert mailbox.orchestrator()["thread_id"] == launcher
    question_id, = names(mailbox, "inbox", "new")
    as_lane(monkeypatch, mailbox)
    assert "delivered" in cli(capsys, "reply", question_id, "seed 7")[1]
    method, params = fake_codex["calls"][-1]
    assert method == "turn/steer" and params["threadId"] == asker and "seed 7" in params["input"][0]["text"]


def test_messages_for_an_unreachable_codex_session_wait_in_the_outbox(lane, monkeypatch, capsys, fake_codex):
    fake_codex["threads"].clear()
    mailbox = lane()
    codex_orchestrator(mailbox)
    as_lane(monkeypatch, mailbox)
    code, out, _ = cli(capsys, "send", "done")
    assert code == 0 and "queued" in out and len(names(mailbox, "outbox", "new")) == 1
    assert last_event(mailbox)["event"] == "push_failed" and "notLoaded" in last_event(mailbox)["error"]
    assert len(list(mailbox.path.parent.glob("TO_ORCHESTRATOR_*.md"))) == 1
    (Path(os.environ["CODEX_HOME"]) / "app-server-control" / "app-server-control.sock").rename(
        Path(os.environ["CODEX_HOME"]) / "moved.sock.old")
    assert lanemsg.push_pending(mailbox) == []
    assert "no Codex app-server daemon is running" in last_event(mailbox)["error"]


def test_lanes_on_other_hosts_relay_the_push_to_the_orchestrators_host(lane, monkeypatch, capsys, fake_codex):
    mailbox = lane()
    codex_orchestrator(mailbox, host="orchestrator-host")
    commands = []

    def ssh(argv, **kwargs):
        commands.append(argv)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            lanemsg.main(shlex.split(argv[-1])[3:])
        return subprocess.CompletedProcess(argv, 0, out.getvalue(), "")
    monkeypatch.setattr(lanemsg.subprocess, "run", ssh)
    monkeypatch.setattr(lanemsg.Mailbox, "find", lambda self, message_id: ("outbox", "new", {}))
    as_lane(monkeypatch, mailbox)
    code, out, _ = cli(capsys, "send", "from another node")
    assert code == 0 and "delivered to the orchestrator" in out
    assert commands[0][0] == "ssh" and commands[0][-2] == "orchestrator-host"
    assert shlex.split(commands[0][-1])[:4] == [sys.executable, "-I", str(lanemsg.SELF), "push"]
    assert fake_codex["calls"][-1][0] == "thread/queue/add" and names(mailbox, "outbox", "new") == []
    monkeypatch.setattr(lanemsg.subprocess, "run",
                        lambda argv, **kwargs: subprocess.CompletedProcess(argv, 255, "", "Connection refused"))
    assert "queued" in cli(capsys, "send", "second note")[1]
    assert last_event(mailbox)["error"] == "relay to orchestrator-host failed: Connection refused"


def test_tell_reaches_every_recently_active_orchestrator_session(lane, capsys, fake_codex):
    stale_session = "01a10000-0000-7000-8000-000000000000"
    codex_orchestrator(lane("alpha"))
    codex_orchestrator(lane("beta"))
    old = lane("gamma")
    old.set_orchestrator({"agent": "codex", "session_id": stale_session, "host": socket.gethostname()}, "test")
    two_days_ago = time.time() - 2 * 86400
    os.utime(old.path / "events.jsonl", (two_days_ago, two_days_ago))
    listing = cli(capsys, "orchestrators")[1]
    assert f"codex session {CODEX_ID}" in listing and "2 lanes" in listing and stale_session in listing
    code, out, _ = cli(capsys, "tell", "all", "--from", "Devin", "I stopped lane alpha; restart it whenever you like.")
    assert code == 0 and f"codex session {CODEX_ID}" in out and stale_session not in out
    method, params = fake_codex["calls"][-1]
    assert method == "thread/queue/add" and params["threadId"] == CODEX_ID
    assert "[lanemsg] NOTE from Devin" in params["input"][0]["text"]
    assert "restart it whenever you like" in params["input"][0]["text"]


def test_tell_runs_on_the_orchestrators_host(lane, monkeypatch, capsys, fake_codex):
    codex_orchestrator(lane(), host="orchestrator-host")
    commands = []

    def ssh(argv, input="", **kwargs):
        commands.append(argv)
        out = io.StringIO()
        monkeypatch.setattr(sys, "stdin", io.StringIO(input))
        with contextlib.redirect_stdout(out):
            lanemsg.main(shlex.split(argv[-1])[3:])
        return subprocess.CompletedProcess(argv, 0, out.getvalue(), "")
    monkeypatch.setattr(lanemsg.subprocess, "run", ssh)
    out = cli(capsys, "tell", CODEX_ID, "--from", "Devin", "stopped", "your", "lanes")[1]
    assert commands[0][-2] == "orchestrator-host"
    assert shlex.split(commands[0][-1])[3:8] == ["tell", "--here", "--from", "Devin", f"codex:{CODEX_ID}@orchestrator-host"]
    assert f"codex session {CODEX_ID} on orchestrator-host: queued" in out
    assert "stopped your lanes" in fake_codex["calls"][-1][1]["input"][0]["text"]


def test_register_records_the_calling_session_and_run_starts_numbered_attempts(tmp_path, capsys, fake_claude):
    code, out, _ = cli(capsys, "register", "r1/beta")
    assert code == 0 and "registered lane r1/beta" in out and "fake-orch" in out and " run r1/beta -- devin" in out
    mailbox = lanemsg.resolve_lane("beta")
    assert mailbox.path == (tmp_path / "runs" / "r1" / "beta" / "mail").resolve()
    assert mailbox.orchestrator()["session_id"] == ORCHESTRATOR_ID
    probe = "import json, os; print(json.dumps({k: v for k, v in os.environ.items() if k.startswith('LANEMSG_')}))"
    first, second = (json.loads(subprocess.run(
        [sys.executable, str(lanemsg.SELF), "run", "beta", "--", sys.executable, "-c", probe],
        capture_output=True, text=True, check=True).stdout) for _ in range(2))
    assert (first["LANEMSG_ATTEMPT"], second["LANEMSG_ATTEMPT"]) == ("1", "2")
    assert first["LANEMSG_DIR"] == str(mailbox.path.resolve()) and first["LANEMSG_HOOK"] == str(lanemsg.SELF)
    assert first["LANEMSG_PYTHON"] == sys.executable and first["LANEMSG_ENGINE"] == "devin"
    assert cli(capsys, "register", str(tmp_path / "runs" / "r1" / "gamma"), "--session", f"codex:{CODEX_ID}@h1")[0] == 0
    assert lanemsg.resolve_lane("gamma").orchestrator()["host"] == "h1"


def test_orchestrators_named_by_hand():
    assert lanemsg.parse_target(f"codex:{CODEX_ID}@trinity-3-13") == \
        {"agent": "codex", "session_id": CODEX_ID, "host": "trinity-3-13"}
    assert lanemsg.parse_target("fake-orch") == {"agent": "claude", "name": "fake-orch"}
    assert lanemsg.parse_target(f"claude:{ORCHESTRATOR_ID}") == {"agent": "claude", "session_id": ORCHESTRATOR_ID}


def test_install_hooks_merges_into_the_devin_user_config(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    path = tmp_path / "home" / ".config" / "devin" / "config.json"
    path.parent.mkdir(parents=True)
    guard = {"matcher": "exec", "hooks": [{"type": "command", "command": "guard"}]}
    path.write_text(json.dumps({"version": 1, "hooks": {"PreToolUse": [guard]}, "theme_mode": "dark"}))
    path.chmod(0o600)
    for _ in range(2):
        assert lanemsg.main(["install-hooks"]) == 0
    config = json.loads(path.read_text())
    assert config["version"] == 1 and config["theme_mode"] == "dark" and path.stat().st_mode & 0o777 == 0o600
    assert config["hooks"]["PreToolUse"] == [guard] + lanemsg.hooks_config()["PreToolUse"]
    assert {event: entries[-1:] for event, entries in config["hooks"].items()} == lanemsg.hooks_config()


def test_a_launch_inside_a_codex_thread_makes_that_thread_the_lanes_launcher(lane, monkeypatch, capsys):
    mailbox = lane()
    monkeypatch.setenv("CODEX_SESSION_ID", CODEX_ID)
    monkeypatch.setenv("CODEX_THREAD_ID", "launching-subagent")
    monkeypatch.setattr(lanemsg, "codex_process", lambda pid: pid == os.getppid())
    launched = []
    monkeypatch.setattr(lanemsg.os, "execve", lambda path, argv, env: launched.append((argv, env)))
    cli(capsys, "run", "alpha", "--", "sh", "-c", "true")
    argv, env = launched[0]
    assert argv == ["sh", "-c", "true"] and env["LANEMSG_ATTEMPT"] == "1" and env["LANEMSG_ENGINE"] == "devin"
    assert mailbox.orchestrator()["thread_id"] == "launching-subagent"


def test_instructions_name_lanemsg_when_the_command_on_path_is_this_file(tmp_path, monkeypatch):
    (tmp_path / "bin").mkdir()
    monkeypatch.setenv("PATH", str(tmp_path / "bin"))
    lanemsg.command.cache_clear()
    assert lanemsg.command() == f"{shlex.quote(sys.executable)} {shlex.quote(str(lanemsg.SELF))}"
    (tmp_path / "bin" / "lanemsg").symlink_to(lanemsg.SELF)
    lanemsg.command.cache_clear()
    assert lanemsg.command() == "lanemsg"
    lanemsg.command.cache_clear()


def test_routine_notes_wait_and_travel_with_the_lanes_next_question(lane, monkeypatch, capsys, fake_claude):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    assert "--now" in context(hook("SessionStart", source="startup"))
    mailbox.set_orchestrator({"agent": "claude", "session_id": ORCHESTRATOR_ID}, "test")
    code, out, _ = cli(capsys, "send", "step 1 done")
    assert code == 0 and "held" in out and fake_claude == []
    assert hook("PostToolUse", tool_name="exec") is None and fake_claude == []
    assert cli(capsys, "ask", "may I start step 2?")[0] == 0
    assert len(fake_claude) == 1
    pushed = fake_claude[0]["message"]["content"]
    assert pushed.index("step 1 done") < pushed.index("may I start step 2?")
    assert "[lanemsg] NOTE from lane alpha (attempt 1) | msg" in pushed and "No answer needed" not in pushed
    assert "[lanemsg] QUESTION from lane alpha (attempt 1, session sess-A) | msg" in pushed
    assert len(names(mailbox, "outbox", "done")) == 1 and len(names(mailbox, "outbox", "cur")) == 1


def test_held_notes_go_out_when_the_hold_expires_or_the_lane_stops(lane, monkeypatch, capsys, fake_claude):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", source="startup")
    mailbox.set_orchestrator({"agent": "claude", "session_id": ORCHESTRATOR_ID}, "test")
    cli(capsys, "send", "first finding")
    cli(capsys, "send", "second finding")
    assert fake_claude == []
    monkeypatch.setattr(lanemsg, "NOTE_HOLD_S", 0.0)
    assert hook("PostToolUse", tool_name="exec") is None
    assert len(fake_claude) == 1
    assert "first finding" in fake_claude[0]["message"]["content"]
    assert "second finding" in fake_claude[0]["message"]["content"]
    monkeypatch.setattr(lanemsg, "NOTE_HOLD_S", 1800.0)
    cli(capsys, "send", "final result")
    assert len(fake_claude) == 1
    assert hook("Stop", stop_hook_active=False) is None
    assert len(fake_claude) == 2 and "final result" in fake_claude[1]["message"]["content"]
    assert names(mailbox, "outbox", "new") == []


def test_now_notes_and_attempts_without_the_hold_instructions_go_out_at_once(lane, monkeypatch, capsys,
                                                                             fake_claude):
    mailbox = lane()
    mailbox.set_orchestrator({"agent": "claude", "session_id": ORCHESTRATOR_ID}, "test")
    as_lane(monkeypatch, mailbox, attempt=1)
    assert "delivered" in cli(capsys, "send", "attempt 1 never saw the hold")[1]
    as_lane(monkeypatch, mailbox, attempt=2)
    hook("SessionStart", session="sess-B", source="startup")
    assert "delivered" in cli(capsys, "send", "--now", "the job is stuck")[1]
    assert len(fake_claude) == 2 and "the job is stuck" in fake_claude[1]["message"]["content"]


def test_orchestrator_inbox_shows_and_takes_held_notes(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", source="startup")
    assert "held" in cli(capsys, "send", "fyi")[1]
    as_orchestrator(monkeypatch)
    out = cli(capsys, "inbox")[1]
    assert out.startswith("[held] [lanemsg] NOTE from lane alpha (attempt 1)") and "fyi" in out
    assert names(mailbox, "outbox", "new") == [] and len(names(mailbox, "outbox", "done")) == 1


def test_ask_wait_blocks_in_session_until_the_orchestrator_answers(lane, monkeypatch, capsys, fake_claude):
    mailbox = lane()
    heartbeat = mailbox.path.parent / "out" / "HEARTBEAT.log"
    heartbeat.parent.mkdir()
    heartbeat.write_text("")
    as_lane(monkeypatch, mailbox)
    hook("SessionStart", source="startup")
    mailbox.set_orchestrator({"agent": "claude", "session_id": ORCHESTRATOR_ID}, "test")
    monkeypatch.setattr(lanemsg, "WAIT_POLL_S", 0.05)
    replies = []

    def orchestrator():
        for _ in range(400):
            asked = names(mailbox, "outbox", "cur")
            if asked and (mailbox.path / "waiting" / asked[0]).exists():
                replies.append(lanemsg.cmd_reply(argparse.Namespace(orchestrator=True, id=asked[0], words=["seed 7"])))
                return
            time.sleep(0.02)
    helper = threading.Thread(target=orchestrator)
    helper.start()
    code, out, _ = cli(capsys, "ask", "--wait", "--timeout", "20", "which seed?")
    helper.join()
    assert code == 0 and "ANSWER from orchestrator fake-orch to your question" in out and out.endswith("seed 7")
    assert "waits in its running session (no relaunch needed)" in fake_claude[-1]["message"]["content"]
    assert "waiting in its session" in replies[0] and "do not relaunch" in replies[0]
    assert names(mailbox, "inbox", "new") == [] and len(names(mailbox, "inbox", "done")) == 1
    assert hook("PostToolUse", tool_name="exec") is None
    assert "waiting for the orchestrator's answer" in heartbeat.read_text()


def test_ask_wait_gives_up_cleanly_after_its_timeout(lane, monkeypatch, capsys, fake_claude):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    mailbox.set_orchestrator({"agent": "claude", "session_id": ORCHESTRATOR_ID}, "test")
    monkeypatch.setattr(lanemsg, "WAIT_POLL_S", 0.05)
    code, _, err = cli(capsys, "ask", "--wait", "--timeout", "0.2", "which seed?")
    question_id = names(mailbox, "outbox", "cur")[0]
    assert code == 1 and "no answer after" in err and f"answered/{question_id}" in err
    as_orchestrator(monkeypatch)
    code, out, _ = cli(capsys, "reply", question_id, "seed 7")
    assert code == 0 and "do not relaunch" not in out
    assert (mailbox.path / "answered" / question_id).read_text().strip() == names(mailbox, "inbox", "new")[0]


def test_another_live_sessions_lane_keeps_its_receiver(lane, capsys, fake_claude):
    mailbox = lane()
    sessions = Path(os.environ["LANEMSG_CLAUDE_SESSIONS"])
    other_sock = os.path.join(tempfile.mkdtemp(prefix="lm", dir="/tmp"), "other.sock")
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(other_sock)
    start = Path(f"/proc/{os.getppid()}/stat").read_text().rsplit(")", 1)[1].split()[19]
    other_id = "99999999-2222-3333-4444-555555555555"
    (sessions / f"{os.getppid()}.json").write_text(json.dumps({
        "pid": os.getppid(), "procStart": start, "sessionId": other_id, "name": "distill-orch",
        "messagingSocketPath": other_sock}))
    mailbox.set_orchestrator({"agent": "claude", "session_id": other_id, "name": "distill-orch",
                              "host": socket.gethostname()}, "register")
    code, out, _ = cli(capsys, "send", "alpha", "a note from another orchestrator")
    assert code == 0 and "still reports to orchestrator distill-orch" in out and "adopt alpha" in out
    assert mailbox.orchestrator()["session_id"] == other_id
    (sessions / f"{os.getppid()}.json").rename(sessions / "ended.json.old")
    cli(capsys, "send", "alpha", "the old receiver has ended")
    assert mailbox.orchestrator()["session_id"] == ORCHESTRATOR_ID
    server.close()


def test_a_reply_retried_after_a_timeout_does_not_answer_twice(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    cli(capsys, "ask", "which seed?")
    question_id = names(mailbox, "outbox", "new")[0]
    as_orchestrator(monkeypatch)
    real_move = lanemsg.Mailbox.move

    def interrupted(self, *args, **kwargs):
        raise KeyboardInterrupt
    monkeypatch.setattr(lanemsg.Mailbox, "move", interrupted)
    with pytest.raises(KeyboardInterrupt):
        lanemsg.main(["reply", question_id, "seed 7"])
    monkeypatch.setattr(lanemsg.Mailbox, "move", real_move)
    code, out, _ = cli(capsys, "reply", question_id, "seed 7")
    assert code == 0 and "already answers" in out
    assert len(names(mailbox, "inbox", "new")) == 1 and names(mailbox, "outbox", "done") == [question_id]
    code, _, err = cli(capsys, "reply", question_id, "seed 8")
    assert code == 1 and "already answered by" in err


def test_renames_retry_the_transient_errors_nfs_raises_under_load(tmp_path, monkeypatch):
    real_replace, calls = os.replace, []

    def flaky(source, target):
        calls.append(target)
        if len(calls) < 3:
            raise OSError(errno.EBUSY, "Device or resource busy")
        real_replace(source, target)
    monkeypatch.setattr(lanemsg.os, "replace", flaky)
    monkeypatch.setattr(lanemsg.time, "sleep", lambda seconds: None)
    lanemsg.write_atomic(tmp_path / "state.json", "{}\n")
    assert len(calls) == 3 and (tmp_path / "state.json").read_text() == "{}\n"


def test_hooks_hand_a_cross_host_push_to_a_detached_process(lane, monkeypatch):
    mailbox = lane()
    codex_orchestrator(mailbox, host="orchestrator-host")
    spawned = []
    monkeypatch.setattr(lanemsg.subprocess, "Popen", lambda argv, **kwargs: spawned.append((argv, kwargs)))
    lanemsg.push_quietly(mailbox, flush=True)
    argv, kwargs = spawned[0]
    assert argv[3:6] == ["push", "--relay", "--flush"] and kwargs["start_new_session"] is True


def test_websocket_frames_round_trip_at_every_length_encoding():
    left, right = socket.socketpair()
    with left, right, right.makefile("rb") as stream:
        for size in (5, 300, 70000):
            sender = threading.Thread(target=lanemsg.websocket_send, args=(left, "é" * size))
            sender.start()
            assert lanemsg.websocket_receive(stream) == "é" * size
            sender.join()


# Codex lanes: per-launch hooks, sandbox request relay, subagent isolation.

FAKE_APP_SERVER = r'''#!{python}
import json, os, sys
args = sys.argv[1:]
if args[-1:] != ["app-server"]:
    sys.exit(3)
log = os.environ["FAKE_CODEX_LOG"]
events = [value.split("=", 1)[0].split(".", 1)[1] for flag, value in zip(args, args[1:]) if flag == "-c"]
trusted = os.path.exists(log + ".trusted")
for line in sys.stdin:
    request = json.loads(line)
    if "id" not in request:
        continue
    method, result = request["method"], {{}}
    if method == "hooks/list":
        snake = {{"SessionStart": "session_start", "UserPromptSubmit": "user_prompt_submit",
                 "PostToolUse": "post_tool_use", "Stop": "stop"}}
        result = {{"data": [{{"cwd": request["params"]["cwds"][0], "hooks": [
            {{"key": "/home/u/.codex/hooks.json:pre_tool_use:0:0", "source": "user", "command": "rm_guard",
             "currentHash": "sha256:other", "trustStatus": "trusted"}}] + [
            {{"key": f"/<session-flags>/config.toml:{{snake[event]}}:0:0", "source": "sessionFlags",
             "command": "sh -c 'test -n \"$LANEMSG_HOOK\" || exit 0'", "currentHash": f"sha256:{{event}}",
             "trustStatus": "trusted" if trusted else "untrusted"}} for event in events]}}]}}
    elif method == "config/batchWrite":
        open(log + ".trusted", "w").write(json.dumps(request["params"]))
    with open(log, "a") as stream:
        stream.write(json.dumps([method, request.get("params")]) + "\n")
    print(json.dumps({{"id": request["id"], "result": result}}), flush=True)
'''


@pytest.fixture
def fake_codex_cli(tmp_path, monkeypatch):
    """A `codex` executable whose `app-server` speaks the stdio JSON-RPC that lanemsg uses to trust its hooks."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    executable = bin_dir / "codex"
    executable.write_text(FAKE_APP_SERVER.format(python=sys.executable))
    executable.chmod(0o755)
    log = tmp_path / "codex_calls.jsonl"
    monkeypatch.setenv("FAKE_CODEX_LOG", str(log))
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(lanemsg, "DATA_ROOT", tmp_path / "data_root")
    (tmp_path / "data_root").mkdir()
    Path(os.environ["CODEX_HOME"]).mkdir(parents=True, exist_ok=True)
    return {"path": str(executable), "log": log}


def no_delivery(monkeypatch):
    started = []
    monkeypatch.setattr(lanemsg, "start_delivery", lambda mailbox, message_id=None, flush=False:
                        started.append(message_id) or "delivery started")
    return started


def bash(output):
    return {"tool_name": "Bash", "tool_input": {"command": "lanemsg ..."}, "tool_response": output}


def test_codex_hook_flags_parse_as_toml_and_do_nothing_outside_lanes():
    tomllib = pytest.importorskip("tomllib")
    flags = lanemsg.codex_hook_flags()
    assert flags[::2] == ["-c"] * len(lanemsg.CODEX_HOOK_EVENTS)
    events = {}
    for value in flags[1::2]:
        key, _, toml_value = value.partition("=")
        events[key] = tomllib.loads(f"v = {toml_value}")["v"]
    assert set(events) == {f"hooks.{event}" for event in lanemsg.CODEX_HOOK_EVENTS}
    for key, groups in events.items():
        handler, = groups[0]["hooks"]
        assert groups[0]["matcher"] == "" and handler["type"] == "command" and handler["timeout"] == 30
        assert ("additionalContextLimit" in handler) == (key != "hooks.Stop")
        env = {name: value for name, value in os.environ.items() if not name.startswith("LANEMSG_")}
        result = subprocess.run(handler["command"], shell=True, input="{}", capture_output=True, text=True, env=env)
        assert result.returncode == 0 and result.stdout == ""


def test_codex_subagent_tool_calls_never_take_the_lanes_messages(lane, monkeypatch, capsys):
    mailbox = lane()
    cli(capsys, "send", "--ack", "alpha", "switch to split B")
    as_lane(monkeypatch, mailbox, engine="codex")
    assert "You are lane" in context(hook("SessionStart", source="startup"))
    assert names(mailbox, "inbox", "cur")
    cli(capsys, "--orchestrator", "send", "alpha", "and use seed 3")
    assert hook("PostToolUse", agent_id="sub-1", **bash("ok")) is None
    assert len(names(mailbox, "inbox", "new")) == 1
    assert "and use seed 3" in context(hook("PostToolUse", **bash("ok")))
    assert names(mailbox, "inbox", "new") == []


def test_codex_identity_teaches_ask_then_wait_and_no_polling(lane, monkeypatch):
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="codex")
    text = context(hook("SessionStart", source="startup"))
    assert "lanemsg" in text and " wait " in text and "ask --wait" not in text and "between work steps" not in text


def test_codex_compaction_shows_every_open_message_again(lane, monkeypatch, capsys):
    mailbox = lane()
    cli(capsys, "ask", "alpha", "which split?")
    as_lane(monkeypatch, mailbox, engine="codex")
    assert "which split?" in context(hook("SessionStart", source="startup"))
    assert "which split?" in context(hook("SessionStart", source="compact"))
    assert "which split?" not in context(hook("SessionStart", source="resume"))


def test_sandboxed_codex_lane_commands_become_requests_the_hook_runs_once(lane, monkeypatch, capsys):
    started = no_delivery(monkeypatch)
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="codex")
    hook("SessionStart", source="startup")
    monkeypatch.setenv("CODEX_SANDBOX_NETWORK_DISABLED", "1")
    code, out, _ = cli(capsys, "ask", "--wait", "--", "--may I use 8 GPUs?")
    assert code == 0 and lanemsg.REQUEST_TAG in out.splitlines()[-1] and "lanemsg" in out and " wait" in out
    assert names(mailbox, "outbox", "new") == []
    monkeypatch.delenv("CODEX_SANDBOX_NETWORK_DISABLED")
    result = context(hook("PostToolUse", **bash("noise before\n" + out + "\n")))
    assert "ran outside the sandbox" in result and "sent ask" in result
    question, = [message for _, message in mailbox.list("outbox")]
    assert question["body"] == "--may I use 8 GPUs?" and question["kind"] == "ask" and started == [question["id"]]
    assert hook("PostToolUse", **bash(out)) is None
    assert len(mailbox.list("outbox")) == 1


def test_requests_for_another_lane_or_attempt_are_ignored(lane, monkeypatch, capsys):
    no_delivery(monkeypatch)
    alpha, beta = lane("alpha"), lane("beta")
    as_lane(monkeypatch, alpha, attempt=2, engine="codex")
    hook("SessionStart", source="startup")
    forged = [lanemsg.proxy_request(beta, 2, ["send", "--", "hi"]), lanemsg.proxy_request(alpha, 1, ["send", "--", "hi"]),
              lanemsg.proxy_request(alpha, 2, ["register", "evil"])]
    result = hook("PostToolUse", **bash("\n".join(forged)))
    assert alpha.list("outbox") == [] and beta.list("outbox") == []
    assert result is not None and "refused a request for `register`" in context(result)


def test_requests_in_structured_tool_output_are_found(lane, monkeypatch):
    no_delivery(monkeypatch)
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="codex")
    hook("SessionStart", source="startup")
    request = lanemsg.proxy_request(mailbox, 1, ["send", "--now", "--", "done: 3 files"])
    assert "sent note" in context(hook("PostToolUse", **bash({"output": f"x\n{request}\n", "exit_code": 0})))
    assert [message["body"] for _, message in mailbox.list("outbox")] == ["done: 3 files"]


def test_sandboxed_messages_have_a_length_limit(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="codex")
    monkeypatch.setenv("CODEX_SANDBOX_NETWORK_DISABLED", "1")
    code, _, err = cli(capsys, "send", "x" * lanemsg.REQUEST_LIMIT)
    assert code == 1 and "too long" in err


def test_sandboxed_wait_reads_the_answer_and_the_hook_records_it(lane, monkeypatch, capsys):
    no_delivery(monkeypatch)
    monkeypatch.setattr(lanemsg, "WAIT_POLL_S", 0.05)
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="codex")
    hook("SessionStart", source="startup")
    assert cli(capsys, "ask", "which seed?")[0] == 0
    question, = [message["id"] for _, message in mailbox.list("outbox")]
    as_orchestrator(monkeypatch)
    assert cli(capsys, "reply", question, "seed 7")[0] == 0
    as_lane(monkeypatch, mailbox, engine="codex")
    monkeypatch.setenv("CODEX_SANDBOX_NETWORK_DISABLED", "1")
    code, out, _ = cli(capsys, "wait", "--timeout", "5")
    assert code == 0 and "seed 7" in out and lanemsg.REQUEST_TAG in out.splitlines()[-1]
    assert len(names(mailbox, "inbox", "new")) == 1 and not (mailbox.path / "waiting" / question).exists()
    monkeypatch.delenv("CODEX_SANDBOX_NETWORK_DISABLED")
    result = context(hook("PostToolUse", **bash(out)))
    assert f"recorded the answer to {question}" in result and "New message" not in result
    assert names(mailbox, "inbox", "new") == []


def test_wait_without_an_open_question_fails_clearly(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="codex")
    code, _, err = cli(capsys, "wait", "--timeout", "1")
    assert code == 1 and "no open question" in err


def test_codex_stop_asks_the_lane_to_repeat_its_final_report(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="codex")
    hook("SessionStart", source="startup")
    cli(capsys, "--orchestrator", "send", "alpha", "also report the seed")
    decision = hook("Stop", stop_hook_active=False)
    assert decision["decision"] == "block" and "repeating your final report" in decision["reason"]
    assert "also report the seed" in decision["reason"]


def test_run_gives_codex_lanes_their_hooks_and_trusts_them_once(lane, monkeypatch, capsys, fake_codex_cli):
    mailbox = lane()
    launched = []
    monkeypatch.setattr(lanemsg.os, "execve", lambda path, argv, env: launched.append((argv, env)))
    assert cli(capsys, "run", "alpha", "--", "codex", "exec", "-s", "read-only", "do it")[0] == 0
    argv, env = launched[-1]
    flags = lanemsg.codex_hook_flags()
    assert argv == ["codex", "exec", *flags, "-s", "read-only", "do it"] and env["LANEMSG_ENGINE"] == "codex"
    calls = [json.loads(line) for line in fake_codex_cli["log"].read_text().splitlines()]
    assert [method for method, _ in calls] == ["initialize", "hooks/list", "config/batchWrite"]
    edit, = calls[-1][1]["edits"]
    assert edit["keyPath"] == "hooks.state" and edit["mergeStrategy"] == "upsert"
    assert edit["value"] == {f"/<session-flags>/config.toml:{snake}:0:0": {"trusted_hash": f"sha256:{event}"}
                             for event, snake in zip(lanemsg.CODEX_HOOK_EVENTS,
                                                     ("session_start", "user_prompt_submit", "post_tool_use", "stop"))}
    Path(os.environ["CODEX_HOME"], "config.toml").write_text("".join(
        f'[hooks.state."{key}"]\ntrusted_hash = "{value["trusted_hash"]}"\n' for key, value in edit["value"].items()))
    assert cli(capsys, "run", "alpha", "--", "codex", "-m", "x", "--search")[0] == 0
    assert launched[-1][0] == ["codex", *flags, "-m", "x", "--search"]
    assert len(fake_codex_cli["log"].read_text().splitlines()) == 3
    assert cli(capsys, "run", "alpha", "--", "devin", "-p", "x")[0] in (0, 1)


def test_run_launches_codex_even_when_trust_fails(lane, monkeypatch, capsys, fake_codex_cli):
    lane()
    launched = []
    monkeypatch.setattr(lanemsg.os, "execve", lambda path, argv, env: launched.append(argv))
    monkeypatch.setattr(lanemsg, "trust_codex_hooks", lambda codex, flags: (_ for _ in ()).throw(OSError("boom")))
    code, _, err = cli(capsys, "run", "alpha", "--", "codex", "exec", "x")
    assert code == 0 and "could not trust" in err and "install-hooks --codex" in err and launched


def test_cursor_hooks_example_matches_install():
    assert json.loads((REPO / "examples" / "cursor-hooks.json").read_text()) == \
        {"version": 1, "hooks": lanemsg.cursor_hooks_config()}


def test_install_hooks_merges_into_the_cursor_user_config(tmp_path, monkeypatch):
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    path = home / ".cursor" / "hooks.json"
    path.parent.mkdir(parents=True)
    guard = {"command": "python3 /tmp/rm_guard.py", "matcher": "Delete", "timeout": 5}
    path.write_text(json.dumps({"version": 1, "hooks": {"preToolUse": [guard]}}))
    path.chmod(0o600)
    for _ in range(2):
        assert lanemsg.main(["install-hooks", "--cursor"]) == 0
    config = json.loads(path.read_text())
    assert config["version"] == 1 and path.stat().st_mode & 0o777 == 0o600
    assert config["hooks"]["preToolUse"] == [guard]
    assert config["hooks"]["stop"] == lanemsg.cursor_hooks_config()["stop"]
    assert {event: entries for event, entries in config["hooks"].items() if event != "preToolUse"} == \
        lanemsg.cursor_hooks_config()
    command = config["hooks"]["postToolUse"][0]["command"]
    env = {key: value for key, value in os.environ.items() if not key.startswith("LANEMSG_")}
    result = subprocess.run(command, shell=True, input='{"conversation_id": "x"}', capture_output=True, text=True,
                            env=env)
    assert result.returncode == 0 and result.stdout == ""
    project = tmp_path / "project"
    assert lanemsg.main(["install-hooks", "--cursor", str(project)]) == 0
    assert json.loads((project / ".cursor" / "hooks.json").read_text())["hooks"] == lanemsg.cursor_hooks_config()
    assert lanemsg.main(["install-hooks", "--cursor", "--codex"]) == 1


def test_cursor_lane_delivers_on_the_next_prompt_and_follows_up_on_stop(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox, engine="cursor")
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"conversation_id": "conv-1", "session_id": "other"})))
    assert lanemsg.hook_main("SessionStart") == 0
    started = json.loads(capsys.readouterr().out)
    assert "You are lane `r1/ctrl/alpha`" in started["additional_context"] and "hookSpecificOutput" not in started
    assert mailbox.session_for(1) == "conv-1"
    cli(capsys, "--orchestrator", "send", "alpha", "use split B")
    as_lane(monkeypatch, mailbox, engine="cursor")
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"conversation_id": "conv-1"})))
    assert lanemsg.hook_main("UserPromptSubmit") == 0
    delivered = json.loads(capsys.readouterr().out)
    assert "use split B" in delivered["additional_context"] and "You are lane" in delivered["additional_context"]
    assert names(mailbox, "inbox", "new") == []
    assert hook("PostToolUse", conversation_id="conv-1", tool_name="Shell") is None
    cli(capsys, "--orchestrator", "ask", "alpha", "ready to merge?")
    as_lane(monkeypatch, mailbox, engine="cursor")
    assert hook("PostToolUse", conversation_id="conv-sub", subagent_id="sub-1", tool_name="Shell") is None
    assert len(names(mailbox, "inbox", "new")) == 1
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"conversation_id": "conv-1", "status": "aborted"})))
    assert lanemsg.hook_main("Stop") == 0 and capsys.readouterr().out == ""
    assert len(names(mailbox, "inbox", "new")) == 1
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"conversation_id": "conv-1", "status": "completed"})))
    assert lanemsg.hook_main("Stop") == 0
    followed = json.loads(capsys.readouterr().out)
    assert "ready to merge?" in followed["followup_message"] and "decision" not in followed


def test_a_devin_hook_still_prints_devin_output(lane, monkeypatch, capsys):
    mailbox = lane()
    as_lane(monkeypatch, mailbox)
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"session_id": "sess-A"})))
    assert lanemsg.hook_main("SessionStart") == 0
    output = json.loads(capsys.readouterr().out)
    assert "You are lane" in output["hookSpecificOutput"]["additionalContext"]


def test_agent_is_a_cursor_lane_only_when_it_is_cursor_agent(tmp_path, monkeypatch, capsys, lane):
    lane()
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    bindir = tmp_path / "bin"
    bindir.mkdir()
    target = bindir / "cursor-agent"
    target.write_text("#!/bin/sh\nexit 0\n")
    target.chmod(0o755)
    (bindir / "agent").symlink_to(target)
    other = bindir / "other-agent"
    other.write_text("#!/bin/sh\nexit 0\n")
    other.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bindir}{os.pathsep}{os.environ.get('PATH', '')}")
    launched = []
    monkeypatch.setattr(lanemsg.os, "execve", lambda path, argv, env: launched.append((argv, env)))
    code, _, err = cli(capsys, "run", "alpha", "--", "agent", "-p", "hi")
    assert code == 0 and launched[-1][1]["LANEMSG_ENGINE"] == "cursor" and "install-hooks --cursor" in err
    assert lanemsg.main(["install-hooks", "--cursor"]) == 0
    assert cli(capsys, "run", "alpha", "--", "agent", "-p", "hi")[2] == ""
    assert launched[-1][1]["LANEMSG_ENGINE"] == "cursor"
    assert cli(capsys, "run", "alpha", "--", "other-agent", "-p", "hi")[0] == 0
    assert launched[-1][1]["LANEMSG_ENGINE"] == "devin"
