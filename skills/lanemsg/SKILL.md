---
name: lanemsg
description: Two-way chat between a Claude Code, Codex, or agy orchestrator and Devin, Claude Code, or cross-node agy lanes. Use when launching, messaging, or answering lanes.
---

# lanemsg: cross-harness and cross-node lane chat

**Same-host `agy` ↔ `agy` uses native `invoke_subagent`/`send_message` or `swarm`, NOT `lanemsg`.** Use `lanemsg` only for cross-harness (e.g. `agy` ↔ Devin/Claude) or cross-node lanes. Full docs (incl. Codex/Cursor/Claude): `/data2/jjyeung/claude-devin-chat/README.md`.

## Launch a lane

1. Register once from your shell (sets you as receiver; relative names live under `/data2/jjyeung/lanemsg/lanes`):
   ```bash
   lanemsg register <run>/<lane>
   ```
2. Launch each attempt with `lanemsg run` (sets `LANEMSG_*`; works under `ssh`/`nohup`/`timeout`):
   ```bash
   # Devin (or agent/scripts/devin_lane.sh start <lane> <brief.md>)
   ssh <node> 'cd <project> && nohup timeout 8h lanemsg run <run>/<lane> -- devin -p --permission-mode dangerous --model <model> --prompt-file <brief> > <log> 2>&1 &'
   # Claude Code / gemini-agent / nv_agent.sh (`lanemsg install-hooks --claude` once)
   lanemsg run <run>/<lane> -- claude -p --dangerously-skip-permissions "$(cat <brief>)"
   # AGY worker (`lanemsg install-hooks --agy` once on that host)
   lanemsg run <run>/<lane> -- agy -p --dangerously-skip-permissions "$(cat <brief>)"
   ```

## Commands & delivery

```bash
lanemsg reply <id> "<answer>"          # answer a lane's question
lanemsg send [--ack] <lane> "<msg>"    # note (auto-closes on delivery unless --ack)
lanemsg ask <lane> "<question>"        # question the lane must answer
lanemsg inbox                          # open lane messages (incl. held/unpushed)
lanemsg lanes --all                    # registered lanes and queue counts
lanemsg status <lane>                  # mailbox state, sessions, recent events
lanemsg adopt <lane>                   # take over receiving after restart
lanemsg orchestrators                  # active orchestrator sessions
lanemsg tell all --from "<who>" "<msg>"  # notify active orchestrators (required when stopping another agent's work)
```

- **Coalescing & holds:** Routine lane notes wait `LANEMSG_NOTE_HOLD_S` (30m) unless `send --now`; cross-lane pushes coalesce `LANEMSG_COALESCE_S` (15s) on the orchestrator host (urgent `ask --wait` flushes immediately).
- **Waiting lanes:** `ask --wait` questions arrive marked `waiting; no relaunch`. If `lanemsg reply` reports `lane waiting in its session; do not relaunch`, do not relaunch; otherwise relaunch or resume the lane.
