---
inclusion: always
---

# Session continuity

- Only one Kiro session works on this workspace. Long chats get compacted, and older turns (including tool calls and replies) can drop out of the agent's history. Missing history is never evidence that another session or person did the work.
- There are two change logs. Version 3 work: section 5 of `docs/version3_fix_plan.md`. Version 4 work (everything under `version4/`, `tests/unit_v4/`, `tests/dev_v4/`, and the Dev folder `dif_version4`): the change log in `version4/version4_fix_plan.md`. Work that touches both goes in both.
- Before saying who did something, or whether a step already ran, check the durable record: `git log` / `git status`, both change logs, and remote state (GitHub `origin`, the Dev workspace folders `/Workspace/Users/jshelat@hilcorp.com/dif_version3` and `/Workspace/Users/jshelat@hilcorp.com/dif_version4`). Any commit or change-log entry dated in this project and not explained otherwise was made by the agent.
- In the same turn as any action with side effects (code edits, git commit or push, uploads or runs in Databricks, config writes), add a dated line to the matching change log with what was done, where, and the result (commit hash, run ID). Commit it with the change.
- End every turn with a written report of what was done. Never end a turn with only a one-word reply.
- If unsure whether a step with side effects already ran, check the record above; if it is still unclear, ask the user instead of re-running it.
