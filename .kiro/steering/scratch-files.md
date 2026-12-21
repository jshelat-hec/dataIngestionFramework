# Scratch files

- Put every scratch or temporary file (Dev exports, diffs, run output, downloaded logs) in `.scratch/` at the workspace root. `.scratch/` is in `.gitignore`.
- Never read, write or edit files outside the workspace with the file tools (read, write, edit, append). Kiro snapshots each file a tool touches. For a path outside the workspace, such as `$env:TEMP`, the snapshot path includes the drive letter (`...\snapshots\<id>\c:\Users\...`). Windows rejects that path, and the tool call fails with `ENOENT ... mkdir`.
- Shell commands may still use `$env:TEMP` when the output never goes through the file tools. Prefer `.scratch/` anyway, so that one rule covers every case.
- Scratch files are not records. Anything worth keeping goes into a tracked file and the matching change log (`docs/version3_fix_plan.md` for version 3, `version4/version4_fix_plan.md` for version 4).
