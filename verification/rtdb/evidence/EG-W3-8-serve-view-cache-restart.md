# EG-W3 8-serve-view-cache-restart

- SHA: `ae0159ef9f1a1523bdb355de944fddcc9f04cc20`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 57.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py view-cache` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/eg-multi-serve-replay.UpeqIA/view-cache-restart-controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0

Result: PASS

## Checked behavior

Flight opens and reads the first batch before constructing the response stream.
Each attempt opens a new view and checks its captured lease before reading.
The gate rejected five mutations: bypassing the first-batch opener, skipping the captured lease, removing the retry bound, retrying all errors, and reopening after the schema was emitted.
Node and Flight execution and the end-to-end NC40 trace remain unverified by this structural gate.
