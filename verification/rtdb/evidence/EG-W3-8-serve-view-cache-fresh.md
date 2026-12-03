# EG-W3 8-serve-view-cache-fresh

- SHA: `2aa52fc5bfcfb223cc280fa96beb4d3b3cca56aa`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 50.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py view-cache` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/eg-multi-serve-replay.UpeqIA/view-cache-fresh-controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0

Result: PASS

## Checked behavior

The serving shell follows the fresh head and generation after `6b61b73d6f` retired root leases.
It checks admission and residency on the selected head and keeps Flight retries before output.
Seven isolated controls were rejected, covering the first-batch opener, first batch from an unrelated view, removal of the retry bound, retry of all errors, reopening after output, erasure checked against a different head, and generation checked against a different head.
The native Node and Flight checks and the end-to-end NC40 trace remain open.
