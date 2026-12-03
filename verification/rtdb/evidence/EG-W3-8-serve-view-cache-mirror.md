# EG-W3 8-serve-view-cache-mirror

- SHA: `78fc9980949fc83f52c7055a8a7c347947f4d0f0`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py view-cache` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/eg-multi-serve-replay.UpeqIA/view-cache-controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/rtdb/shells/view-cache.json` (.): exit 0
- The shell checked that a mirrored head matches the journal, that cut and history admission use the captured head, and that both query view forms carry the resulting root lease.
- The control script copied the manifest's four source files into a temporary directory and mutated each condition independently. The matching checks rejected replacing the journal equality guard with `false`, replacing the admission lease with `None`, using `Timestamp::MIN` as the history floor, and clearing the output view's lease.
- Axioms: none. This is source-structure evidence. The runtime fence and NC40 trace remain open.

Result: PASS
