# EG-W3 change-feed

- SHA: `94cce782a929e51484c11959271285c2cd8391e7`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py change-feed` (.): exit 0

- Invocation: `BIJECTION_LOCAL_EXECUTION=owner-authorized LANE=eg-multi-holder python3 verification/rtdb/gate.py EG-W3 change-feed --range HEAD..HEAD --command 'git merge-base --is-ancestor HEAD origin/main' --command 'python3 verification/rtdb/shell_gate.py change-feed'`: exit 0.
- The shell covers file and event selection within the requested range and the flushed-file coverage refusals. It does not execute the change feed or verify its composition with the Fold port. No Rust or proof run. Axioms: none.

Result: PASS
