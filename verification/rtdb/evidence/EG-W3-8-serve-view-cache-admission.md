# EG-W3 8-serve-view-cache-admission

- SHA: `c733ade20a94640f93465798373623f50cfe7d70`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 82.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py view-cache` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/eg-multi-serve-replay.UpeqIA/view-cache-admission-controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/rtdb/shells/view-cache.json` (.): exit 0
- The shell checked that shared admission uses the mirrored head that produced the cut and lease, with the watermark checked before selecting that head.
- The five isolated controls rejected bypassing shared admission or the watermark, skipping the admission lease, substituting the history floor, and clearing the output lease.
- Axioms: none. This is source-structure evidence. The masking watermark runtime, typed terminal rejection on the mirrored path, and complete NC40 trace remain open.

Result: PASS
