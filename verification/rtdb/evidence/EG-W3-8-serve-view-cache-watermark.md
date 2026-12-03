# EG-W3 8-serve-view-cache-watermark

- SHA: `7c3edbf98508088ce5b910a9cce47b5976585666`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 68.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py view-cache` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/eg-multi-serve-replay.UpeqIA/view-cache-watermark-controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/rtdb/shells/view-cache.json` (.): exit 0
- The shell checked that `mirrored_head` uses the atomic journal probe's `agrees_through` decision before returning the mirrored view.
- The four isolated controls rejected bypassing that decision, skipping the admission lease, substituting the history floor, and clearing the output lease.
- Axioms: none. This is source-structure evidence. The masking watermark runtime, typed terminal rejection on the mirrored path, and NC40 trace remain open.

Result: PASS
