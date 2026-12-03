# EG-W3 8-serve-view-cache-horizon

- SHA: `6427fdbd99c0a8882d1d8f931c830340a86e59c2`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 74.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py view-cache` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/eg-multi-serve-replay.UpeqIA/view-cache-horizon-controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/rtdb/shells/view-cache.json` (.): exit 0
- The shell checked that mirrored admission uses the watermark, the clock bound, and the same view that produced the cut and lease. The active query view and captured query head both carry that lease.
- The five isolated controls rejected bypassing the clock bound or watermark, skipping the admission lease, substituting the history floor, and clearing the output lease.
- Axioms: none. This is source-structure evidence. The masking watermark runtime, typed terminal rejection on the mirrored path, and complete NC40 trace remain open.

Result: PASS
