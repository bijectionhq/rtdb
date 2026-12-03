# W0 W10-held-erasure-view

- SHA: `e20fc67a403e1d12cf322a09ceb676feffa96234`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 47.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.ErasureHeldView` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.ErasureHeldView` (verification/rtdb): exit 0

Result: PASS

Lake built 129 jobs with the working-tree `System.lean` and `ErasureHeldView.lean`.
The source fences passed and the axiom audit checked 12,851 imported RTDB declarations.
The boundary control checks that the reader clock can already reach the deadline at `now + uncertainty = deadline`.
The checked tracked tree is `c17b0e6246daa51fbfd99530af570b6805f08d23`.
The landed proof at `e0248584d0` matches that tree's 128-module source and gate fingerprint `23b43be1feae2c402906f6dedcdd78f82633bc1c7d43bae90b8456b08c79ff78`.
Use the [fingerprint procedure](W0-W10-first-key-settlement-direct.md) with roots `RTDB.System` and `RTDB.System.Assumptions.ErasureHeldView`.
