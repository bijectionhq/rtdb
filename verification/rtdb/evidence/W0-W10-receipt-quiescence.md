# W0 W10-receipt-quiescence

- SHA: `0ccb8e0cc309cb35880438306b999e1ad334033f`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 37.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Execution.CatalogReceipts RTDB.System.Execution.ErasureRead RTDB.System.Default.Quiescent` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Execution.CatalogReceipts --module RTDB.System.Execution.ErasureRead --module RTDB.System.Default.Quiescent` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 92 jobs and the axiom audit checked 9,617 RTDB declarations.
The 91-module proof input and gate fingerprint at the tested SHA is `6d7ef34386ad013caa87b8284cd3579fc7696df5526ae13d07b78635a08da3ac`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
