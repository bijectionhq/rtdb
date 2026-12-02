# W0 W10-catalog-outcome

- SHA: `114377df1fe0541816f98dfa4f144920b5bba52b`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 37.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Execution.CatalogReceipts RTDB.System.Default.Outcomes` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Execution.CatalogReceipts --module RTDB.System.Default.Outcomes` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 94 jobs and the axiom audit checked 9,913 RTDB declarations.
The 93-module proof input and gate fingerprint at the tested SHA is `2dcbef42482cfb5e8cd556c962028acd6f936fd30d9ae8256dfd0c18f4c5c0cf`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
