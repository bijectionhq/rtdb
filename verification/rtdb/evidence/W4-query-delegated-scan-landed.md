# W4 query-delegated-scan-landed

- SHA: `66da2ab298de206b0dacace04b5923dc736e09ec`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 70.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh python3 /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-delegated-controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/kernel-wave/r-w4-query/build/r-w4-query-heavy-disk.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Query.DelegatedScan RTDB.Query.All` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w4-query/verification/rtdb/audit_axioms.py --module RTDB.Query.DelegatedScan --module RTDB.Query.All` (verification/rtdb): exit 0

Result: PASS
