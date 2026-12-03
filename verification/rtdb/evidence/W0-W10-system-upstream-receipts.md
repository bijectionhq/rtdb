# W0 W10-system-upstream-receipts

- SHA: `d3dadebf2fc84258b5f0a03ea9c3c96417acaf9e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 42.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.ReadRepresentation RTDB.System.Assumptions.ErasureSettlement` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.ReadRepresentation --module RTDB.System.Assumptions.ErasureSettlement` (verification/rtdb): exit 0

Result: PASS

Lake completed all 119 jobs.
The axiom audit checked 12,274 declarations and the source fences passed.
The imported native receipt check now covers lookup through the authenticated settlement index.
All tracked proof and gate inputs matched this SHA.
The worktree status recorded the untracked local Lake cache.
The scoped import closure has 118 modules and fingerprint `93028711282601bb042c169c1feff01a9af068096ce5dd542468e858a8c57646`.
Use the [path and Git blob fingerprint procedure](W0-W10-retained-execution-rebase.md) with the three reported Lake targets.
