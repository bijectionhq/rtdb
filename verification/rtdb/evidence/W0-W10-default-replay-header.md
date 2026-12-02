# W0 W10-default-replay-header

- SHA: `ee4a1732cc6b578c98aa030a5b222ef8a9c9e73e`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 34.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.ReplayHeader` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.ReplayHeader` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 105 jobs and the axiom audit checked 10,500 RTDB declarations.
The 104-module proof input and gate fingerprint at the tested SHA is `3e67f67db79572cfec5ea1f7ac10171378cce897dd82da52aa897adac938987c`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
