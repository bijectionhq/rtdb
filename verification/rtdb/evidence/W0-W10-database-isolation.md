# W0 W10-database-isolation

- SHA: `3d533a72b289046a1e84aa2aeb9d2bdfd4ba23dd`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 30.2
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Execution.Isolation` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Execution.Isolation` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 86 jobs and the axiom audit checked 9,410 RTDB declarations.
The 85-module proof input and gate fingerprint at the tested SHA is `ac2d8621ef3ffa8d81d7150e7cfc137e2ebc7a8536a5b77a931e682157dbf923`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
