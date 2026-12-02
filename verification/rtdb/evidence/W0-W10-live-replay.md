# W0 W10-live-replay

- SHA: `e8ce92abf9ffb99c3e55447a3107f5688de23caf`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 33.0
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.Deployment RTDB.System.Execution.FeedHolds` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.Deployment --module RTDB.System.Execution.FeedHolds` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 70 jobs and the axiom audit checked 7,739 RTDB declarations.
The 69-module proof input and gate fingerprint at the tested SHA is `00a7b91d30128be6ada32325ef1f77f4a29d8e1d18d3937fc65b49490cacf81e`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
