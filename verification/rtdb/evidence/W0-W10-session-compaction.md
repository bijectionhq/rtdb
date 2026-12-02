# W0 W10-session-compaction

- SHA: `68c365cf821754f7765166e6b266a2a12e365658`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 30.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Execution.Sessions RTDB.System.Execution.Compaction` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Execution.Sessions --module RTDB.System.Execution.Compaction` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 85 jobs and the axiom audit checked 9,371 RTDB declarations.
The 84-module proof input and gate fingerprint at the tested SHA is `f1574fbd51ef4ce27d6a1535ae5c3ea2cb2f7e6592bb967d4c94f8e6b67f1eb6`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
