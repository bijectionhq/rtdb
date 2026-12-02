# W0 W10-recorded-compaction

- SHA: `212b755764840335f22f42f348af7f07d2675017`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 32.3
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Execution.Compaction` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Execution.Compaction` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 85 jobs and the axiom audit checked 9,374 RTDB declarations.
The 84-module proof input and gate fingerprint at the tested SHA is `44885b2b88c954b475ba1e47998889e611cc86b1ad3c6b19811c789e591cde84`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
