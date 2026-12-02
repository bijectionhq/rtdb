# W0 W10-default-read-basis

- SHA: `a8db20e12bea83335a1035bee21f7ddbfaa34719`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 38.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.ReadBasis` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.ReadBasis` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 95 jobs and the axiom audit checked 9,958 RTDB declarations.
The 94-module proof input and gate fingerprint at the tested SHA is `dd0737b4890fdb281b066baa599a24289add40c1a150318fc1dd7580e32e691d`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
