# W0 W10-erasure-read

- SHA: `891093c105484596407d5587110809e6a2918efc`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 39.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Execution.ErasureRead` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Execution.ErasureRead` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 90 jobs and the axiom audit checked 9,560 RTDB declarations.
The 89-module proof input and gate fingerprint at the tested SHA is `2f78f83dc120c3c43988f3545ce80f304883b32255feb87ed284c3d71bed2507`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
