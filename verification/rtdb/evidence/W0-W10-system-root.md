# W0 W10-system-root

- SHA: `d50e18093ae30b22d6e2ff51616f9a9ed229205c`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 34.0
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 104 jobs and the axiom audit checked 10,431 RTDB declarations.
The 103-module proof input and gate fingerprint at the tested SHA is `7add3f7a048520ffe4e9feb7ff0f6d8fcfdf5e22c42ad54bf5e5acb9f35e46fa`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
