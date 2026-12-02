# W0 W10-default-read-writer

- SHA: `1e293d0eb2f86baf06e9ef7abd34a268e11d9226`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 32.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.ReadRepresentation RTDB.System.Default.WriterSchedule` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.ReadRepresentation --module RTDB.System.Default.WriterSchedule` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 100 jobs and the axiom audit checked 10,299 RTDB declarations.
The 99-module proof input and gate fingerprint at the tested SHA is `0a423354c7c52d502bf6c162120c95b5d37e88995f027023b0b7986f087f1473`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
