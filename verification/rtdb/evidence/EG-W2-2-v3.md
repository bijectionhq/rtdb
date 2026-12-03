# EG-W2 2-v3

- SHA: `96f3ea1bfb166f3c74ae2d2f06cf34249e257177`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 68.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-v3.fZJfSA/verification/rtdb/audit_axioms.py --module RTDB.System.Sim` (verification/rtdb): exit 0

Result: PASS

The semaphore admitted the build with 60.7 GiB free.
The build completed 29 jobs and the axiom audit checked 3,996 RTDB declarations.
The build ran the v2 and v3 fault and stop controls, the scoped Release correlation controls, and the scoped append copy controls.
The native recorder and separate-process whole-cell replay remain unverified.
