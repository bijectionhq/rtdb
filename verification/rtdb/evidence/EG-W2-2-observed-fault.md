# EG-W2 2-observed-fault

- SHA: `b9ba409d8e64686725f0b00f6810926d494b604f`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 75.3
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-observed-fault.1m3Ra6/verification/rtdb/audit_axioms.py --module RTDB.System.Sim` (verification/rtdb): exit 0

Result: PASS

The build completed 35 jobs and the axiom audit checked 4,621 RTDB declarations.
The decoder accepted a route result as a firing cause in v2 and v3.
The controls rejected firings that cited only phase and arm markers.
Native whole-cell replay and production red tapes remain unverified.
