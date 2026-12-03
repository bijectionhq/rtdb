# EG-W2 2-withdrawal

- SHA: `0ea8750cfc76d0206131854eb6a50bc03d635416`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim.Oracles.ServingWire` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-withdrawal.SDRpE5/verification/rtdb/audit_axioms.py --module RTDB.System.Sim.Oracles.ServingWire` (verification/rtdb): exit 0

Result: PASS

The semaphore admitted the build with 41.4 GiB free.
The build completed nine jobs and the axiom audit checked 1,216 RTDB declarations.
The scoped examples accept Release after an applied callback and reject absent demotion or intervening service.
Native whole-cell replay remains unverified.
