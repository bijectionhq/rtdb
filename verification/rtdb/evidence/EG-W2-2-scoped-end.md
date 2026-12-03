# EG-W2 2-scoped-end

- SHA: `fbb19269007c5e070a698f165f64b09a013cd858`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 75.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim.Oracles.ServingWire` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-end.iLTpnf/verification/rtdb/audit_axioms.py --module RTDB.System.Sim.Oracles.ServingWire` (verification/rtdb): exit 0

Result: PASS

The build completed nine jobs and the axiom audit checked 1,221 RTDB declarations.
The scoped checker accepted withdrawal before an ambiguous End reply and rejected absent demotion, a mismatched terminal position, and a call that cited a different effect.
Native whole-cell replay remains unverified.
