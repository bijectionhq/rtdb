# EG-W2 2-registry

- SHA: `9bd3073f2349f7a2ab7754a922ea2f863414ec39`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 81.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-registry.ywsQJD/verification/rtdb/audit_axioms.py --module RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/system/cell/closure.py --check-registry` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake env lean /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-registry-axioms.lean` (verification/rtdb): exit 0

The axiom audit checked 1,193 RTDB declarations.

```lean
import RTDB.System.Sim

#print axioms RTDB.System.Sim.Oracle.decides
#print axioms RTDB.System.Sim.verdict_iff
#print axioms RTDB.System.Sim.controls_rejected
#print axioms RTDB.System.Sim.every_assumption_accounted
#print axioms RTDB.System.Sim.every_class_controlled
#print axioms RTDB.System.Sim.beyond_model_confined
#print axioms RTDB.System.Sim.pairs_symmetric
#print axioms RTDB.System.Sim.closed_iff
```

```text
'RTDB.System.Sim.Oracle.decides' does not depend on any axioms
'RTDB.System.Sim.verdict_iff' depends on axioms: [propext, Quot.sound]
'RTDB.System.Sim.controls_rejected' depends on axioms: [propext, Quot.sound]
'RTDB.System.Sim.every_assumption_accounted' depends on axioms: [propext, Quot.sound]
'RTDB.System.Sim.every_class_controlled' depends on axioms: [propext]
'RTDB.System.Sim.beyond_model_confined' does not depend on any axioms
'RTDB.System.Sim.pairs_symmetric' depends on axioms: [propext, Quot.sound]
'RTDB.System.Sim.closed_iff' depends on axioms: [propext, Quot.sound]
```

This receipt covers the landed registry, the FMT v2 fault projection, and their Lean laws and controls.
The whole-cell process replay and production red tapes remain pending.

Result: PASS
