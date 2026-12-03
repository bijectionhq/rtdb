# EG-W2 2-oracles

- SHA: `9ad290254a0a955905fc6e9c16f8080cb4af566b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 52.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-serving.TurGDP/verification/rtdb/audit_axioms.py --module RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake env lean /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-oracles-axioms.lean` (verification/rtdb): exit 0

The axiom audit checked 1,325 RTDB declarations.
The build evaluated the matching, missing and detached copy controls, the repeated-phase rejection, and the control-triggered and self-referencing stop controls.

```lean
import RTDB.System.Sim

#print axioms RTDB.System.Sim.early_ack_rejected
#print axioms RTDB.System.Sim.control_plane_stop_rejected
#print axioms RTDB.System.Sim.unhealed_fault_rejected
#print axioms RTDB.System.Sim.traceKeeperAppends
#print axioms RTDB.System.Sim.traceControlPlaneStops
```

```text
'RTDB.System.Sim.early_ack_rejected' depends on axioms: [propext, Quot.sound]
'RTDB.System.Sim.control_plane_stop_rejected' depends on axioms: [propext, Quot.sound]
'RTDB.System.Sim.unhealed_fault_rejected' depends on axioms: [propext]
'RTDB.System.Sim.traceKeeperAppends' depends on axioms: [propext, Classical.choice, Quot.sound]
'RTDB.System.Sim.traceControlPlaneStops' depends on axioms: [propext, Classical.choice, Quot.sound]
```

Whole-cell replay and production red tapes remain pending.

Result: PASS
