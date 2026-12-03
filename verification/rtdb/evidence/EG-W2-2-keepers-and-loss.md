# EG-W2 2-keepers-and-loss

- SHA: `65977047fe3aa5d201447c7ca5e083dedf0087ba`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 28.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim.Oracles.Keepers RTDB.System.Sim.Oracles.Loss` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-loss.jSPKpH/verification/rtdb/audit_axioms.py --module RTDB.System.Sim.Oracles.Keepers --module RTDB.System.Sim.Oracles.Loss` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake env lean /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-keepers-loss-axioms.lean` (verification/rtdb): exit 0

The build ran seven Lean jobs and the audit checked 2,162 built RTDB declarations.
The wrapper called `/Users/sachaichbiah/code/lk-kernel-wave/heavy.sh` and measured 31.2 GiB free when the semaphore admitted the build.

Each of these `RTDB.System.Sim` theorems depends only on `propext` and `Quot.sound`.

- `live_ensemble_change_rejected`
- `missing_live_ensemble_rejected`
- `silent_loss_rejected`
- `below_surviving_cut_rejected`
- `changed_survivor_prefix_rejected`

Result: PASS for the scoped Lean build and axiom checks.
