# EG-W2 2-object-and-authority

- SHA: `03ec78847da45eeb7eecfb0d387df335d51a0982`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 27.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim.Oracles.Storage RTDB.System.Sim.Oracles.Authority` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-storage.D9qucx/verification/rtdb/audit_axioms.py --module RTDB.System.Sim.Oracles.Storage --module RTDB.System.Sim.Oracles.Authority` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake env lean /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-object-authority-axioms.lean` (verification/rtdb): exit 0

The build ran six Lean jobs and the audit checked 2,129 built RTDB declarations.
The wrapper called `/Users/sachaichbiah/code/lk-kernel-wave/heavy.sh` and measured 30.8 GiB free when the semaphore admitted the build.

Each of these `RTDB.System.Sim` theorems depends only on `propext` and `Quot.sound`.

- `root_with_missing_object_rejected`
- `root_with_late_put_rejected`
- `root_with_stale_producer_rejected`
- `root_with_stale_replacement_rejected`
- `stale_epoch_commit_rejected`
- `stale_application_after_handoff_rejected`

Result: PASS for the scoped Lean build and axiom checks.
