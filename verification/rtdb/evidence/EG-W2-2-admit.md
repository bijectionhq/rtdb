# EG-W2 2-admit

- SHA: `415ba6903cae552903ccd680dc4ce4f47affddfe`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 28.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim.Oracles.Admit` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-admit.UxraVy/verification/rtdb/audit_axioms.py --module RTDB.System.Sim.Oracles.Admit` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake env lean /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-admit-axioms.lean` (verification/rtdb): exit 0

The build ran four Lean jobs and the audit checked 886 built RTDB declarations.
The wrapper called `/Users/sachaichbiah/code/lk-kernel-wave/heavy.sh` and measured 31.1 GiB free when the semaphore admitted the build.

`RTDB.System.Sim.refused_durable_effect_rejected` and `RTDB.System.Sim.refused_charge_rejected` depend only on `propext` and `Quot.sound`.

Result: PASS for the scoped Lean build and axiom checks.
