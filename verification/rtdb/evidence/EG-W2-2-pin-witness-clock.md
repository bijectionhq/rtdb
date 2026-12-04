# EG-W2 2-pin-witness-clock

- SHA: `1a1c3158eb5c7e701b16c4848b4680730a939861`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 39.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim.Oracles.Clocks` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/eg-w2-sim/verification/rtdb/audit_axioms.py --module RTDB.System.Sim.Oracles.Clocks` (verification/rtdb): exit 0
- `gate.py` exit: 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 env lean /private/tmp/eg-w2-sim-chalk.PlrVHt/pin-witness-clock-axioms.lean` (verification/rtdb): exit 0
- Axioms for `clockConfinement`, `biased_keeper_witness_cannot_release_an_unexpired_pin` and `collection_at_the_pin_expiry_boundary_is_rejected`: `propext`, `Quot.sound`.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized \
CARGO_TARGET_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3 \
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 \
LANE=eg-w2-sim RTDB_HEAVY=/private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard \
python3 verification/rtdb/gate.py EG-W2 2-pin-witness-clock --range HEAD..HEAD \
  --lean RTDB.System.Sim.Oracles.Clocks
```

Lean completed five jobs and the module audit checked 1,087 RTDB declarations.
The controls accept a corrected witness minimum or a sufficient prior lower bound, and reject use of an unsupported fast witness or collection at the exact expiry boundary.
The production collection decision and retention under a biased keeper quorum remain unverified.

Result: PASS
