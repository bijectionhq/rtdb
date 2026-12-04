# EG-W2 2-keeper-witness

- SHA: `2bbb36b47e6b41b3ea02b2d86c4a632de8380a13`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.5
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim.Oracles.Stamp` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/eg-w2-sim/verification/rtdb/audit_axioms.py --module RTDB.System.Sim.Oracles.Stamp` (verification/rtdb): exit 0
- `gate.py` exit: 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 env lean /private/tmp/eg-w2-sim-chalk.PlrVHt/keeper-witness-axioms.lean` (verification/rtdb): exit 0
- Axioms for `signedKeeperWitness` and the eight named `keeper_witness_*_rejected` theorems: `propext`, `Quot.sound`.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized \
CARGO_TARGET_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3 \
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 \
LANE=eg-w2-sim RTDB_HEAVY=/private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard \
python3 verification/rtdb/gate.py EG-W2 2-keeper-witness --range HEAD..HEAD \
  --lean RTDB.System.Sim.Oracles.Stamp
```

Lean completed five jobs and the module audit checked 2,198 RTDB declarations.
The controls reject changed cell or nonce, nonce reuse, unlisted or repeated keepers, insufficient zone diversity, widened bounds and altered acknowledgments.
The native witness projection, production SNI replay and red tapes remain unverified.

Result: PASS
