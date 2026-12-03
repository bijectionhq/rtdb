# EG-W2 2-cell-inputs

- SHA: `f650767425063549e7b40a85b7946f995f0dc46c`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard cargo test --locked -p rtdb-simulation --features=dst --test cell cell_` (rust): exit 0
  - Tests passed: 12
- `gate.py` exit: 0
- Axioms: none

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized \
CARGO_TARGET_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3 \
CARGO_BUILD_BUILD_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3/eg-w2-sim-build \
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
LANE=eg-w2-sim RTDB_HEAVY=/private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard \
python3 verification/rtdb/gate.py EG-W2 2-cell-inputs --range HEAD..HEAD \
  --command 'cargo test --locked -p rtdb-simulation --features=dst --test cell cell_'
```

The selected tests cover the fault plan, virtual clock, schedule tape, copy projection and committed head-register write with a lost reply.
The whole-cell production replay and phase-1a red tapes remain unverified.

Result: PASS
