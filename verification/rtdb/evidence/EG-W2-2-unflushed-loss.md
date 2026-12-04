# EG-W2 2-unflushed-loss

- SHA: `e778365a6122faa1ffc987773e671beddf211b34`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 57.4
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard cargo test --locked -p rtdb-simulation --features=dst --test cell cell_declared_loss_without_checkpoint_retains_birth_root` (rust): exit 0
  - Tests passed: 1
- `gate.py` exit: 0

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized \
CARGO_TARGET_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3 \
CARGO_BUILD_BUILD_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3/eg-w2-sim-build \
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 \
LANE=eg-w2-sim RTDB_HEAVY=/private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard \
python3 verification/rtdb/gate.py EG-W2 2-unflushed-loss --range HEAD..HEAD \
  --command 'cargo test --locked -p rtdb-simulation --features=dst --test cell cell_declared_loss_without_checkpoint_retains_birth_root'
```

The selected regression passed with 13 cases filtered out.
It routes the loss seal through the RTDB adapter and sends delivered keeper requests to three native store mounts.
The scheduler drops two fence requests, and the terminal head reads back the empty birth cut, its exact root and the named successor.
The test also checks that insufficient evidence leaves the hot head unchanged.
Production name rebinding, the fork birth basis over synced keepers, and whole-cell replay remain unverified by this run.

Result: PASS
