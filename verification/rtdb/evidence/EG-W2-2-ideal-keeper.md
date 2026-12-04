# EG-W2 2-ideal-keeper

- SHA: `96ae91b438fafe4cb54105b6d74800a080cff60b`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard cargo test --locked -p rtdb-simulation --features=dst --test cell -- registers::cell_log_create_replays_across_processes durable_keepers::cell_durable_keeper_append_survives_a_lost_reply_and_reopen` (rust): exit 0
  - Tests passed: 2
- `gate.py` exit: 0
- Axioms: none

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized \
CARGO_TARGET_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3 \
CARGO_BUILD_BUILD_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3/eg-w2-sim-build \
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
LANE=eg-w2-sim RTDB_HEAVY=/private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard \
python3 verification/rtdb/gate.py EG-W2 2-ideal-keeper --range HEAD..HEAD \
  --command 'cargo test --locked -p rtdb-simulation --features=dst --test cell -- registers::cell_log_create_replays_across_processes durable_keepers::cell_durable_keeper_append_survives_a_lost_reply_and_reopen'
```

The head test replays the loss of a committed register reply across two processes.
The keeper test verifies signed time before any head write and recovers the exact sealed bytes and masking bits from three stores after losing one keeper's append reply.
The production SNI replay, composed trace and phase-1a red tapes remain unverified.

Result: PASS
