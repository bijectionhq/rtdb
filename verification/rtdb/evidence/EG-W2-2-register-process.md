# EG-W2 2-register-process

- SHA: `2b4dfef39a988ba7705e629574e1a48ba9efdfde`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard cargo test --locked -p rtdb-simulation --features=dst --test cell cell_log_create_replays_across_processes` (rust): exit 0
  - Tests passed: 1
- `gate.py` exit: 0
- Axioms: none

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized \
CARGO_TARGET_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3 \
CARGO_BUILD_BUILD_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3/eg-w2-sim-build \
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
LANE=eg-w2-sim RTDB_HEAVY=/private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard \
python3 verification/rtdb/gate.py EG-W2 2-register-process --range HEAD..HEAD \
  --command 'cargo test --locked -p rtdb-simulation --features=dst --test cell cell_log_create_replays_across_processes'
```

Both children recovered the committed cold head after the lost register reply, recorded the same schedule, and the second replayed the first child's tape.
The production SNI cell replay and phase-1a red tapes remain unverified.

Result: PASS
