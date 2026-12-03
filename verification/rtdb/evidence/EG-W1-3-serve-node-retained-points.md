# EG-W1 3-serve-node-retained-points

- SHA: `ddb01d2d20b94f19e7d1779a90be524dffd4f113`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 70.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `CARGO_TARGET_DIR=$HOME/code/kernel-wave/targets/rtdb-t4`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`
- `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, `RUST_MIN_STACK=16777216`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo test --locked -p rtdb-node --features multi --test entity_directory sealed_directory_points_survive_missing_history_relocation_and_erase` (rust): exit 101
  - One failed at `rust/crates/node/tests/entity_directory.rs:207`.
  - The exact-key read returned `rtdb.storage/missing-object` for `tables/public$docs/meta/l00-rc-b00.arrow` after the test removed that metadata and retained the sealed directory and data file.

Result: FAIL — command exited 101
