# EG-W1 3-serve-flight-store-purge

- SHA: `511b93929b25262a26c60d4bab4cc772022d03f6`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `CARGO_TARGET_DIR=$HOME/code/kernel-wave/targets/rtdb-t4`
- `CARGO_BUILD_BUILD_DIR=$CARGO_TARGET_DIR/eg-multi-serve-w1-3-build`
- `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, `RUST_MIN_STACK=16777216`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo test --locked -p rtdb-flight-sql --features dst --test store_purge_wire` (rust): exit 0
  - Tests passed: 2, covering explicit zero versions and exact guard order.

Result: PASS
