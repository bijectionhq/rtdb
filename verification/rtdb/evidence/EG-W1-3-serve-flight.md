# EG-W1 3-serve-flight

- SHA: `511b93929b25262a26c60d4bab4cc772022d03f6`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, `RUST_MIN_STACK=16777216`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/heavy cargo test --locked -p rtdb-flight-sql --features dst --test flight` (rust): exit 0
  - Tests passed: 95. Ignored: 2, both marked ignored in the baseline.
  - Both COORD:182 regressions passed.

A run at the same SHA with the default test stack exited 101 after the linked Rank test overflowed its stack.
The passing run uses the production server’s `rtdb_node::WORKER_STACK_BYTES`, and includes the linked Rank test.

Result: PASS
