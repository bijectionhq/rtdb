# EG-W1 2b-serve-submit-runtime

- SHA: `98be98ae9f60a27a1a0be2de2ab6cb3f2b125348`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 20cb4fafaf3fffedefcac4ba1cb63ef4dab06041 HEAD -- rust/crates/flight-sql/src/adapter.rs rust/crates/flight-sql/src/config.rs rust/crates/flight-sql/src/lib.rs rust/crates/flight-sql/src/service.rs rust/crates/flight-sql/tests/flight/adapter.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD -- rust` (.): exit 0
- `CARGO_TARGET_DIR=$HOME/code/kernel-wave/targets/rtdb-t4`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`
- `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, `RUST_MIN_STACK=16777216`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo test --locked -p rtdb-flight-sql --features dst --test flight adapter_` (rust): exit 0
  - Three passed, covering Submit schema validation and a single authenticated writer binding, Read regression, and held Read delivery.

Result: PASS
