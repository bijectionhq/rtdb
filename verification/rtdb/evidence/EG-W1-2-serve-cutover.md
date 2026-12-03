# EG-W1 2-serve-cutover

- SHA: `f0136fbba6759cb1105a7f4ec40cd30c17b20964`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 71.4
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `CARGO_TARGET_DIR=$HOME/code/kernel-wave/targets/rtdb-t4`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`
- `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo check --locked -p rtdb-node --features multi --tests` (rust): exit 101
  - Cargo passed Index and stopped in the Maintenance library before compiling Node.
  - `key_tables.rs:76` cannot convert a publication `File` into `ObjectRef`. This produced E0277 and an iterator E0599.
  - `merge.rs:683` calls the removed `Snapshot::catalog_checkpoint` method and produced E0599.
- The gate exited 1. It stopped before `cargo check --locked -p rtdb-flight-sql --features dst --tests`. No test ran.

Result: FAIL — command exited 101
