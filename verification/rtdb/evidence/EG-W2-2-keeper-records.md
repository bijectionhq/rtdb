# EG-W2 2-keeper-records

- SHA: `eb4f9aa211eb263546fcef9a8c6325ffdefb903d` (Logkeeper `origin/main`)
- Worktree changes: none
- Cargo: `cargo 1.98.0-nightly (a335d47ff 2026-06-26)`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized CARGO_TARGET_DIR=/Users/sachaichbiah/code/kernel-wave/targets/rtdb-t3 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 LANE=eg-w2-sim /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard cargo test --locked -p logkeeper --features=testing --lib synced_media_keeps_the_masking_bit` (Logkeeper checkout): exit 0

Result: PASS

The semaphore admitted the run with 77.0 GiB free.
The focused regression captured equal payload bytes with distinct masking bits as distinct records at their respective positions.
The implementation uses the same capture callback on recovery and after sync.
The RTDB recorder integration and native whole-cell replay remain unverified.
