# EG-W1 2b-serve-submit-reverse

- SHA: `2f9813232084e01559a9eadcd34fb24dba97a4d0`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.1
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 98be98ae9f60a27a1a0be2de2ab6cb3f2b125348 HEAD -- rust` (.): exit 0
- `CARGO_TARGET_DIR=$HOME/code/kernel-wave/targets/rtdb-t4`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`
- The disk sample was taken before queueing. The launcher waits for 30 GiB free before starting Cargo and monitors the floor during each command.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo check --locked -p rtdb-conformance --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo check --locked -p rtdb-simulation --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo check --locked -p rtdb-multi --features dst` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo check --locked -p rtdb-server --features multi` (rust): exit 0

Result: PASS
