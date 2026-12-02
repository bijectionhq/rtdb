# W3 uncovered-interval-refresh

- SHA: `ee4cffe82c6f39f0dc1498ddf4651cea9d266ce9`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 35.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-reclaim --features= --test kernel -- interval` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-adapter -p rtdb-storage --features=` (rust): exit 0

Result: PASS

The focused refresh reran the 4,096-seed interval comparison after the additive erasure reader reached main.
The direct Adapter and Storage checks passed on that rebased source.
The earlier gate tested the multiple-gap regression at the maximum source coordinate.
