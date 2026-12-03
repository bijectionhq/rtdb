# W9 delegated-scan-native-after-naming

- SHA: `8d9c02b78a46903341f626bd8c5a4cb0518cd30e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 64.5
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-query --features= --test scan delegated` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

## Compile diagnostic

Index and the Query library compiled. The scan integration binary stopped at `crates/query/tests/scan.rs:598` and `:626`, where the two L0 coverage fixtures call the withdrawn `Snapshot::through()` accessor.
No delegated fixture ran.
