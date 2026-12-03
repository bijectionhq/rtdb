# W9 delegated-scan-cutover-native-retry

- SHA: `c7adcec1fdbe90fd413c724b6dd2a79075befb93`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 25.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-query --features= --test scan delegated` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

Cargo compiled Format and Trie after `6193d93bbe` and stopped in Index before reaching Query.

- `fold_meta/custody_transfer/dependent.rs` is missing `Basis`.
- `fold_meta/custody_transfer.rs` is missing `AnomalyCategory` and calls `values_mut` on a persistent map.
- `fold_meta/custody_placement.rs` reads the placement ID while moving its occurrence.
- `fold_meta/group_counts.rs` passes an RTDB value where the anomaly context requires JSON.
