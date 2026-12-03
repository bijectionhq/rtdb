# W5 horizon-and-tainted-fork-native-retry-landed

- SHA: `1eeef74f0edffdae97055b349acda88769b9bdc6`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 59.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-index --features= --lib -- restore_requires_flushed_rows store_hold_expiry_preserves_an_undrained_watch fold_meta::pins successor_notice` (rust): exit 0
  - Tests passed: 8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-maintenance --features= --lib --test jobs -- horizon cap_rewrite a_capped_input_merges fork` (rust): exit 0
  - Tests passed: 14

Result: PASS
