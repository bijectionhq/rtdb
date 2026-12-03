# W5 ordered-retirement-native-landed

- SHA: `d88f23e7b7eb492cc434238f9f20fdd2d11cc4b0`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 50.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-index --features= --lib retire` (rust): exit 0
  - Tests passed: 10
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-index --features= --lib a_scanned_file_carries_its_first_position` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-index --features= --lib the_vendored_store_filter_is_bijections_pinned_copy` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-index --features= --lib fold_metadata_and_sigma_cat_are_restored_by_install` (rust): exit 0
  - Tests passed: 1

Result: PASS
