# W5 horizon-and-tainted-fork-landed

- SHA: `92007d20d2475db9404de1ddf684a729cf83068c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 70.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-index --features= --lib -- restore_requires_flushed_rows store_hold_expiry_preserves_an_undrained_watch fold_meta::pins successor_notice` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
