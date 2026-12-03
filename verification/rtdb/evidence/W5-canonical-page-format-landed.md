# W5 canonical-page-format-landed

- SHA: `dbfabe9af7d909122c082cb40e4cb4d3313eacec`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 44.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-format --features= --lib canonical_compaction_preserves_ordinals` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-format --features= --lib event_coordinates_round_trip_assigned_ordinals` (rust): exit 0
  - Tests passed: 1

Result: PASS
