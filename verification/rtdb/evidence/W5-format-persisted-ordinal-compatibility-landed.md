# W5 format-persisted-ordinal-compatibility-landed

- SHA: `73d04b79e9c132091077688aba6e51f10baaeca9`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 65.4
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh cargo test --locked -p rtdb-format --features= --lib -- canonical_compaction governed_live_pages_record_the_admitted_ordinal_order` (rust): exit 0
  - Tests passed: 3

Result: PASS
