# W5 query-recency-landed

- SHA: `40a1f6a8c4b0470de7f9c75fbaef8c73b6876bfb`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh cargo test --locked -p rtdb-query --features= --lib recency_at_cut` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

The Query test target failed to compile before `recency_at_cut` ran.
The errors concern the removed snapshot checkpoint accessor, changed `read_set` table and time-map APIs, missing IID filters in synthesized page summaries, and fixtures that still call `LiveIndex::through`.
