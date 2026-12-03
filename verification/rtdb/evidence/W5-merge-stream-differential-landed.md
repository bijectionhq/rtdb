# W5 merge-stream-differential-landed

- SHA: `f25376257cf6fcb94decb5eb99d12d4f6c61dfc7`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 66.1
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh bash /tmp/rtdb-w5-fresh-oracles-retry.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area compaction_step` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh cargo test --locked -p rtdb-maintenance --features= --lib refinement` (rust): exit 0
  - Tests passed: 3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh cargo test --locked -p rtdb-trie --features= metadata` (rust): exit 0
  - Tests passed: 8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w5-merge-stream.8wNMiD/verification/rtdb/run_area.py compaction_step` (.): exit 0

Result: PASS
