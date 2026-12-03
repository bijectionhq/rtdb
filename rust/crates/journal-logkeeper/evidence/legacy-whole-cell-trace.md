# W9 legacy-whole-cell-trace

- SHA: `fcedf6b3fa85d3885ab79c5396f2ddb3ad8148d2`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- RTDB origin/main: `fcedf6b3fa85d3885ab79c5396f2ddb3ad8148d2`
- free_disk_gib: 32.6
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked -p rtdb-journal-logkeeper --features=system-trace --lib whole_cell_legacy_ -- --test-threads=1` (rust): exit 0
  - Tests passed: 2

Result: PASS
