# W5 trie-metadata-and-index-partition-landed

- SHA: `f8ec64c5958b185f1cbb9570ebe4714b6bc34a1d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 48.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-trie --features= metadata` (rust): exit 0
  - Tests passed: 8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-index --features= partition` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101

All eight Trie metadata tests passed.
The following Index command failed before running tests because `OrdMap` has no `values_mut` iterator.
Commit `cc1bb34323` fixed that compilation error, and the nine partition tests passed in `W5-ordered-catalog-read-floor-taint-landed.md` on clean `6b82b07950`.
