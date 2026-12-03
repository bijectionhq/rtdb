# W3 plaintext-cache-spill-and-terminal-trace-landed

- SHA: `2d23f0ebf02827d556563897f71856d822153c89`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 75.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 6d4ff611a5 HEAD -- rust/crates/storage/src/reclaim/trace.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-storage-cutover-review.qH5U7f/compare-current-gc-allium.py /tmp/r-w2-allium-skills.KwYDwn/allium 'HEAD^'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --lib -- plaintext_cache ledger_trace` (rust): exit 0
  - Tests passed: 11

Result: PASS
