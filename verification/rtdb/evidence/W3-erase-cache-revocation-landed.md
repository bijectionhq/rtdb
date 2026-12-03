# W3 erase-cache-revocation-landed

- SHA: `7dcf96f929a30ad7945c3f0264f4f0745f330ce6`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 79.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-storage-cutover-review.qH5U7f/compare-current-gc-allium.py /tmp/r-w2-allium-skills.KwYDwn/allium 'HEAD^'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --lib -- plaintext_cache sealing::unit_keys sealing::unit_store` (rust): exit 0
  - Tests passed: 13

Result: PASS
