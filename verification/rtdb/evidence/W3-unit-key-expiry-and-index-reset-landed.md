# W3 unit-key-expiry-and-index-reset-landed

- SHA: `8d9c02b78a46903341f626bd8c5a4cb0518cd30e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 64.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 6a2e8e79eb HEAD -- rust/crates/storage/src/sealing/unit_keys.rs rust/crates/storage/src/sealing/unit_store.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-storage-cutover-review.qH5U7f/compare-current-gc-allium.py /tmp/r-w2-allium-skills.KwYDwn/allium 'cdcacd46ef^'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --lib -- unit_keys unit_store plaintext_cache` (rust): exit 0
  - Tests passed: 21
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-index --features= --test catalogs reset_relocates_the_compacted_primary_from_a_checkpoint` (rust): exit 0
  - Tests passed: 1

Result: PASS
