# W3 classic-deletion-retirement-landed

- SHA: `8dc59d71817fd6836154a50025bf4fee6a43512d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import subprocess; assert not Path("rust/crates/storage/src/classic_retirement.rs").exists(); assert subprocess.run(["git", "grep", "-q", "close_classic_trie_admission", "--", "rust"]).returncode == 1'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-storage-cutover-review.qH5U7f/compare-current-gc-allium.py /tmp/r-w2-allium-skills.KwYDwn/allium 'HEAD^'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --test local_catalog reading_a_catalog_registers_nothing_and_never_blocks_the_floor` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-s3 --features=versioning --lib classic_literal_s3_keeps_exact_keys_in_reads_listings_and_version_inventory` (rust): exit 0
  - Tests passed: 1

Result: PASS
