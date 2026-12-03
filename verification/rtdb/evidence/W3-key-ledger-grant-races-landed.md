# W3 key-ledger-grant-races-landed

- SHA: `747d8aa378dc1c8289b37fa6973e6fef340b4720`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-storage-cutover-review.qH5U7f/compare-current-gc-allium.py /tmp/r-w2-allium-skills.KwYDwn/allium HEAD` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --lib -- ledger io_region sealing::unit` (rust): exit 0
  - Tests passed: 71
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-s3 --features=versioning --lib reclamation_removes_only_the_explicit_data_versions_of_the_granted_path` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-store --features= --lib gc` (rust): exit 0
  - Tests passed: 6

Result: PASS
