# W3 key-ledger-independent-reverse-landed

- SHA: `747d8aa378dc1c8289b37fa6973e6fef340b4720`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 50.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py collector` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo check --locked -p rtdb-azure -p rtdb-expr -p rtdb-gcs -p rtdb-java-date -p rtdb-pg-codec -p rtdb-s3 -p rtdb-storage -p rtdb-store -p rtdb-xtql --features=rtdb-s3/versioning,rtdb-storage/remote` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo check --locked -p rtdb-index --features=` (rust): exit 0

Result: PASS
