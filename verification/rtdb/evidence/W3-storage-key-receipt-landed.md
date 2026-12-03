# W3 storage-key-receipt-landed

- SHA: `3d5c68b1f9a8d9093a092d584b309209d5d03713`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --lib -- --exact reclaim::ledger::authenticated::tests::ledger_key_settlement_retains_its_first_confirmed_revision reclaim::ledger::authenticated::tests::ledger_reopens_an_authenticated_revision_with_no_session_subrecord` (rust): exit 0
  - Tests passed: 2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py --affected '3d5c68b1f9a8d9093a092d584b309209d5d03713^..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py collector` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo check --locked -p rtdb-adapter -p rtdb-auth -p rtdb-azure -p rtdb-config -p rtdb-conformance -p rtdb-db -p rtdb-expr -p rtdb-ffi -p rtdb-filesystem-observer -p rtdb-flight-sql -p rtdb-gcs -p rtdb-java-date -p rtdb-kafka -p rtdb-maintenance -p rtdb-metrics -p rtdb-multi -p rtdb-node -p rtdb-pg-codec -p rtdb-pg-source -p rtdb-pgwire -p rtdb-query -p rtdb-replication -p rtdb-s3 -p rtdb-search -p rtdb-server -p rtdb-simulation -p rtdb-spatial -p rtdb-sql -p rtdb-storage -p rtdb-store -p rtdb-tx -p rtdb-vector -p rtdb-xtql --features=rtdb-db/dst,rtdb-node/multi,rtdb-server/multi,rtdb-s3/versioning,rtdb-storage/remote` (rust): exit 101

Result: FAIL — command exited 101

The scoped tests passed and the collector shell passed.
The reverse check stopped in the `rdkafka-sys` build script when the `cmake` shim reported that it had no configured toolchain version.
The continuation pins CMake 3.31.12 and runs only the reverse check at the same SHA.
