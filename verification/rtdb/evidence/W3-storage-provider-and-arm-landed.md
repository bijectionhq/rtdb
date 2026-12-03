# W3 storage-provider-and-arm-landed

- SHA: `816752d839cdd13542870a63c7f433b7e3aa8352`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 75.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --lib -- --exact reclaim::ledger::authenticated::tests::ledger_key_destructor_requires_a_committed_grant_and_exact_provider_confirmation reclaim::ledger::authenticated::tests::ledger_terminal_arm_emits_only_the_prepared_ledger_record reclaim::trace::tests::ledger_trace_terminal_arm_records_the_exact_replacement_and_acknowledgement` (rust): exit 0
  - Tests passed: 3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py --affected '6323a97f89f7abc851a43850f4be2728edd089cd^..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py collector` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/cmake/3.31.12/cmake-3.31.12-macos-universal/CMake.app/Contents/bin/cmake --version` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo check --locked -p rtdb-adapter -p rtdb-auth -p rtdb-azure -p rtdb-config -p rtdb-conformance -p rtdb-db -p rtdb-expr -p rtdb-ffi -p rtdb-filesystem-observer -p rtdb-flight-sql -p rtdb-gcs -p rtdb-java-date -p rtdb-kafka -p rtdb-maintenance -p rtdb-metrics -p rtdb-multi -p rtdb-node -p rtdb-pg-codec -p rtdb-pg-source -p rtdb-pgwire -p rtdb-query -p rtdb-replication -p rtdb-s3 -p rtdb-search -p rtdb-server -p rtdb-simulation -p rtdb-spatial -p rtdb-sql -p rtdb-storage -p rtdb-store -p rtdb-tx -p rtdb-vector -p rtdb-xtql --features=rtdb-db/dst,rtdb-node/multi,rtdb-server/multi,rtdb-s3/versioning,rtdb-storage/remote` (rust): exit 0

The Cargo process inherited `CMAKE` set to the absolute binary shown above, with that binary’s directory first on `PATH`.
The reverse command completed `cargo check` for 33 packages, including Storage.

Result: PASS
