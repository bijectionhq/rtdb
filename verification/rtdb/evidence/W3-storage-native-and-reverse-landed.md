# W3 storage-native-and-reverse-landed

- SHA: `4b71e4f75e59f7990657e53e3ce6cc3234dc8f92`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f rust/crates/format/proto/xtdb/database/proto/db.proto` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 075971790ff15d53d1556f97fa94a288507a6e15..HEAD -- rust/crates/storage/tests/reclamation_trace.py verification/rtdb/RTDB/Reclaim/Native.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 rust/crates/storage/tests/reclamation_trace.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo check --locked -p rtdb-adapter -p rtdb-auth -p rtdb-azure -p rtdb-config -p rtdb-conformance -p rtdb-db -p rtdb-expr -p rtdb-ffi -p rtdb-filesystem-observer -p rtdb-flight-sql -p rtdb-gcs -p rtdb-java-date -p rtdb-kafka -p rtdb-maintenance -p rtdb-metrics -p rtdb-multi -p rtdb-node -p rtdb-pg-codec -p rtdb-pg-source -p rtdb-pgwire -p rtdb-query -p rtdb-replication -p rtdb-s3 -p rtdb-search -p rtdb-server -p rtdb-simulation -p rtdb-spatial -p rtdb-sql -p rtdb-storage -p rtdb-store -p rtdb-tx -p rtdb-vector -p rtdb-xtql --features=rtdb-db/dst,rtdb-node/multi,rtdb-server/multi,rtdb-s3/versioning,rtdb-storage/remote` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py --affected 5a04e1c98b444d5f16ab1b08820c18c9b886adeb..0a52155be1791842f4170f60fd03fc9acbb83e92` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py collector` (.): exit 0

Result: PASS
