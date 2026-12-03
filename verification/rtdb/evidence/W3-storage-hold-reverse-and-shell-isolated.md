# W3 storage-hold-reverse-and-shell-isolated

- SHA: `a23aeb0a153efbee03ea3bf39350102acd9555cf`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py --affected 'a23aeb0a153efbee03ea3bf39350102acd9555cf^^..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py collector` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo check --locked -p rtdb-adapter -p rtdb-auth -p rtdb-azure -p rtdb-config -p rtdb-conformance -p rtdb-db -p rtdb-expr -p rtdb-ffi -p rtdb-filesystem-observer -p rtdb-flight-sql -p rtdb-gcs -p rtdb-java-date -p rtdb-kafka -p rtdb-maintenance -p rtdb-metrics -p rtdb-multi -p rtdb-node -p rtdb-pg-codec -p rtdb-pg-source -p rtdb-pgwire -p rtdb-query -p rtdb-replication -p rtdb-s3 -p rtdb-search -p rtdb-server -p rtdb-simulation -p rtdb-spatial -p rtdb-sql -p rtdb-storage -p rtdb-store -p rtdb-tx -p rtdb-vector -p rtdb-xtql --features=rtdb-db/dst,rtdb-node/multi,rtdb-server/multi,rtdb-s3/versioning,rtdb-storage/remote` (rust): exit -15

Result: FAIL — command exited -15

The collector shell passed. The pending reverse check was stopped before Cargo started and is part of the grouped Storage reverse check on `3d5c68b1f9`.
