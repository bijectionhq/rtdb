# W3 ranked-and-terminal-after-format-floor-landed

- SHA: `c1840e4ca06510183cb999903d04f245fa6fd205`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 27.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 75514413df..HEAD -- rust/crates/s3/src/lib.rs rust/crates/s3/tests/ranked_admission.rs rust/crates/storage/src/lib.rs rust/crates/storage/src/remote.rs rust/crates/storage/src/reclaim/image.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --lib ledger_terminal_codec_preserves_the_exact_authenticated_pair` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-s3 --features=versioning --lib reclamation_removes_only_the_explicit_data_versions_of_the_granted_path` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py collector` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo check --locked -p rtdb-adapter -p rtdb-auth -p rtdb-azure -p rtdb-config -p rtdb-conformance -p rtdb-db -p rtdb-expr -p rtdb-ffi -p rtdb-filesystem-observer -p rtdb-flight-sql -p rtdb-gcs -p rtdb-index -p rtdb-java-date -p rtdb-kafka -p rtdb-maintenance -p rtdb-metrics -p rtdb-multi -p rtdb-node -p rtdb-pg-codec -p rtdb-pg-source -p rtdb-pgwire -p rtdb-query -p rtdb-replication -p rtdb-s3 -p rtdb-search -p rtdb-server -p rtdb-simulation -p rtdb-spatial -p rtdb-sql -p rtdb-storage -p rtdb-store -p rtdb-tx -p rtdb-vector -p rtdb-xtql --features=rtdb-db/dst,rtdb-node/multi,rtdb-server/multi,rtdb-storage/remote,rtdb-s3/versioning` (rust): exit 101

Result: FAIL — command exited 101
