# W3 canonical-abi-reverse

- SHA: `d6815a71a77a124ffc7f678e059d687d91725a07`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 35.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-adapter -p rtdb-auth -p rtdb-azure -p rtdb-config -p rtdb-conformance -p rtdb-crypt -p rtdb-expr -p rtdb-ffi -p rtdb-filesystem-observer -p rtdb-flight-sql -p rtdb-fold -p rtdb-gcs -p rtdb-java-date -p rtdb-kafka -p rtdb-keystore-file -p rtdb-maintenance -p rtdb-metrics -p rtdb-multi -p rtdb-pg-codec -p rtdb-pg-source -p rtdb-pgwire -p rtdb-query -p rtdb-reclaim -p rtdb-replication -p rtdb-s3 -p rtdb-search -p rtdb-simulation -p rtdb-spatial -p rtdb-sql -p rtdb-storage -p rtdb-store -p rtdb-tenure -p rtdb-tx -p rtdb-vector -p rtdb-xtql --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-db --features=dst` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-node --features=multi` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-server --features=multi` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo clippy --no-deps --locked -p rtdb-reclaim --features= -- -D clippy::disallowed_methods` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS

The checked staged owner sources form tree `92ef2a8c1f59944a2eb639b69ce638778c4575df` on `d6815a71a7`.
The gate compiled 35 packages in the default-feature group and the separate DB, Node and Server feature configurations.
The reclaim Clippy fence and the registered thin-shell rule passed.
The subsequent focused refresh covers the dependency changes that landed after this base.
