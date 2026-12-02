# W3 uncovered-interval-reverse

- SHA: `f567af639473a13f3c51c3dd585792cee063355c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-adapter -p rtdb-auth -p rtdb-azure -p rtdb-config -p rtdb-conformance -p rtdb-crypt -p rtdb-expr -p rtdb-ffi -p rtdb-filesystem-observer -p rtdb-flight-sql -p rtdb-fold -p rtdb-gcs -p rtdb-java-date -p rtdb-kafka -p rtdb-keystore-file -p rtdb-maintenance -p rtdb-metrics -p rtdb-multi -p rtdb-pg-codec -p rtdb-pg-source -p rtdb-pgwire -p rtdb-query -p rtdb-replication -p rtdb-s3 -p rtdb-search -p rtdb-simulation -p rtdb-spatial -p rtdb-sql -p rtdb-storage -p rtdb-store -p rtdb-tenure -p rtdb-tx -p rtdb-vector -p rtdb-xtql --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-db --features=dst` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-node --features=multi` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-server --features=multi` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo clippy --no-deps --locked -p rtdb-reclaim --features= -- -D clippy::disallowed_methods` (rust): exit 0

Result: PASS

The grouped check covers 34 default-feature reverse dependencies and the DB, Node and Server feature configurations.
Vendored librdkafka used the installed CMake 3.31.12 executable.
The interval production sources, test and proof mapping remained byte-identical after rebasing.
