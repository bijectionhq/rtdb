# W3 canonical-abi-tokio

- SHA: `34cd7b76724c4555685d1ba366bd6838650bd24c`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 54.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-adapter -p rtdb-db -p rtdb-flight-sql -p rtdb-fold -p rtdb-format -p rtdb-keystore-file -p rtdb-maintenance -p rtdb-node -p rtdb-reclaim -p rtdb-server -p rtdb-storage -p rtdb-store -p rtdb-tx --features=rtdb-db/dst,rtdb-node/multi,rtdb-server/multi,rtdb-storage/remote` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo clippy --no-deps --locked -p rtdb-reclaim --features= -- -D clippy::disallowed_methods` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS

The thirteen-package check, reclaim Clippy fence and thin-shell check passed with the seeded Tokio flags from `63e0ef437a`.
The next current candidate, `0d3b6e5651`, has byte-identical reclaim, types and Cargo configuration inputs.
The only changed Cargo.lock package between these candidates is rtdb-adapter.
The dependency refresh covers that adapter change and the later Node and Server custody edits.
