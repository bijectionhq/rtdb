# W3 storage-native-session-landed

- SHA: `075971790ff15d53d1556f97fa94a288507a6e15`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized touch rust/crates/format/build.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/wait-disk-in-held-slot.sh cargo test --locked -p rtdb-storage --features=remote --lib ledger_trace` (rust): exit 0
  - Tests passed: 4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/wait-disk-in-held-slot.sh cargo test --locked -p rtdb-storage --features=remote --lib io_region_classifies_a_missing_object_using_the_current_session_coverage` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/wait-disk-in-held-slot.sh cargo test --locked -p rtdb-maintenance --features= --lib gc` (rust): exit 0
  - Tests passed: 2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 rust/crates/storage/tests/reclamation_trace.py` (.): exit 1

Result: FAIL — command exited 1

## Format build diagnostic

The native capture stopped before its Rust test and Lean replay.
The cached Format build script in the shared Cargo target invoked `protoc` with `rust/crates/format/proto/xtdb/database/proto/db.proto`.
`protoc` reported `Could not make proto path relative` and `No such file or directory`.
The checkout's tracked build script resolves that schema under `core/src`.
