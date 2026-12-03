# W3 storage-follow-up-landed

- SHA: `0a52155be1791842f4170f60fd03fc9acbb83e92`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/wait-disk-in-held-slot.sh cargo test --locked -p rtdb-storage --features=remote --lib ledger` (rust): exit 0
  - Tests passed: 29
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/wait-disk-in-held-slot.sh cargo test --locked -p rtdb-storage --features=remote --lib io_region` (rust): exit 0
  - Tests passed: 17
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/wait-disk-in-held-slot.sh cargo test --locked -p rtdb-maintenance --features= --lib gc` (rust): exit 0
  - Tests passed: 2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/wait-disk-in-held-slot.sh cargo test --locked -p rtdb-maintenance --features= --lib edges` (rust): exit 0
  - Tests passed: 5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/wait-disk-in-held-slot.sh cargo test --locked -p rtdb-maintenance --features= --lib allocated_trie_metadata_holds_the_exact_data_allocation` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/wait-disk-in-held-slot.sh cargo test --locked -p rtdb-store --features= --lib gc` (rust): exit 0
  - Tests passed: 11
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/wait-disk-in-held-slot.sh cargo test --locked -p rtdb-s3 --features=versioning --lib reclamation_removes_only_the_explicit_data_versions_of_the_granted_path` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 rust/crates/storage/tests/reclamation_trace.py` (.): exit 1

Result: FAIL — command exited 1

## Format build diagnostic

The native capture stopped before its Rust test and Lean replay.
The cached Format build script in the shared Cargo target invoked `protoc` with `rust/crates/format/proto/xtdb/database/proto/db.proto`.
`protoc` reported `Could not make proto path relative` and `No such file or directory`.
The checkout's tracked build script resolves that schema under `core/src`.
