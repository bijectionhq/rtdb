# W11 restore-reply

- SHA: `6ff20dae6c55dcfbdcba29f086513cc91fdc8151`
- Host: `sachas-mini.home`
- Range: `6ff20dae6c^..6ff20dae6c`
- Worktree changes: none
- free_disk_gib: 46.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py rust/proto/rtdb.adapter.v1.proto rust/crates/adapter/src/flight.rs verification/rtdb/evidence/W11-restore-reply.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/protoc-bin-vendored-macos-aarch_64-3.3.0/bin/protoc --descriptor_set_out=/tmp/rtdb-w11-restore-reply-landed.pb --proto_path=rust/proto rust/proto/rtdb.adapter.v1.proto` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo test --locked -p rtdb-adapter --features= --lib adapter_restore_reply` (rust): exit 101
  - Tests passed: 0

- Cargo refused the locked dependency graph before compiling any crate. The workspace lockfile repair landed at `f7622321a7`.
- The focused preview at `34715bf175` passed the zero-row restore reply and exposed an incorrect schema expectation in the negative test. Clean `10a30fec20` corrected the assertion and passed the negative restore test and both existing Changes coverage cases. The source change compared equal to `6ff20dae6c` apart from the older import context.
- Neither landed native test ran at `6ff20dae6c`.

Result: FAIL — locked workspace resolution stopped Cargo before the adapter tests.
