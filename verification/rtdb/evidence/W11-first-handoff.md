# W11 first-handoff

- SHA: `5eac8033ad8844af5e483377fd1f4c53be7754f3`
- Host: `sachas-mini-2.home`
- Range: `f31c593176..5eac8033ad`
- Worktree changes: none
- free_disk_gib: 31.4
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/protoc-bin-vendored-macos-aarch_64-3.3.0/bin/protoc --descriptor_set_out=/tmp/rtdb-w11-landed-first-handoff.pb --proto_path=rust/proto rust/proto/rtdb.adapter.v1.proto` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py rust/crates/adapter/src/flight.rs rust/proto/rtdb.adapter.v1.proto verification/rtdb/evidence/W11-first-handoff.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo test --locked -p rtdb-adapter --features= --lib -- adapter_handoff adapter_control_replies_reject_handoffs adapter_writer_binding_does_not_follow_a_handoff adapter_feed_single_request_verbs_return_typed_replies adapter_native_submit` (rust): exit 0
  - Tests passed: 14
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo check --locked -p rtdb-config --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo check --locked -p rtdb-conformance --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo check --locked -p rtdb-ffi --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo check --locked -p rtdb-filesystem-observer --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo check --locked -p rtdb-flight-sql --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo check --locked -p rtdb-multi --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo check --locked -p rtdb-server --features=multi` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo check --locked -p rtdb-simulation --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w11-submit-handoff-preview.HxE0yV/verification/rtdb/run_area.py --affected f31c593176..5eac8033ad` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w11-submit-handoff-preview.HxE0yV/verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS
