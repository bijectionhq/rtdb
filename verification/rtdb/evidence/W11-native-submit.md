# W11 native-submit

- SHA: `658bbd7d0137c14666be4b783ce7d60b5552c4ce`
- Host: `sachas-mini-2.home`
- Range: `04e478135e..658bbd7d01`
- Worktree changes: none
- free_disk_gib: 28.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/protoc-bin-vendored-macos-aarch_64-3.3.0/bin/protoc --descriptor_set_out=/tmp/rtdb-w11-native-landed-schema.pb --proto_path=rust/proto rust/proto/rtdb.adapter.v1.proto` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py rust/crates/adapter/src/native.rs rust/proto/rtdb.adapter.v1.proto verification/rtdb/evidence/W11-native-submit.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo test --locked -p rtdb-adapter --features= adapter_native_submit` (rust): exit 0
  - Tests passed: 7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/run_area.py --affected 04e478135e..658bbd7d01` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS
