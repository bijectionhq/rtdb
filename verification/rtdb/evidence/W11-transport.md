# W11 transport

- SHA: `9f37e0b7242f911c24238cf05fe5dfe218365fe8`
- Host: `sachas-mini.home`
- Range: `b0ef4d9b52..9f37e0b724`
- Worktree changes: none
- free_disk_gib: 31.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py rust/crates/adapter/src/lib.rs rust/proto/rtdb.adapter.v1.proto verification/rtdb/evidence/W11-transport.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-adapter --features= adapter_` (rust): exit 0
  - Tests passed: 24
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/run_area.py --affected b0ef4d9b52..9f37e0b724` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS
