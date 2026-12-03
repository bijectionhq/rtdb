# W11 held-evidence

- SHA: `f994be009780d0031d53ec5b86e85c06f07c7f79`
- Host: `sachas-mini-2.home`
- Range: `8e0c960ce1..f994be0097`
- Worktree changes: none
- free_disk_gib: 33.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py rust/crates/adapter/src/held.rs verification/rtdb/evidence/W11-held-evidence.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo test --locked -p rtdb-adapter --features= --lib adapter_held_read` (rust): exit 0
  - Tests passed: 7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/run_area.py --affected 8e0c960ce1..f994be0097` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS
