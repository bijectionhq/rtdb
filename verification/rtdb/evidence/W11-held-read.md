# W11 held-read

- SHA: `cbc976b7cf496698ac04dbb9141230d26cc65ea0`
- Host: `sachas-mini.home`
- Range: `0b1d1e1573..cbc976b7cf`
- Worktree changes: none
- free_disk_gib: 51.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-adapter --features= adapter_held_read` (rust): exit 0
  - Tests passed: 3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/run_area.py --affected 0b1d1e1573..cbc976b7cf` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS
