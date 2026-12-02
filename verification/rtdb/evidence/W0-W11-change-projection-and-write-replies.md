# W0 W11-change-projection-and-write-replies

- SHA: `1f0f145c82e3ca43b48cbab8f6cfadacf83964c7`
- Host: `sachas-mini.home`
- Range: `HEAD~2..HEAD`
- Worktree changes: none
- free_disk_gib: 55.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-adapter --features= adapter_session_loss` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-adapter --features= adapter_control_replies` (rust): exit 0
  - Tests passed: 2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-adapter --features= adapter_feed_single_request` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-adapter --features= adapter_change_projection` (rust): exit 0
  - Tests passed: 2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/run_area.py --affected 'HEAD~2..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS
