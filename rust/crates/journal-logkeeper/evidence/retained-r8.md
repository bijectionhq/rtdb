# W9 retained-r8

- SHA: `53f56845682635066e6cbb078ca362e6aec40d5c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 48.1
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= --lib only_a_live_attributed_writer_view_can_confirm_serving -- --test-threads=1` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace --lib -- system_trace_seeded scheduled_keeper_handoff_replays_a_lost_reply_and_terminal_head only_a_live_attributed_writer_view_can_confirm_serving --test-threads=1` (rust): exit 0
  - Tests passed: 3

Result: PASS

The Rust runtime resolved Logkeeper `eb4f9aa211eb263546fcef9a8c6325ffdefb903d`.
The run set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
The feature-enabled run set `RTDB_SYSTEM_TRACE_SEEDS=9` and an initially empty `RTDB_SYSTEM_TRACE_DIR`.
It produced nine complete scoped v3 Rust traces, with 27 keeper histories, 180 keeper calls and 90 RTDB transitions.
The scheduled handoff replayed its recorded keeper schedule.
