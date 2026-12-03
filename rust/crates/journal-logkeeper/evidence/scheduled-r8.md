# W9 scheduled-r8

- SHA: `e2b37126597e3bf42370dec63b991e8caee4a924`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 73.9
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace,dst --lib scheduled_ -- --test-threads=1` (rust): exit 0
  - Tests passed: 2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace -- --test-threads=1` (rust): exit 0
  - Tests passed: 17

Result: PASS

The Rust runtime resolved Logkeeper `978bc8c8eb8398e5ee8724abc07050c3ada99f19`.
The run set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
The feature-enabled run set `RTDB_SYSTEM_TRACE_SEEDS=500` and an initially empty `RTDB_SYSTEM_TRACE_DIR`.
The producer wrote 500 complete traces with 1,500 histories, 10,001 journal calls and 5,001 RTDB transitions.
The output contains 334 ambiguous append replies, 167 exact resends and 500 terminal callbacks.
The seed-ordered SHA-256 manifest has digest `c5d995c33b68b2b2fbe4458af6e659f334c181796f5067fcf9ebdb52466bea8a`.
The composed Lean replay and shared post-cutover pin remain pending.
