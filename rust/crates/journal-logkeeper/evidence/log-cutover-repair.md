# W9 log-cutover-repair

- SHA: `6539734ac470abe1a9486ab096565c4fb7fb2b02`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.7
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 rust/crates/journal-logkeeper/evidence/check-fmt-v3.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 42
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace -- --test-threads=1` (rust): exit 0
  - Tests passed: 54

Result: PASS

The gate set `W9_LOGKEEPER_PIN=37d6fa6c95072493faeae43c4f4368905754e05f` and checked that every direct Logkeeper dependency in the normal feature-off graph resolved that revision.
The guard at `/tmp/w9-heavy-guard.3kTULK` took the machine semaphore through `~/code/lk-kernel-wave/heavy.sh` and checked free disk inside the slot before running Cargo.
The gate set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
The feature-enabled run set `RTDB_SYSTEM_TRACE_SEEDS=3` and an initially empty `RTDB_SYSTEM_TRACE_DIR`.
The resulting scoped revision 3 traces contained nine keeper histories, 60 keeper calls and 30 RTDB transitions.
All three trace files matched the focused preflight byte for byte.
The revision 4 adapter and the memory implementation both returned the current head and CAS version on a stale seal.
The retained scheduled revision 3 handoff replayed its recorded schedule and refused serving at the terminal head.
The direct normal feature-off dependencies and recorder sources passed D-NOFX.
The shared final pin and composed Lean replay remain pending.
