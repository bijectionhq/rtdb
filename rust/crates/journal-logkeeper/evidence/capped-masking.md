# W9 capped-masking

- SHA: `8d16c7cdcb0e61203e8f67caa41c51e2bad6e6d5`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 77.3
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace,dst --lib scheduled_ -- --test-threads=1` (rust): exit 0
  - Tests passed: 3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace -- --test-threads=1` (rust): exit 0
  - Tests passed: 19
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 rust/crates/journal-logkeeper/evidence/check-fmt-v3.py` (.): exit 0

Result: PASS

The Rust runtime resolved Logkeeper `e685143afad3b9a589731ca1e8f5a3e15a67f618`.
The run set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
The feature-enabled run set `RTDB_SYSTEM_TRACE_SEEDS=9` and an initially empty `RTDB_SYSTEM_TRACE_DIR`.
D-NOFX used `W9_LOGKEEPER_PIN=e685143afad3b9a589731ca1e8f5a3e15a67f618`.
The signed proof recovered the original negative fork cap across Extend.
The scheduled keeper check observed head 3 and last masking position 2 in both head modes.
The recorder produced nine complete scoped v3 Rust traces, with 27 histories, 180 keeper calls and 90 RTDB transitions.
