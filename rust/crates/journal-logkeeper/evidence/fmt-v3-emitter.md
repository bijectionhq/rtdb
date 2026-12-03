# W9 fmt-v3-emitter

- SHA: `a4870ba1fdc2e791b825824ea2f926a1f110c9d5`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 74.5
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --lib --features=system-trace -- --test-threads=1` (rust): exit 0
  - Tests passed: 12
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --lib --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/w9-endgame-transition.isbL9U/first-native-pass/no-fault-hooks.py` (.): exit 0

Result: PASS

The D-NOFX command used the original `check-fmt-v3.py` stored at RTDB `ef3b6e0480`.
Run it from the landed source checkout with `W9_LOGKEEPER_PIN=978bc8c8eb8398e5ee8724abc07050c3ada99f19`.
The focused feature-on cases include actual stream IDs above `u64::MAX` for legacy and scoped rows.
The run set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
