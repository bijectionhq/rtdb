# W9 scheduled-network

- SHA: `100bbae2b7b8e6a5d4ef91231bdfbf620a885c17`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 70.6
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked --profile w9-native -p rtdb-journal-logkeeper --features=dst --lib` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= --lib proof::tests:: -- --test-threads=1` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace --lib system_trace::scenario -- --test-threads=1` (rust): exit 0
  - Tests passed: 5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 rust/crates/journal-logkeeper/evidence/check-fmt-v3.py` (.): exit 0

Result: PASS

The Rust runtime resolved Logkeeper `eb4f9aa211eb263546fcef9a8c6325ffdefb903d`.
The run set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
D-NOFX used `W9_LOGKEEPER_PIN=eb4f9aa211eb263546fcef9a8c6325ffdefb903d`.
The public `dst` feature library exposes the fixture constructor without a crate unit-test build.
The R8 fixture used that constructor over real scheduled keeper engines and verified the signed challenge and distinct member shares.
