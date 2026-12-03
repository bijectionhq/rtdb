# W9 masking-inclusion

- SHA: `f0dec68f4b6a17af27abc8fc018a93588ac3d400`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 78.7
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= --lib proof::tests:: -- --test-threads=1` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace,dst --lib -- scheduled_ masking_bits_and_the_observed_watermark_are_preserved --test-threads=1` (rust): exit 0
  - Tests passed: 4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 rust/crates/journal-logkeeper/evidence/check-fmt-v3.py` (.): exit 0

Result: PASS

The Rust runtime resolved Logkeeper `e229b33bc7748ef8cebe9a76dcccde0c61ee2e26`.
The run set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
D-NOFX used `W9_LOGKEEPER_PIN=e229b33bc7748ef8cebe9a76dcccde0c61ee2e26`.
The signed inclusion accepted the original masked payload and rejected both changed bytes and a flipped masking bit.
The scheduled cases covered custody after a lost acknowledgement, recorded terminal-handoff replay and the masking watermark below the head.
