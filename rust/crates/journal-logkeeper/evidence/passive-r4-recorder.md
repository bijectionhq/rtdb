# W9 passive-r4-recorder

- SHA: `e48ba89326fc64777dfe77c360e368e64b05df57`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 51.1
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 47
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=dst -- --test-threads=1` (rust): exit 0
  - Tests passed: 47

Result: PASS

The runtime, `journal-contract` and `journal-history` resolved Logkeeper `fd41679986c23235163ea06b68c04c3dc760c28d`.
The gate set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
The disk guard acquired the machine semaphore through `~/code/lk-kernel-wave/heavy.sh` and checked available space inside the slot before Cargo ran.
The recorder derives the replaced CAS version from the successful reseal reply.
An injected head failure reaches the next explicit head read.
Both feed scenarios passed with delegation to the wrapped RTDB log.
The gate set `TMPDIR` to an isolated directory for the exported histories.
Each configuration checked the revision 4 contract in process and wrote 20 JSONL files with wire version `5` across its memory and keeper-backed conformance scenarios.
The standalone checker at the same Logkeeper pin has an outdated replay lock and its locked build exits 101 before compilation.
The composed Lean replay and shared final pin remain pending.
