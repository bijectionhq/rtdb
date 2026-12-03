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

## Historical Rust contract replay

The archived 500 seeds come from the clean RTDB producer SHA above, which remains an ancestor of RTDB `origin/main`.
The Rust replay executable ran at clean Logkeeper `978bc8c8eb8398e5ee8724abc07050c3ada99f19`, an ancestor of Logkeeper `origin/main`.

Worktree changes: none

The projection verified the producer manifest and every trace hash, grouped calls by their declared stream, and joined each reply to its invocation.
It preserved the stream's exact integer id, limits, typed caller, invocation and response sequence, operation and result.
It emitted the historical contract envelopes with wire version `4` and sorted calls by unknown status, response and invocation as the pinned exporter does.
The checker ran with `cargo +1.94.1 run --locked --profile w9-native -p contract-check` through the machine semaphore in the pinned `contract/replay` crate.
The standalone checker used `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
The checker accepted all 1,500 keeper histories with 10,001 calls.
It rejected two seed 0 controls: the first byte in the root page at reply 11 changed from `0` to `1`, and the first byte in the application page at reply 41 changed from `111` to `110`.
Each control flips the low bit of one returned byte while preserving all other call evidence.

- SHA-256 of projected baseline histories: `00f0a5a79f0dd1db8544e5e4b71e7eeacc35dc20cb171becaacac2b815d145f7`
- SHA-256 of the baseline verdicts followed by the auxiliary root page control verdict: `93a0124726af174dc415e458163956dd7ecc7d0de9da288ee64bd11bbcffd43b`
- SHA-256 of the changed application history: `93538783db5e0c6ee2f3de85a376794380934ba038f51c8d4e8010e50f596927`
- SHA-256 of the application control verdict: `80bab7ae95d7136ecd60acfaf84eece6a81cf6563816fc6282fa1ca25ae1b54e`

The composed Lean replay and shared final pin remain pending.
