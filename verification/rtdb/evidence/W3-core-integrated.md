# W3 core-integrated

- SHA: `186f6372503bf6ec7402a6aa8c34d28c207549c9`
- Host: `sachas-mini.home`
- Range: `62b2fd6efaf65b3cc0a062a7d85e11063c0c5883..186f6372503bf6ec7402a6aa8c34d28c207549c9`
- Worktree changes: none
- free_disk_gib: 84.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-reclaim --features=` (rust): exit 0
  - Tests passed: 29
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-fold --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-tenure --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo clippy --no-deps --locked -p rtdb-reclaim --features= -- -D clippy::disallowed_methods` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w3-reclaim/verification/rtdb/run_area.py --affected 62b2fd6efaf65b3cc0a062a7d85e11063c0c5883..186f6372503bf6ec7402a6aa8c34d28c207549c9` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w3-reclaim/verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS

The full crate run at `186f637250` passed fourteen erasure tests, one dependency test and fourteen reclamation integration tests.
The later policy and recovery supplement has its own focused Rust, Verus and Lean gate in `W3-policy-trace-and-bounds.md`.
The full run included both differential tests and the final-position recovery admission and restore regression.
The paired Lean fixture regeneration is in `W3-oracle-fixture.md`.
The reverse checks covered `rtdb-fold` and `rtdb-tenure`.
The area runner selected no affected Verus areas and the shell runner selected no thin shells.
The existing `cfg(kani)`, Clippy method resolution and erasure lint warnings appeared.

- `rust/Cargo.lock` `08e85fbb3e30e8de56dcd1ed2fac492ff09a4aeb`
- `rust/crates/reclaim` `94fbbcd356a77d94bf190e714e26c159c49024b4`
- `rust/crates/fold` `38df0895bdc140a2c0dc154ed982c6b7b895a40b`
- `rust/crates/tenure` `78d666bb32bcf5afe934dacb7b6a30de7fb2ecb9`
- `rust/crates/types` `f8782eeee7fd01b854000f5954c2f2788f97cc44`
