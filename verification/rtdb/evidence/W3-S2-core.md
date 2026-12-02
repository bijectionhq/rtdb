# W3 S2-core

- SHA: `efce25d236dbd8fc71a3bdb72835225ad50424f5`
- Host: `sachas-mini.home`
- Range: `9c4f96cb927b8b6e0637178988100a2ff54c8cb1...3e6a38742f2e731ea7466cfa78056b1b6886851c`
- Worktree changes: present
- free_disk_gib: 108.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-reclaim --features=` (rust): exit 0
  - Tests passed: 11
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-fold --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-tenure --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo clippy --no-deps --locked -p rtdb-reclaim --features= -- -D clippy::disallowed_methods` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w3-reclaim/verification/rtdb/run_area.py --affected 9c4f96cb927b8b6e0637178988100a2ff54c8cb1...3e6a38742f2e731ea7466cfa78056b1b6886851c` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w3-reclaim/verification/rtdb/shell_gate.py` (.): exit 0

- Crate tree: `c1fff1f507a3db3921a4a15484daff93ff6eca4f`
- Verus tree: `46fba7c867375aea108dbdd82b7b51cecddd677e`
- The gate held one machine semaphore slot for all commands.
- The Verus baseline verified 14 functions and each of the four controls failed at its specified postcondition.

Result: PASS
