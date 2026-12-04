# W9 parent-root-fetch

- SHA: `cc3ca8599146d0966105cec980dfc6a416181c6d`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 37.3
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 54
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-logkeeper --features=dst -- --test-threads=1` (rust): exit 0
  - Tests passed: 54

Result: PASS

The runtime, `journal-contract` and `journal-history` resolved Logkeeper `5645e66cc1181f735c4dd5a41b9376409ceb66b0`.
The gate set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
The disk guard acquired the machine semaphore through `~/code/lk-kernel-wave/heavy.sh` and checked available space inside the slot before Cargo ran.
The gate set `TMPDIR` to an isolated directory for the exported histories. The final recorder exports contain 22 wire-version-13 JSONL files and 144 calls.
Both configurations passed the keeper-backed parent-root fetch regression.
The parent parks through position 2 and the child adopts through cap 1.
A missing or substituted parent root leaves the child absent after a refused adopt, and an unavailable root leaves its cold head as it was after a refused wake.
The exact root lets the child wake at base 2.
Production parent-root wiring, the shared Lean pin and the composed replay remain pending.

## Renamed package smoke

- SHA: `7ecf4f10c2428284beef9a41c9cafb77dd334e89`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.4
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-logkeeper --features=dst --lib a_fork_requires_its_exact_parent_root_on_adopt_and_first_wake -- --test-threads=1` (rust): exit 0
  - Tests passed: 1

Result: PASS

RTDB `3a81593809` renamed the package to `rtdb-logkeeper` and moved its source and evidence into the former Logkeeper crate.
The focused gate exercised the same keeper-backed parent-root regression under the renamed package at the `5645e66c` pin.
