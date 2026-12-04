# W9 ideal-logkeeper

- SHA: `57f7cada0bd610c491ae23c7e0e1ada03bf127e2`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.7
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 15
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-logkeeper --features=dst -- --test-threads=1` (rust): exit 0
  - Tests passed: 15

Result: PASS

The runtime, `logkeeper-contract` and `logkeeper-history` resolved Logkeeper `06678a901957e2f762e3f56547fe21ac05350863`.
The gate set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
The disk guard acquired the machine semaphore through `~/code/lk-kernel-wave/heavy.sh` and checked available space inside the slot before Cargo ran.
The checkpoint and fork fixtures use the returned ciphertext chain for the published root.
The park fixture refuses the short cut, reads the masked record recovered from the minority, and parks with its exact ciphertext chain.
The replacement native trace emitter and composed replay remain pending.

## Native write-free witness

- SHA: `602f1fb1e767915300b381e89697dc5e0f2d4b9b`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 38.9
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-native-time-witness.aSY6fG/heavy-guard cargo test --locked --profile w9-native -p rtdb-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 16
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-native-time-witness.aSY6fG/heavy-guard cargo test --locked --profile w9-native -p rtdb-logkeeper --features=dst -- --test-threads=1` (rust): exit 0
  - Tests passed: 16

Result: PASS

The runtime, `logkeeper-contract` and `logkeeper-history` still resolved Logkeeper `06678a901957e2f762e3f56547fe21ac05350863`.
The gate used the same Rust profile and semaphore, with a fresh disk guard at the path recorded above.
The native fixture verifies the configured cell and exact nonce, refuses an out-of-cell caller for that same requested cell, and checks that every keeper WAL stays empty.
With two live keepers from a single zone, the witness refuses.
Binding the nonce to an acknowledged cut and running the composed replay remain pending.

## Updated IDEAL runtime pin

- SHA: `0bce3db9cb106f083ff9b24781e2332827fb155c`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 35.7
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 17
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked --profile w9-native -p rtdb-logkeeper --features=dst -- --test-threads=1` (rust): exit 0
  - Tests passed: 17

Result: PASS

The Logkeeper runtime, contract, history and KeyHome resolved `f598fd5b7f7c0a12616c63607ac6f2fcc3716624`.
The E2E test dependency was aligned to the same source by `ad3687db63`.
The keeper-backed stale-version seal returned `Moved` with the current head.
The signed witness and recovered masked tail checks also passed.
