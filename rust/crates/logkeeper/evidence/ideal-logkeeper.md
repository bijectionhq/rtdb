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
