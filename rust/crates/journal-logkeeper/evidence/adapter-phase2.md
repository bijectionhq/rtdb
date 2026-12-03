# W9 adapter-phase2

- SHA: `5a56596bcf49b1a6f888a426d61ccb6dfac20867`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Logkeeper pin: `4b689e215e992d3ec5045c77122c0951ebee06a9`
- Worktree changes: none
- RTDB origin/main: `5a56596bcf49b1a6f888a426d61ccb6dfac20867`
- free_disk_gib: 76.6
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 27
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace -- --test-threads=1` (rust): exit 0
  - Tests passed: 34
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=dst --lib -- kernel_dst_ kernel_guarded_ kernel_read_only_client_ --test-threads=1` (rust): exit 0
  - Tests passed: 4

The feature-on run exercised the signed RTDB replay and emitted nine completed v1 traces.
It set `RTDB_SYSTEM_TRACE_SEEDS=9` and used an empty directory for `RTDB_SYSTEM_TRACE_DIR`.
The directed DST exercised uncertain append through custody and authenticated keeper bounds under recorded and replayed schedules.
The two signed refusal tests observed the keeper's `Active` interval and a definite `Unauthorized` from a read-only client.
The test commands set `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.

Result: PASS
