# W9 certified-restart-pin

- SHA: `7503449c424a880d408cd8bbe553f1fcc0a4b353`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Logkeeper pin: `c0810e085c4ee23aeb9e11b619e1084a5a267824`
- Worktree changes: none
- RTDB origin/main: `2d9f4ed3901d8a16c986855fbd47d3cd761d0843`
- free_disk_gib: 48.7
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 27
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace -- --test-threads=1` (rust): exit 0
  - Tests passed: 34
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=dst --lib -- kernel_dst_ kernel_guarded_ kernel_read_only_client_ --test-threads=1` (rust): exit 0
  - Tests passed: 4

The feature-off suite includes a cut-verification regression that checks the same genesis digest on a live cut and its signed End and rejects changed read bytes.
The feature-on run exercised the signed RTDB replay with `RTDB_SYSTEM_TRACE_SEEDS=9` and an empty `RTDB_SYSTEM_TRACE_DIR`.
The directed checks covered both scheduler tapes and the signed `Active` and `Unauthorized` cases.
The test commands set `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.

Result: PASS
