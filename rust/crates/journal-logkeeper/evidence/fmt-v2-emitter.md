# W9 fmt-v2-emitter

- SHA: `f09da28fb41dac2de4b428969c6772d5222cf596`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- RTDB origin/main: `f09da28fb41dac2de4b428969c6772d5222cf596`
- free_disk_gib: 81.5
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /bin/bash /tmp/w9-emitter-landing.8jYawl/d-nofx.sh` (.): exit 0
  - Added fault hooks: 0
  - Direct Next dependencies with trace off: 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=system-trace --lib system_trace:: -- --test-threads=1` (rust): exit 0
  - Tests passed: 6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= --no-default-features --lib stream_journal_conforms_to_the_contract -- --test-threads=1` (rust): exit 0
  - Tests passed: 1

The D-NOFX check verified that `system_trace` is conditionally compiled under `system-trace`.
It scanned added lines in `git diff --unified=0 HEAD^ HEAD -- rust/crates/journal-logkeeper/src` for a `cfg` attribute enabling `dst`.
It then scanned `cargo tree --locked -p rtdb-journal-logkeeper --no-default-features --edges normal --depth 1` from `rust/` for the pinned Next revision `4b689e215e992d3ec5045c77122c0951ebee06a9`.
The test commands set `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.

Result: PASS
