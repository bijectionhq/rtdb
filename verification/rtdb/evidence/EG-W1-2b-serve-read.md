# EG-W1 2b-serve-read

- SHA: `dacbc48b9f9e8c88666fefda1e16ca4b8d2e32f1`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code b40af40fcfc720cdb00618ec026c1e86177282de HEAD -- rust/Cargo.lock rust/crates/flight-sql rust/crates/node rust/crates/adapter` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD -- rust` (.): exit 0

## Targeted tests

- SHA: `b40af40fcfc720cdb00618ec026c1e86177282de`
- Worktree changes: none
- `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/heavy cargo test --locked -p rtdb-flight-sql --features dst --test flight adapter_read_` (rust): exit 0
  - Tests passed: 2

The landed comparison matches Flight, Node, the adapter codec and their lockfile to the targeted run.
The intervening Rust changes are in the Store marker publication and closure paths, outside the tested adapter Read path.

Result: PASS
