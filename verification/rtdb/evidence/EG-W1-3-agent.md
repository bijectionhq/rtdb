# EG-W1 3-agent

- SHA: `66c31951ae9d002411ad67d01fad5114c63157d9`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- Axioms: none.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized CARGO_TARGET_DIR="$HOME/code/kernel-wave/targets/rtdb-t2" CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-agent-build" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 RUST_MIN_STACK=16777216 RUST_TEST_THREADS=2 RTDB_HEAVY=/tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/retry-heavy LANE=eg-multi-agent PYTHONDONTWRITEBYTECODE=1 python3 verification/rtdb/gate.py EG-W1 3-agent --range HEAD..HEAD --command 'cargo test --locked -p rtdb-server --features multi'`: exit 0.
- `git merge-base --is-ancestor 66c31951ae9d002411ad67d01fad5114c63157d9 origin/main`: exit 0.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/retry-heavy cargo test --locked -p rtdb-server --features multi` (rust): exit 0
  - Tests passed: 235

The library suite passed 120 tests and left one ignored.
Integration and other test targets passed 115 tests.
This run used lane-owned Cargo intermediates inside the assigned target directory.
The earlier shared-artifact failure is recorded in `EG-W1-3-agent-artifacts.md`.
The full log is `eg-multi-agent-w1-3-landed-66c319-isolated.log` in the lane reports directory.

Result: PASS
