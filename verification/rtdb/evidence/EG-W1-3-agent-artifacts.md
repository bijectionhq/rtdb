# EG-W1 3 server test artifact verdict

- SHA: `66c31951ae9d002411ad67d01fad5114c63157d9`
- Range: `HEAD..HEAD`
- Worktree changes: none
- Axioms: none.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized CARGO_TARGET_DIR="$HOME/code/kernel-wave/targets/rtdb-t2" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 RUST_MIN_STACK=16777216 RUST_TEST_THREADS=2 RTDB_HEAVY=/tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/retry-heavy LANE=eg-multi-agent PYTHONDONTWRITEBYTECODE=1 python3 verification/rtdb/gate.py EG-W1 3-agent --range HEAD..HEAD --command 'cargo test --locked -p rtdb-server --features multi'`: exit 1.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/retry-heavy cargo test --locked -p rtdb-server --features multi` (rust): exit 101
  - Tests passed: 0
- `git merge-base --is-ancestor 66c31951ae9d002411ad67d01fad5114c63157d9 origin/main`: exit 0.

The disk guard checks the 30 GiB floor under the machine semaphore before starting Cargo and while Cargo runs.
Cargo acquired the shared target lock and reached compilation of the server crate.
The server library and `spill_limit` test targets failed to link because 22 required dependency crates were unavailable in rlib form, including `fnv`, `roaring`, `fastrand`, and `icu_normalizer_data`.
The build produced no runtime verdict.
The full log is `eg-multi-agent-w1-3-landed-66c319-retry.log` in the lane reports directory.

Result: FAIL — the shared Cargo cache could not supply the required rlibs.
