# W3 canonical-abi-reclaim-tests

- SHA: `6888c9a0344ae8a97c1162404cc531d93cc9e680`
- Host: `sachas-mini.home`
- Gate invocation: `python3 verification/rtdb/gate.py W3 canonical-abi-refresh --range HEAD..HEAD` with the initial Cargo command below.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-reclaim --features=` (rust): exit 0.
  - 15 unit tests, 1 dependency test, and 17 integration tests passed.
  - Both differential tests passed, including the 4,096-seed interval comparison.

The process advanced to the next command's disk guard after the test pass.
It was stopped there to rebase the dependent checks across the landed transaction and fold edits.
The rebase to `ecbf317b09` preserved `rust/crates/reclaim`, `rust/crates/types`, the Cargo manifest and the lockfile byte for byte.
Raw output is in `/tmp/r-w3-gate-canonical-abi-refresh.log`.
