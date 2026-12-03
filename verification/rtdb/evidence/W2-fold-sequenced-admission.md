# W2 fold-sequenced-admission

- SHA: `7acb0d8563835b39052dac842f14910f4e85bebf`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py replica_admission --evidence /tmp/r-w2-fold-sequenced-admission-details` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area replica_admission` (.): exit 0

Result: PASS

The outer invocation held one machine semaphore slot and checked the disk floor after acquiring it.
The post-switch runtime contains no `Unsequenced` Rust references.
All 13 named Verus functions passed, all 11 Verus controls matched their expected diagnostics, and all four link controls failed at the declared theorems.
