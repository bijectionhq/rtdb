# W2 fold-current-replica_admission

- SHA: `71bdfc37d7fbfacb49e10f9b3579e040dcfbe8fa`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py replica_admission --evidence /tmp/r-w2-fold-final-replica_admission-details` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area replica_admission` (.): exit 0

Result: PASS

The outer invocation held one machine semaphore slot and checked the disk floor after acquiring it.
