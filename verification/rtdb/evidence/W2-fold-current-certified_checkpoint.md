# W2 fold-current-certified_checkpoint

- SHA: `71bdfc37d7fbfacb49e10f9b3579e040dcfbe8fa`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py certified_checkpoint --evidence /tmp/r-w2-fold-final-certified_checkpoint-details` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area certified_checkpoint` (.): exit 0

Result: PASS

The outer invocation held one machine semaphore slot and checked the disk floor after acquiring it.
