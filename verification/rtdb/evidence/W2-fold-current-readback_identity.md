# W2 fold-current-readback_identity

- SHA: `71bdfc37d7fbfacb49e10f9b3579e040dcfbe8fa`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py readback_identity --evidence /tmp/r-w2-fold-final-readback_identity-details` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area readback_identity` (.): exit 0

Result: PASS

The outer invocation held one machine semaphore slot and checked the disk floor after acquiring it.
