# W2 fold-current-fold

- SHA: `36914fa5430a361b6f1669d9a002dfca4523d085`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py fold --evidence /tmp/r-w2-fold-current-fold-details` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area fold` (.): exit 0

Result: PASS

The outer invocation held one machine semaphore slot and checked the disk floor after acquiring it.
All 69 named Verus functions passed, including the checkpoint digest guard and readiness law.
All 45 Verus controls matched their expected diagnostics.
The portable links passed their axiom audit and all 18 link controls failed at the declared theorems.
