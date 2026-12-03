# W7 envelope-log-binding

- SHA: `368d5a180bf65f0ed59e2a0ed9c0573945abe64b`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 35.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w7-replication-arm-readback.RLdzmk/verification/rtdb/run_area.py envelope` (.): exit 0

Result: PASS

The production baseline verified every required function with Verus 0.2026.11.20.9da409b and Z3 4.16.0.
All four controls matched their expected postcondition diagnostics.
The rebase to `b3f473eaaf` left the envelope proof, its production input and gate inputs byte-identical.
