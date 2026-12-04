# W9 post-format50-case-parity

- SHA: `0672440b4eab666d33304877d2bd7a9f82c4a697`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/run.py --check-case-list` (.): exit 1

Result: FAIL — command exited 1

The check reports three missing historical Lean cases: `lean-typed-replay-closure-baseline`, `lean-typed-replay-closure-retain-expired-receipt-tries` and `lean-typed-replay-closure-skip-first-checkpointless-block`.
Their replay, retention and first-slot obligations are in the [replacement crosswalk](W9-typed-replay-control-crosswalk.md).
