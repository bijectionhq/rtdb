# W9 replay-decoder-docs

- SHA: `f68e06176961ea6eb7a1f0895af3a5a09a068482`
- Host: `sachas-mini-2.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 32.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem Command.replay_refused ' -- verification/rtdb/RTDB/System/Compose/Database.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -nF 'replayError := fun _ _ => some (.malformedRecord 1)' -- verification/rtdb/RTDB/System/Compose/Controls.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^Result: PASS$' -- verification/rtdb/evidence/W0-W10-replay-rebase.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check origin/main..HEAD` (.): exit 0

Result: PASS
