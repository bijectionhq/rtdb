# W9 settlement-range-docs

- SHA: `be68a1dda15204af4fb2e5d1351eecf25193d43a`
- Host: `sachas-mini-2.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 34.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem Next.settlement_requires_absence' -- verification/rtdb/RTDB/System/Compose/Deployment.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem answered_version_uses_system_time ' -- verification/rtdb/RTDB/Repr/Range.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^Result: PASS$' -- verification/rtdb/evidence/W0-W10-settlement-consumers.md verification/rtdb/evidence/W5-range-version-landed.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check origin/main..HEAD` (.): exit 0

Result: PASS
