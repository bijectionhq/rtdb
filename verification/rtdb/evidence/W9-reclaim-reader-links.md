# W9 reclaim-reader-links

- SHA: `3a0df867153a796d86a4631455b040ae6f81f7b4`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 30.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/tla/RTDBReclaim-turnover.cfg` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/tla/RTDBReclaim-reader.cfg` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor c57962767b origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized sh -c '! git grep -n -E "(CollectorTurnover|ReaderIO)\.tla" -- verification/PROGRAMME.md verification/README.adoc verification/redesign/R4-residence-ledger.md'` (.): exit 0

Result: PASS
