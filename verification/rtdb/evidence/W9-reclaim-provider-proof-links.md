# W9 reclaim-provider-proof-links

- SHA: `4fc26c1617922de0a07082a459336e551ad21ba5`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 29.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/rtdb/RTDB/Reclaim/ReaderRetention.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/rtdb/RTDB/Reclaim/Provider.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor 38cada3b65 origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor 255eb40dfb origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized sh -c '! git grep -n -E "lean/(ResidenceReaderRetention|ExactRetirementRetry)\.lean" -- verification/README.adoc verification/redesign/R4-residence-ledger.md dev/doc/rtdb-formal-verification-design.adoc'` (.): exit 0

Result: PASS
