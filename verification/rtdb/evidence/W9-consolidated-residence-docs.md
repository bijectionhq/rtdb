# W9 consolidated-residence-docs

- SHA: `e66a3568368f8dddc5a2114f322e898b1d92869e`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 73.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/tla/RTDBReclaim-residence.cfg` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/tla/RTDBReclaim-residence-detached-fork-witness.cfg` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor bb31386f8e origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized rg -n 'All nine positive profiles.*55 negative controls' verification/rtdb/evidence/W3-residence-profiles-landed.md` (.): exit 0

Result: PASS
