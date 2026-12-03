# W9 allocated-directory-docs

- SHA: `25c0fb40606f2d8d8d5dd8ae755af8eed9e38988`
- Host: `sachas-mini-2.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 35.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '@invariant AllocatedDirectoryPages' HEAD -- dev/doc/gc.allium` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^Result: PASS$' -- verification/rtdb/evidence/W3-storage-allocated-cow-landed.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check origin/main..HEAD` (.): exit 0

Result: PASS
