# W9 erasure-scope-docs

- SHA: `659f3bef2829a960043c376daf9e49e2f2c4fad1`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 46.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code c441afab9a HEAD -- verification/rtdb/RTDB/Erase/Temporal.lean verification/rtdb/RTDB/Erase/Controls.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git cat-file -e HEAD:verification/rtdb/evidence/W7-fresh-history-projection-preview.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git -C /Users/sachaichbiah/code/bijection merge-base --is-ancestor dc45124b3c67ae09d16f3888eab850621af59c70 origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git -C /Users/sachaichbiah/code/bijection grep -n -E '^theorem (g21|g22) ' dc45124b3c67ae09d16f3888eab850621af59c70 -- verification/lean/Bijection/System/Scope.lean` (.): exit 0

Result: PASS
