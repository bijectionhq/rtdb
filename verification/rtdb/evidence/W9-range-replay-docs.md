# W9 range-replay-docs

- SHA: `43619d3a80c006c0016dfc7c044ddd0495c9b624`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 32.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 77532bc830 HEAD -- verification/rtdb/RTDB/Repr/Catalog/RangeRefinement.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 94e2f2a093 HEAD -- verification/rtdb/RTDB/System/Default/ReplayHeader.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git cat-file -e HEAD:verification/rtdb/evidence/W5-range-row-refinement-landed.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git cat-file -e HEAD:verification/rtdb/evidence/W0-W10-default-replay-header-sources.md` (.): exit 0

Result: PASS
