# W9 compaction-overlap-docs

- SHA: `20a0d9b5f869c1230ea8a9ed9d0973e06ab19c07`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 31.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check origin/main..HEAD` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/tla/RTDBCompactionOverlap.cfg` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/tla/RTDBCompactionOverlap_control_watermark.cfg` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/rtdb/RTDB/Repr/Catalog.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/rtdb/RTDB/Repr/Catalog/Representation.lean` (.): exit 0

Result: PASS
