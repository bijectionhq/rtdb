# W9 source-and-erase-cuts-docs

- SHA: `a15d1df276273603f718a3bcfd15151eaed8dc3a`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 37.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 808e4cef34 HEAD -- verification/rtdb/RTDB/System/Execution/ErasureRead.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code ef10c7d675 HEAD -- verification/rtdb/RTDB/Reclaim/Native.lean verification/rtdb/RTDB/Reclaim/NativeControls.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git cat-file -e HEAD:verification/rtdb/evidence/W3-native-trim-floors.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git cat-file -e HEAD:verification/rtdb/evidence/W0-W10-erasure-read.md` (.): exit 0

Result: PASS
