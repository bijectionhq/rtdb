# W9 readback-proof-links

- SHA: `93c0e469c72b0d9c30f9e23a91d2c6972b273d85`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 29.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/rtdb/RTDB/Core/Resolve.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test -f verification/rtdb/RTDB/Read/Ack.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized sh -c '! rg "verification/lean/(QueuedReadBack|ReadBackInterleaving)\.lean" dev/doc/rtdb-engine-proof-evidence.md'` (.): exit 0

Result: PASS
