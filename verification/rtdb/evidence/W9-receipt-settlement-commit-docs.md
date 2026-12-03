# W9 receipt-settlement-commit-docs

- SHA: `8d8cc36b0963166ddcf5bc51ae557bb6f44728c0`
- Host: `sachas-mini-2.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 32.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem first_receipt_revision_is_a_committed_settlement ' -- verification/rtdb/RTDB/System/Assumptions/ErasureSettlement.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem receipt_versions_remain_stable_in_run ' -- verification/rtdb/RTDB/System/Assumptions/ErasureSettlement.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^Result: PASS$' -- verification/rtdb/evidence/W0-W10-receipt-settlement-revisions.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check origin/main..HEAD` (.): exit 0

Result: PASS
