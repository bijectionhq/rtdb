# W9 held-kafka-evidence-docs

- SHA: `56ac0c5832282ce13cbd75ce943b68b2d19074bd`
- Host: `sachas-mini-2.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 33.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem held_evidence_matches_raw_kafka ' -- verification/rtdb/RTDB/System/Default/HeldEvidence.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem changed_inert_frame_is_a_regression_at_held_cut' -- verification/rtdb/RTDB/System/Default/HeldEvidence.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem held_evidence_needs_the_nonzero_predecessor' -- verification/rtdb/RTDB/System/Default/HeldEvidence.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^Result: PASS$' -- verification/rtdb/evidence/W0-W10-held-kafka-evidence.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check origin/main..HEAD` (.): exit 0

Result: PASS
