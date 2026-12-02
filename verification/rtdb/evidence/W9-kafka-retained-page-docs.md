# W9 kafka-retained-page-docs

- SHA: `7f228fd644798156045fbce35b458b1c8eb37502`
- Host: `sachas-mini-2.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 53.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem kafka_retained_page_replay_refines_reference ' -- verification/rtdb/RTDB/System/Default/PhysicalReplay.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem changing_the_header_of_a_retained_duplicate_is_refused ' -- verification/rtdb/RTDB/System/Default/PhysicalReplay.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^theorem trimmed_kafka_overlap_is_unavailable ' -- verification/rtdb/RTDB/System/Default/PhysicalReplay.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^Result: PASS$' -- verification/rtdb/evidence/W0-W10-default-retained-page.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check origin/main..HEAD` (.): exit 0

Result: PASS
