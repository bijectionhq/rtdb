# W0 W10-system-control-preflight

- SHA: `b5d928c1cc242894670267882659e7c19a9078bf`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 33.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/RTDB/System/Controls/run_controls.py` (.): exit 0

Result: PASS

The only worktree additions were Lake's generated build directory and empty manifest from [the clean build](W0-W10-cap-retained-range.md).
The runner source has Git blob `197536a47c996e02136e2dc2878dd6039dfe4f32` at the tested SHA.

| Mutation | First rejected obligation |
| --- | --- |
| Shorten the Custody quiet margin | `custody_quiet_covers_writer` |
| Drop uncertainty from the erasure deadline bound | `arm_budget_positive` |
| Open Kafka with neither diverse ISR nor a flush bound | `unqualified_kafka_is_refused_at_open` |
