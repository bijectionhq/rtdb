# W9 local-anchor-retirement

- SHA: `dfde62612eeb7448bd31de47c9896e9ed0153e17`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 30.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/run.py --check-case-list` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git ls-files --error-unmatch verification/lean/RepairAnchorRetention.lean verification/tla/RepairAnchorRetention.tla verification/rtdb/evidence/W9-local-repair-anchor.md rust/crates/storage/src/object_store.rs` (.): exit 0

Result: PASS
