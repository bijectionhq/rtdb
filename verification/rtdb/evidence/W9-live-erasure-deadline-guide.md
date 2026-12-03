# W9 live-erasure-deadline-guide

- SHA: `5f4a651699ba204d7fe917b1cb87f39d996989aa`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 50.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; key_reclaim = Path("rust/crates/db/src/multi/key_reclaim.rs").read_text(); key_cache = Path("rust/crates/storage/src/sealing/unit_keys.rs").read_text(); design = Path("verification/kernel/6-erasure.md").read_text(); assert "now.0 >= deadline.saturating_add(grace)" in key_reclaim and "self.force_destroy_retired_generation(&signed.grant).await?" in key_reclaim and "reclaimed.forced_unreadable = namers;" in key_reclaim; assert "UNIT_KEY_LEASE: Duration = Duration::from_secs(30)" in key_cache and "until: now + UNIT_KEY_LEASE" in key_cache; assert "DEC-E11" in design; print("Checked the landed deadline condition, forced destruction and reporting, cache lease and inherited-erasure decision")'` (.): exit 0

Result: PASS
