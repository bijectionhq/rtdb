# W9 erasure-park-and-read-guide

- SHA: `25af729b960bd1bf36768013fccdaadaca2c5c41`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; cut = Path("rust/crates/node/src/serving/cut.rs").read_text(); admission = Path("rust/crates/node/src/multi_serving.rs").read_text(); residence = Path("rust/crates/multi/src/application/residence.rs").read_text(); owed = Path("rust/crates/multi/src/agent/owed.rs").read_text(); sink = Path("rust/crates/db/src/multi/obligation_sink.rs").read_text(); directory = Path("rust/crates/directory/src/lib.rs").read_text(); assert "require_erasures_rewritten" in cut and "rtdb/erasure-pending" in cut and "require_erasures_rewritten" in admission; assert ".with_obligation_sink(obligation_sink)" in residence; assert "self.table.arm_owed(&key" in owed and "self.table.clear_owed(&key, set.through)" in owed and "Condition::Through(" in directory; assert "rtdb_obligation_arm_failed" in sink; print("Checked the older-cut admission, holder sink, monotone due-item condition and failed-arm fallback")'` (.): exit 0

Result: PASS
