# W9 in-place-restore-feed-guide

- SHA: `effabf8cc4367db19483316f491a21024a392809`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 81.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
src = lambda path: Path(path).read_text()
restore = src("rust/crates/db/src/multi/restore.rs")
assert "self.append_control(tenure, Record::Restored" in restore and "Erases are never undone" in restore
assert "Record::Restored { .. } => true" in src("rust/crates/db/src/journal.rs")
assert "rtdb/feed-restored" in src("rust/crates/index/src/fold_meta/restore.rs")
assert "restore_within(after, upper)" in src("rust/crates/node/src/serving/batches.rs")
assert "restored: restored.take()" in src("rust/crates/node/src/serving/visibility.rs")
assert ".restored" not in src("rust/crates/flight-sql/src/v1/changes.rs")
print("Checked the Restored append, masking classification, native continuation path and the pending Flight marker projection")'` (.): exit 0

Result: PASS
