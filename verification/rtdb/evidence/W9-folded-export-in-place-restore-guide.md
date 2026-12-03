# W9 folded-export-in-place-restore-guide

- SHA: `5268a372f4f62c91574c227e4137ff76d5325911`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 75.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
src = lambda path: Path(path).read_text()
manifest = src("rust/crates/db/src/multi/backup.rs")
assert "Record::HistoryPin {" in manifest and "Record::HistoryPinReleased {" in manifest
assert "MAX_HISTORY_WINDOW.as_micros()" in manifest and "time.0.saturating_add(most)" in manifest
assert "rtdb/export-superseded" in manifest and "pub erased_through: Option<u64>" in manifest
assert "self.head.system_time < pin.expires" in src("rust/crates/index/src/fold_meta/pins.rs")
assert "database.pin_time(&name, time, until.unwrap_or" in src("rust/crates/node/src/multi_serving.rs")
lifecycle = src("rust/crates/multi/src/application/lifecycle.rs")
assert "self.restore_in_place(" in lifecycle and "holding.restore_to(as_of, keep_undone).await?" in lifecycle
assert "GENESIS_CARRIES_CAP: bool = false" in lifecycle and "NameState::Salvaging" in lifecycle
assert "database.restore_to(rtdb_types::Timestamp(as_of), keep_undone).await?" in src("rust/crates/multi/src/agent.rs")
assert all("fn restore_to(" not in path.read_text() for path in Path("rust/crates/db/src").rglob("*.rs"))
print("Checked folded expiry, current manifest admission, in-place restore wiring and the remaining storage port")'` (.): exit 0

Result: PASS
