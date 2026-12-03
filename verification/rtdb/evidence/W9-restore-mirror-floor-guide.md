# W9 restore-mirror-floor-guide

- SHA: `0ed656c18c12a8f7bdc1617bce2d68c61bbae53b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 74.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
src = lambda path: Path(path).read_text()
fork = src("rust/crates/db/src/multi/fork.rs")
lifecycle = src("rust/crates/multi/src/application/lifecycle.rs")
assert "from: head.catalog.fold().read_floor(), through: head.meta.head().system_time" in fork
assert "Request::Restore { name, cut }" in lifecycle and "if cap.is_some() && !GENESIS_CARRIES_CAP" in lifecycle
assert "GENESIS_CARRIES_CAP: bool = false" in lifecycle and "rtdb.multi/fork-cap" in lifecycle
assert "pub restorable: RestorableRange" in src("rust/crates/multi/src/application/port.rs")
mirror = src("rust/crates/node/src/multi_serving.rs")
assert "mirror_serves(admitted.selected, source, now, tail)" in mirror and "drift_micros.saturating_mul(3)" in mirror
assert "needs Logkeeper §5a in code" in mirror
assert "fn last_masking(view: &View) -> Lsn {\n    view.head\n}" in src("rust/crates/journal-logkeeper/src/lib.rs")
case = src("verification/rtdb/evidence/W5-merge-stream-differential-landed.md")
assert "Worktree changes: none" in case and "Tests passed: 3" in case and "Tests passed: 8" in case and "Result: PASS" in case
print("Checked the advertised restore interval, basis-cap refusal, mirror floor and landed compaction differential receipt")'` (.): exit 0

Result: PASS
