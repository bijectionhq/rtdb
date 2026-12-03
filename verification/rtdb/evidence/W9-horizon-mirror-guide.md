# W9 horizon-mirror-guide

- SHA: `86a8fc5e93d93cd8399fde3780b2decf3bb9678d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 68.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import re
guide = Path("verification/PROGRAMME.md")
doc = guide.read_text()
paths = re.findall(r"\[[^]]+\]\(([^ )]+)\)", "\n".join(line for line in doc.splitlines() if any(label in line for label in ("Hold and publication rules", "Horizon fold", "Multi read cases", "Mirror selection"))))
assert len(paths) == 8 and all((guide.parent / path).is_file() for path in paths), paths
replay = Path("rust/crates/db/src/replay.rs").read_text()
assert "head.meta.oldest_scoped_hold_floor()" in replay and "self.store_holds.oldest_floor()" in replay and "horizon > self.compaction_horizon()" in replay
read = Path("rust/crates/node/src/multi_serving.rs").read_text()
assert "live.agrees_through(mirrored.committed_head)?" in read
assert "needs Logkeeper §5a in code" in read and "a_read_before_an_erase_waits_for_its_rewrite_then_reads_the_row_absent" in read
assert "an_exact_read_at_an_old_cut_takes_the_confirmed_path_past_an_erase_and_reads_the_row_erased" in read
adapter = Path("rust/crates/journal-logkeeper/src/lib.rs").read_text()
assert "fn last_masking(view: &View) -> Lsn {\n    view.head\n}" in adapter
assert "cut < erase ≤ seen" in doc
print("Checked eight guide references, the horizon floor checks and the pinned mirror and erasure expectations")'` (.): exit 0

Result: PASS
