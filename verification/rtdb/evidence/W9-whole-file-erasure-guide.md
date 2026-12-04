# W9 whole-file-erasure-guide

- SHA: `cda9327099be3abdd75c1bbf630c306691bdcd58`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

rev = "26238d3e889021a1c4c0f5a7deead4828c7a7b5e"
subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert rev in guide and "subtree-exclusive object for whole-object puncture" in guide
assert "Sparse puncture is deferred" in guide and "live data-page keys" in guide
erasure = Path("rust/crates/db/src/domain/erasure.rs").read_text()
assert "vec![(0, successor.clone())]" in erasure
assert "if outside.contains(&object) { Puncture::Keep } else { Puncture::Whole }" in erasure
assert "DENSE_SHARE" not in Path("rust/crates/index/src/footprint.rs").read_text()
assert "footer_loss_can_leave_an_event_page_recoverable" in Path("verification/rtdb/RTDB/Erase/Controls.lean").read_text()
print("Checked whole-file puncture, the page-zero successor and the preserved audit obligation.")'` (.): exit 0

Result: PASS
