# W9 puncture-and-page-coverage-guide

- SHA: `a37711beb6742f241a7e87e2bd88cecbdc28541b`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc verification/redesign/R7-eraser.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
eraser = Path("verification/redesign/R7-eraser.md").read_text()
pos = "57895481a6b5b15e4ff023c799ef67040a5c31ed"
scope = "7ad7669ceb0bbc60c2ae71c10cce1f5e513c7cb8"
assert pos in guide and scope in eraser
for rev in [pos, scope, "228341483c53c34489811c5746016dab5b5fae06"]:
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
assert "empty_page_preserves_rows_iff" in Path("verification/rtdb/RTDB/Erase/Views.lean").read_text()
assert "one_erased_row_does_not_make_a_lost_page_absent" in Path("verification/rtdb/RTDB/Erase/Controls.lean").read_text()
assert "Record::Punctured { .. } => true" in Path("rust/crates/db/src/journal.rs").read_text()
assert "cached touching read on an idle descendant" in guide
assert "an_erase_punctures_what_an_ended_ancestor_holds_that_only_its_subtree_reads" in Path("rust/crates/db/src/multi/tests/erasure.rs").read_text()
print("Checked the ordered masking record, two whole-page law citations, and ended-ancestor control source.")'` (.): exit 0

Result: PASS
