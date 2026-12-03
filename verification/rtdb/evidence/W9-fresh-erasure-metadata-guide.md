# W9 fresh-erasure-metadata-guide

- SHA: `772600291a44003a681de66064c3ab9bb6b6c9dd`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 45.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
programme = Path("verification/PROGRAMME.md").read_text()
assert "G11.4 Fresh metadata after erasure::" in guide and "fresh metadata under G11.4" in programme
for name in ("W5-fresh-stats-landed", "W7-erased-catalog-counts"):
    target = f"rtdb/evidence/{name}.md"
    receipt = Path("verification", target).read_text()
    assert target in guide and target in programme, name
    assert "Result: PASS" in receipt and "Worktree changes: none" in receipt, name
port = Path("verification/rtdb/RTDB/Repr/Catalog/Statistics.lean").read_text()
assert "theorem fresh_stats_without_retained_rows_are_unavailable" in port
assert "theorem fresh_stats_agree_on_equal_retained_rows" in port
assert "theorem dropping_sketches_can_leave_a_count_of_erased_rows" in Path("verification/rtdb/RTDB/Erase/Controls.lean").read_text()
assert "self.append_group(tenure, vec![Record::SketchesDropped { tables }])" in Path("rust/crates/db/src/multi/flush.rs").read_text()
for revision in ("026355230d", "f390261f15", "cad4ea321e"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Verified the G11.4 guide, both clean proof receipts, the fresh estimate laws and the ordered Multi sketch drop.")'` (.): exit 0

Result: PASS
