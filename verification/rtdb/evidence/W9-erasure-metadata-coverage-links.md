# W9 erasure-metadata-coverage-links

- SHA: `326de497b553f2348f785508c7212bc7efe44555`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 66.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/redesign/R7-eraser.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("verification/redesign/R7-eraser.md").read_text()
directory = Path("verification/rtdb/evidence")
sources = {
    "W2-sketch-drop-envelope-landed.md": "434ebb0cfeb745ac887b8df6460f1d224ae53ee9",
    "W2-sketch-drop-bound-landed.md": "90203ca9429ee275bd0196fe49044f7072503062",
    "W5-coarsened-catalog-time-landed.md": "6608b1d59a523ae85508dd71c9683a9d7f4e20de",
}
for receipt, revision in sources.items():
    assert receipt in guide
    contents = (directory / receipt).read_text()
    assert f"SHA: `{revision}`" in contents
    assert "Worktree changes: none" in contents and "Result: PASS" in contents
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
proof = Path("verification/rtdb/RTDB/Repr/Summary.lean").read_text()
assert "catalog_valid_times_preserve_summary_coverage" in proof
assert "catalog_widening_preserves_the_ends_of_time" in proof
print("Checked the three clean landed receipts and both widened-summary laws.")'` (.): exit 0

Result: PASS
