# W9 inherited-erase-and-sketch-custody-docs

- SHA: `acfac71bc1e51753a49c0f41d7b3834e87424b7a`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 45.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/structural-redesign.adoc verification/redesign/R7-eraser.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

notes = Path("dev/doc/structural-redesign.adoc").read_text()
assert "the position after the fork cut" in notes and "Later writes made by the child remain eligible" in notes
assert "writer applies the bounded inherited erasure" in notes
assert "publication keyrings" in notes and "process-local plaintext" in notes
eraser = Path("verification/redesign/R7-eraser.md").read_text()
assert "Puncturing that page can preserve the referring root'"'"'s digest" in eraser
assert "fn erase_sketch_pages(" in Path("rust/crates/db/src/domain/erasure.rs").read_text()
pages = Path("rust/crates/index/src/catalog/pages.rs").read_text()
assert "the table'"'"'s own sketch page" in pages and "each table'"'"'s row count" in pages
for revision in ("bbd9f6ca1c", "57ec3730f6"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("The redesign describes bounded inherited erasure, separate key and drain settlement, and the sketch page split.")'` (.): exit 0

Result: PASS
