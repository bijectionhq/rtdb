# W9 retained-erasure-metadata

- SHA: `64f476fe8dc6c972c2e7a92b35b4b172899ea87e`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 63.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/redesign/R7-eraser.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import re
import subprocess

guide = Path("verification/redesign/R7-eraser.md").read_text()
sources = {
    "434ebb0cfeb745ac887b8df6460f1d224ae53ee9": "through a logged record",
    "cad4ea321ebafc01b5c4b672052f8c8c27478a32": "drops inherited erases",
    "84894759c1b747bdb864714012b4a2cb6c3fba1e": "byte range alone",
    "bdd5b41c76e4bada4756d4e9d92b392926405866": "prefix length alone",
    "b6c7bc90b5cc08d72ac7e8848daf71f5f2ff7e8c": "35-day grain",
    "b919db890c62b58bdf0e9310473b2753c2cec5d9": "128-bit keyed PRF",
    "db14dc385764be3e5b411be9f4ca02861e38cb2f": "lineage-keyed HMAC",
}
for rev, description in sources.items():
    assert rev in guide
    assert description in subprocess.check_output(["git", "show", "-s", "--format=%s", rev], text=True)
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
for path in re.findall(r"\]\(((?:\.\./)[^ )#]+)(?:#[^ )]+)?\)", guide.split("The design below")[0]):
    assert (Path("verification/redesign") / path).is_file(), path
driver = Path("rust/crates/replication/src/driver/flush_cycle.rs").read_text()
drop = driver.index("ChainedBody::SketchesDropped(tables) =>")
assert drop < driver.index("CatalogEvent::DropSketches(tables)", drop) < driver.index("self.announce_cut(cut)", drop)
assert "holder of the lineage secret can still recompute" in guide
assert "retained-row rebuild or an unavailable estimate" in guide
print("Checked seven landed metadata changes, source links, ordered drop, and retained disclosures.")'` (.): exit 0

Result: PASS
