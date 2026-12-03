# W9 revocation-and-lineage-guide

- SHA: `a884e3d9f47dfedd55294b1b763c9bebb2e56c47`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc verification/redesign/R7-eraser.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
eraser = Path("verification/redesign/R7-eraser.md").read_text()
control = "429ba337f8a31554ff86351b17ef782ba008fdf8"
scope = "95cecfee89638d859cad00c171461ffef5e99394"
assert scope in eraser and "two disjoint intervals can share a page summary" in guide
for rev in [control, scope]:
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
assert "theorem valid_time_extremes_do_not_identify_a_revoked_version" in Path("verification/rtdb/RTDB/Erase/Controls.lean").read_text()
for name in ["collection.rs", "erasure.rs"]:
    assert "lineage::tree" in (Path("rust/crates/db/src/domain") / name).read_text()
assert "a live sibling with a shared origin" in eraser
print("Checked the revocation counterexample source and bounded lineage walk in the two guides.")'` (.): exit 0

Result: PASS
