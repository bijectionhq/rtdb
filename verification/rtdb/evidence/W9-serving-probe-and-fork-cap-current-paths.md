# W9 serving-probe-and-fork-cap-current-paths

- SHA: `6e6d696d477fa20fe8d16ca3078691b52386eb71`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-engine-proof-evidence.md dev/doc/rtdb-kernel-guarantees.adoc verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

archive = "57fd618d5fd5eda05fe37364dcf54883e28348e3"
doc = Path("dev/doc/rtdb-engine-proof-evidence.md").read_text()
for path in ["verification/verus/member_probe/area.json", "rust/crates/multi/tests/cell.rs"]:
    assert f"/blob/{archive}/{path}" in doc
    subprocess.run(["git", "cat-file", "-e", f"{archive}:{path}"], check=True)
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
programme = Path("verification/PROGRAMME.md").read_text()
receipt = Path("rust/crates/logkeeper/evidence/parent-root-fetch.md")
assert str(receipt) in guide
assert "Worktree changes: none" in receipt.read_text() and "Result: PASS" in receipt.read_text()
assert "The parent parks through position 2 and the child adopts through cap 1." in receipt.read_text()
assert "cap: self.prev.through" in Path("rust/crates/db/src/multi/fork.rs").read_text()
assert "bind the actual selected cut" in guide
links = [
    "rust/crates/db/src/db_log.rs",
    "rust/crates/logkeeper/evidence/masking-inclusion.md",
    "rust/crates/logkeeper/src/lib.rs",
    "rust/crates/logkeeper/evidence/root-basis-adapter.md",
]
assert all(path in programme and Path(path).is_file() for path in links)
for rev in ["fb33ddc161", "cc3ca85991", "42ffeeb4a3"]:
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
print("Checked the serving archives, the moved Logkeeper sources, and the separate adapter and native fork-cut boundaries.")'` (.): exit 0

Result: PASS
