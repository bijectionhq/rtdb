# W9 serving-probe-archive-and-fork-cap

- SHA: `910a054af57cb15eaf52ae7e23a7b50db62b6181`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-engine-proof-evidence.md dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

archive = "57fd618d5fd5eda05fe37364dcf54883e28348e3"
doc = Path("dev/doc/rtdb-engine-proof-evidence.md").read_text()
for path in ["verification/verus/member_probe/area.json", "rust/crates/multi/tests/cell.rs"]:
    assert f"/blob/{archive}/{path}" in doc
    subprocess.run(["git", "cat-file", "-e", f"{archive}:{path}"], check=True)
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
receipt = Path("rust/crates/journal-logkeeper/evidence/parent-root-fetch.md").read_text()
assert "parent-root-fetch.md" in guide
assert "Worktree changes: none" in receipt and "Result: PASS" in receipt
assert "The parent parks through position 2 and the child adopts through cap 1." in receipt
assert "cap: self.prev.through" in Path("rust/crates/db/src/multi/fork.rs").read_text()
assert "bind the actual selected cut" in guide
for rev in ["fb33ddc161", "cc3ca85991", "42ffeeb4a3"]:
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
print("Checked two archived serving-probe paths and the separate adapter and native fork-cut boundaries.")'` (.): exit 1

Result: FAIL — command exited 1

Retired names and both guide ownership checks passed.
The fork check stopped because the rebase had moved the adapter receipt from the journal crate to `rust/crates/logkeeper/evidence/parent-root-fetch.md`.
