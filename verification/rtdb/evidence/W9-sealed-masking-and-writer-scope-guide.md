# W9 sealed-masking-and-writer-scope-guide

- SHA: `4696c86d9d5da98d74b787d9d486f7de2b199672`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 50.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

upstream = Path.home() / "code/logkeeper"
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
program = Path("verification/PROGRAMME.md").read_text()
commits = {
    "66c21eff42d6b3995326274a1f32246949463f2b": "bind the masking bit into the sealed record",
    "ba6b00b64f61c1f201f77a7283d26c66b82c17e8": "the writer key authorizes only under an in-scope certificate",
}
for rev, description in commits.items():
    assert rev in guide
    assert description in subprocess.check_output(["git", "-C", upstream, "show", "-s", "--format=%s", rev], text=True)
    subprocess.run(["git", "-C", upstream, "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
receipt = Path("verification/rtdb/evidence/W1-1.9-logkeeper.md")
assert "rtdb/evidence/W1-1.9-logkeeper.md" in program
assert "Worktree changes: none" in receipt.read_text() and "Result: PASS" in receipt.read_text()
subprocess.run(["git", "merge-base", "--is-ancestor", "5ceeb53f44", "origin/main"], check=True)
assert "certificate cell and pool against the segment" in guide
print("Checked the sealed masking and writer scope citations and the landed root audit.")'` (.): exit 0

Result: PASS
