# W9 keeper-proof-and-sketch-docs

- SHA: `9248a57bb34403386eaffd57f7f515f09aa06423`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 66.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc verification/PROGRAMME.md verification/redesign/R7-eraser.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guarantees = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
programme = Path("verification/PROGRAMME.md").read_text()
eraser = Path("verification/redesign/R7-eraser.md").read_text()
for revision in ("c51d4f1b228972960cab7090677fe4807866ffe0", "e78fef07c3f6cb9c83cfec194ce00d218b0528b4", "a3792c17e31e0d7cc783024a1a41ebc80e06e6dd"):
    assert revision in guarantees
    subprocess.run(["git", "-C", str(Path.home() / "code/logkeeper"), "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
assert "b5dbe9e66893d5489468e903797faad8d788562f" in programme
assert "RTDB'"'"'s pinned adapter still needs that contract" in guarantees
assert "The root commits to the sealed bytes of the sketch page." in eraser
assert "digest: stored.sha256" in Path("rust/crates/index/src/catalog/pages.rs").read_text()
subprocess.run(["git", "merge-base", "--is-ancestor", "debb014bbb", "HEAD"], check=True)
print("The guides distinguish landed sealed sketch commitments, the upstream keeper contract and pending RTDB adoption.")'` (.): exit 0

Result: PASS
