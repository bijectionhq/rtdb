# W9 pin-and-release-evidence-guide

- SHA: `0ae8b9fbe7f48760f581b5bc9ab2abca6aef853f`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 81.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import re, subprocess
src = lambda path: Path(path).read_text()
def revision(name):
    record = src(f"verification/rtdb/evidence/{name}.md")
    assert "Worktree changes: none" in record
    return re.search(r"^- SHA: `([a-f0-9]+)`", record, re.M)[1]
def main_contains(commit):
    return subprocess.run(["git", "merge-base", "--is-ancestor", commit, "origin/main"], check=False).returncode == 0
assert main_contains(revision("W6-WF3-released-adapter"))
assert not main_contains(revision("W7-cold-hold-controls"))
design = src("verification/kernel/6-erasure.md")
assert "history pins" in design and "fork-basis pin" in design
assert "ErasureAuthority::Descendant" in src("rust/crates/storage/src/reclaim/key_ledger.rs")
assert "mark_destroy_refused" in src("rust/crates/db/src/multi/key_reclaim.rs")
assert "mine: self.holds(epoch)" in src("rust/crates/journal-logkeeper/src/lib.rs")
print("Checked release evidence ancestry, cold-view preview provenance, pin scope and disposed-ancestor authority")'` (.): exit 0

Result: PASS
