# W9 multi-writer-cutover-guide

- SHA: `918ae0d5a7cab89758a7045b682373f74b2da87d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-multi-writer-driven.md verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import re
import subprocess

writer = Path("dev/doc/rtdb-multi-writer-driven.md")
rollout = writer.read_text().split("## Kernel rollout\n", 1)[1].split("## 0. Original adoption decisions", 1)[0]
for path in re.findall(r"\]\(([^):#]+)\)", rollout):
    assert (writer.parent / path).is_file(), path
assert "Quiet{q_W}" not in rollout and "head register" in rollout
source = {
    "rust/crates/multi/src/cell/lifecycle.rs": ["self.own.seal(db_id(db), current.version", "current.version == handed"],
    "rust/crates/db/src/multi/adapter_submit.rs": ["let cut = self.head().cut()", "self.seat = Seating::HandedOff"],
    "rust/crates/db/src/multi/park.rs": ["let (end, chain) = fenced_end", "self.root_at(tenure, end)"],
    "rust/crates/db/src/multi/seat.rs": ["RootBasis::Fork", "parent_roots().remember_root"],
    "rust/crates/db/src/multi/parent_roots.rs": ["root_digest(&bytes) != prev.root", "log.head(db)"],
}
for filename, anchors in source.items():
    text = Path(filename).read_text()
    for anchor in anchors:
        assert anchor in text, (filename, anchor)
for revision in ("66a5e8af4a", "49090b8ec8", "b22c77467d", "0157df26fb"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("The current writer guide points to the versioned seal, departing writer, exact park and named fork basis.")'` (.): exit 0

Result: PASS
