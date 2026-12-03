# W9 fork-coordinate-guide

- SHA: `dfca4ae843da40410ccbcc0558840f01c378e197`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 45.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-multi-writer-driven.md verification/PROGRAMME.md dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

sources = {
    "rust/crates/db/src/multi/fork.rs": ("TODO(lk-fork-durable)", "RootBasis::Fork", "parent.remember(self).await?"),
    "rust/crates/db/src/multi/roots.rs": ("TODO(lk-fork-cap)", "log_through"),
    "rust/crates/db/src/replay.rs": ("fork.at.checked_sub(fork.log_through.0)", "position.checked_sub(self.offset)"),
    "rust/crates/db/src/multi/adapter_submit.rs": ("state.coordinates.lsn(position)?", "stored_frame_digest(&bytes)"),
}
for filename, anchors in sources.items():
    text = Path(filename).read_text()
    assert all(anchor in text for anchor in anchors), filename
guides = {
    "dev/doc/rtdb-multi-writer-driven.md": "An awake parent can supply a newer retained root",
    "dev/doc/rtdb-kernel-guarantees.adoc": "the mapping from the child'"'"'s application positions to keeper positions",
    "verification/PROGRAMME.md": "the inherited application root ends at 20",
}
for filename, text in guides.items():
    assert text in Path(filename).read_text(), filename
subprocess.run(["git", "merge-base", "--is-ancestor", "829cb8554f", "HEAD"], check=True)
print("The fork guide records the two roots, the coordinate mapping and the open cap and original-frame binding.")'` (.): exit 0

Result: PASS
