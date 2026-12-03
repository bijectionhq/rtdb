# W9 committed-root-recovery-guide

- SHA: `14aa6dae1fbea24971906dc1d9de0477988b42cd`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 57.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
def source(name): return Path(name).read_text()
for sha in ["9b3da6e5b290109cb4a22605531caf2eefb61965", "f7f6db3f61e4c34b8a838ddae520b6c6b9b604ea", "0443d2eb8a80a58d3dd1d4e876e49c80af0b0cd6"]:
    subprocess.run(["git", "merge-base", "--is-ancestor", sha, "HEAD"], check=True)
base = "rust/crates/db/src/multi/"
restore = source(base + "restore.rs").split("pub async fn restore_cold", 1)[1]
assert restore.index("let at = next(through)?") < restore.index("let cold = self.cut_root") < restore.index("log.seal(db, head.version")
cut = source(base + "park.rs").split("async fn cut_root", 1)[1]
assert "put_root(&self.store" in cut
roots = source(base + "roots.rs").split("pub async fn newest_cold", 1)[1]
assert "max_by" in roots and "root_key(db, root.through())" in roots
seat = source(base + "seat.rs").split("pub async fn failover", 1)[1].split("pub async fn open_writer", 1)[0]
assert "newest_cold" in seat and "root.through() >= below" in seat and "(_, Some(root)) => break root.clone()" in seat
proof = source("verification/rtdb/RTDB/Reclaim/Refines/Multi.lean")
assert "publication_handoff_preserves_live_files" in proof and "unwitnessed_publication_cut_loses_file" in proof
receipt = source("verification/rtdb/evidence/W3-publication-handoff-landed.md")
assert "Worktree changes: none" in receipt and "Result: PASS" in receipt
print("Checked provisional Cold-root ordering, the failover selection branch and the landed walked-root proof")'` (.): exit 0

Result: PASS
