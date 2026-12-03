# W9 restore-identity-and-publication-guide

- SHA: `b24b77c96e023b1e23e80573e84ba4588dd9e904`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 73.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
def read(name): return Path(name).read_text()
for sha in ["509893ef86", "bae5a911c3", "f0dec68f4b6a17af27abc8fc018a93588ac3d400"]:
    subprocess.run(["git", "merge-base", "--is-ancestor", sha, "HEAD"], check=True)
restore = read("rust/crates/db/src/multi/restore.rs").split("pub async fn restore_cold", 1)[1].split("pub fn last_restored", 1)[0]
assert "let at = next(through)?" in restore and "cut_root(tenure, at, chain, at)" in restore and "log.seal(db, head.version, cold.next())" in restore and "append_group" not in restore
collection = read("rust/crates/db/src/domain/collection.rs")
assert "roots().await?" in collection.split("async fn catch_up(&mut self)", 1)[1]
assert "self.storage.unrooted().await?" in collection and "super::unrooted::settle" in collection and "current_roots(store)" in collection.split("async fn unrooted(&self)", 1)[1]
fresh = read("rust/crates/db/src/multi/fresh.rs")
assert "Head::End { .. } => return Err(Anomaly::gone" in fresh
probe = read("rust/crates/db/src/multi.rs").split("impl ExactQuorumHeadProbe {", 1)[1].split("pub struct QuorumHead", 1)[0]
assert "fresh.quorum_head().await" in probe and "head.ended" not in probe
mask = read("rust/crates/journal-logkeeper/evidence/masking-inclusion.md")
assert "Worktree changes: none" in mask and "Tests passed: 4" in mask and "a flipped masking bit" in mask
coordinates = read("dev/doc/structural-redesign.adoc")
assert "preceding system time plus one microsecond" in coordinates and "|Successor smoothing" not in coordinates
print("Checked restore sealing and coordinates, collector snapshots, probe variants, signed masking evidence and automatic time")'` (.): exit 0

Result: PASS
