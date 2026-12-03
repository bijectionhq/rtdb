# W9 key-expiry-and-lineage-guide

- SHA: `c48c44d0802544cc0d4db4eef1ea6de660f96957`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 65.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
sources = {
    "f9b9073a82643bfaa3592f39d29269d8eebd622c": "store confined to its fork family",
    "590b60a9a839cc5815c637ffa7085652b2e49e00": "carry the declared-loss link in the lineage manifests",
}
for rev, description in sources.items():
    assert rev in guide
    assert description in subprocess.check_output(["git", "show", "-s", "--format=%s", rev], text=True)
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
lease = Path("verification/rtdb/RTDB/System/Assumptions/KeyLease.lean").read_text()
assert "epoch_key_lease_expires_after_forget" in lease
assert 30_030_031 * 999_000 < 30_000_001 * 1_000_000 <= 30_030_032 * 999_000
assert "30,030,032 microseconds" in guide and "checking the lease at each use" in guide
assert "name/<pool>/<name>" in Path("rust/crates/directory/src/registers.rs").read_text()
assert "ResidenceReadsOnlyItsForkFamily" in Path("allium/rtdb-multi.allium").read_text()
assert "born_as: ForkBirth?" in Path("dev/doc/gc.allium").read_text()
assert "a_loss_successor_carries_its_marker_and_a_loss_link_that_outlives_its_birth_root" in Path("rust/crates/db/src/multi/tests/seated.rs").read_text()
print("Checked the lease boundary calculation, pool name source, and the two lineage contract changes.")'` (.): exit 0

Result: PASS
