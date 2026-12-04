# W9 ideal-format-50-witness-guide

- SHA: `4e391bfca1a2453843e894c19885c3d05b185086`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc dev/doc/rtdb-multi-writer-driven.md verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

cutover = "1bcb7de265a391b495d544d8f687b50c491df64c"
witness = "640c2d1bb7907cd967c54600fa06aafd58d61d29"
pin = "06678a901957e2f762e3f56547fe21ac05350863"
for rev in (cutover, witness):
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
upstream = Path.home() / "code/logkeeper"
subprocess.run(["git", "-C", upstream, "merge-base", "--is-ancestor", pin, "origin/main"], check=True)
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
writer = Path("dev/doc/rtdb-multi-writer-driven.md").read_text()
program = Path("verification/PROGRAMME.md").read_text()
for doc in (guide, writer, program):
    assert cutover in doc and "Format 50" in doc
assert witness in writer and "needs to take a fresh witness" in writer
assert pin in Path("rust/Cargo.lock").read_text()
assert "pub const FORMAT_VERSION: u32 = 50" in Path("rust/crates/format/src/format_floor.rs").read_text()
assert "domain_segment_keys" in Path("rust/crates/server/src/resources.rs").read_text()
assert not Path("rust/crates/db/src/db_log/epoch_keys.rs").exists()
fork = Path("rust/crates/db/src/multi/fork.rs").read_text()
assert "cap: self.parent.through" in fork
assert "fork-unchecked" in fork
assert "Ok(Outcome::Gone)" in Path("rust/crates/multi/src/cell/lifecycle.rs").read_text()
proof = subprocess.check_output(["git", "-C", upstream, "show", f"{pin}:history/src/proof.rs"], text=True)
for needle in ("logkeeper/proof/v13", "ProofError::HistoryWindow", "Ciphertext record as stored on keepers"):
    assert needle in proof
bounds = Path("verification/rtdb/RTDB/System/Assumptions/RecordedTime.lean").read_text()
assert "lo - skew ≤ (returned : Int)" in bounds and "keeper_witness_bounds_call_time" in bounds
print("Checked the runtime pin, segment keys, fork and loss source, keeper bounds and pinned inclusion proof.")'` (.): exit 0

Result: PASS
