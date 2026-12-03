# W9 history-root-retirement-docs

- SHA: `4d2228afc70ca897224cd27d972e70899c5eb14a`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 37.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guarantees = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
programme = Path("verification/PROGRAMME.md").read_text()
proof = Path("rust/crates/journal-logkeeper/src/proof.rs").read_text()
mirror = Path("rust/crates/db/src/multi.rs").read_text()
inclusion = Path("rust/crates/journal-logkeeper/evidence/masking-inclusion.md").read_text()
settlement = Path("verification/rtdb/evidence/W3-concurrent-publication-retirement-landed.md").read_text()
assert "Signed inclusion gate" in guarantees and "!leaf.commits(bytes, masking)" in proof
assert "flipped masking bit" in inclusion
assert "seated fallback" in programme and "return fresh.quorum_head().await" in mirror
assert "The policy retains the newest two objects" in programme
for receipt in (inclusion, settlement):
    assert "Worktree changes: none" in receipt and "Result: PASS" in receipt
for revision in ("b7c95b2edb57d2ce871e4f7cd973e1cb6ab46b9d", "f11cac153a6c26be84f25160d1a0270cf25f9955", "f0dec68f4b6a17af27abc8fc018a93588ac3d400", "3046cf60d404a17862c8071281907ac78362e63b"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Signed inclusion, retained-root and seated-mirror references resolve.")
'` (.): exit 0

Result: PASS
