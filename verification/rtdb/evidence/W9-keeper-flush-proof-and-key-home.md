# W9 keeper-flush-proof-and-key-home

- SHA: `da681272f0f8386b2deafccdba76bde5be886348`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 64.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
upstream = Path.home() / "code/logkeeper"
sources = {
    "dfcb56092b3a060c95759a66de982077270cb734": "durable seals sign under their own context",
    "9725cb3af69719a8c9b342e47ae5941944425fec": "proofs continue below checkpoints",
    "182ff4f5b28f64be591b980c95967235e13de0c7": "keepers take epoch keys from the key home",
}
for revision, description in sources.items():
    assert revision in guide
    assert description in subprocess.check_output(["git", "-C", upstream, "show", "-s", "--format=%s", revision], text=True)
    subprocess.run(["git", "-C", upstream, "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
assert "supply the retained roots and floor to the verifier" in guide
assert "The release gate has to preserve the same key identity" in guide
print("Verified upstream durable seals, inherited proof bases and key-home obligations against the guide.")'` (.): exit 0

Result: PASS
