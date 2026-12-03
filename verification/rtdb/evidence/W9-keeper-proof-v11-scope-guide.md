# W9 keeper-proof-v11-scope-guide

- SHA: `b29bd8e5c17e00ccba06f622a3dc210f985b9eda`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 64.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
upstream = Path.home() / "code/logkeeper"
sources = {
    "166e34298bf2bb28300071963be117d0553c6613": "proofs anchor on the newest root",
    "71dd973f089039c9ea52abdb2b5629683397c2b8": "epoch keys are kept per cell",
    "b87a2f904c37d713f5c570756717265c8f25f840": "one L_KEY after the forget returns",
}
for rev, description in sources.items():
    assert rev in guide
    assert description in subprocess.check_output(["git", "-C", upstream, "show", "-s", "--format=%s", rev], text=True)
    subprocess.run(["git", "-C", upstream, "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
contract = subprocess.check_output(["git", "-C", upstream, "show", next(iter(sources)) + ":docs/endgame/CONTRACT.md"], text=True)
assert "database'"'"'s folded `read_floor`" in contract
assert "The parent'"'"'s current head is never" in contract
assert "first fork covering it" in contract
assert "Proof version 11" in guide and "folded read floor" in guide
lock = Path("rust/Cargo.lock").read_text()
assert "82749f98786dd659b2a463194e593b1642a8db1f" in lock
model = Path("verification/rtdb/RTDB/System/Default/History.lean").read_text().splitlines()
assert "using_raw_kafka_time_can_distinguish_scoped_receipts" in model[85]
assert "#L86[Raw receipt-time counterexample]" in guide
assert "from 20 to 21, while both scoped bases and logical times stay at 2" in guide
print("Checked the pinned adapter, the new keeper proof and scope contracts, and the Kafka counterexample source.")'` (.): exit 0

Result: PASS
