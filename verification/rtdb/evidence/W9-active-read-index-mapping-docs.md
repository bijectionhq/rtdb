# W9 active-read-index-mapping-docs

- SHA: `d7b20e856f1836299a2d78b1b913f94230b86d5f`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 51.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import json
import subprocess

guide = Path("verification/PROGRAMME.md").read_text()
model = Path("verification/tla/ActiveLogletReadIndex.cfg").read_text()
invariants = next(line for line in model.splitlines() if line.startswith("INVARIANTS ")).split()[1:]
missing = [law for law in invariants if f"\u0060{law}\u0060" not in guide]
assert not missing, missing
cases = json.loads(Path("verification/cases/tla-ActiveLogletReadIndex.json").read_text())["cases"]
assert any(case["name"] == "tlc-read-index-surviving-quorum-progress" for case in cases)
assert {"NoStalledTailRead", "NoReaderStabilization", "NoExpiredUnknown"} <= {case.get("violation") for case in cases}
for source, theorem in (
    ("Read/Fresh.lean", "fresh_read_covers"),
    ("System/Execution.lean", "equal_applied_cuts_agree"),
    ("System/Execution/FeedHolds.lean", "live_suffix_root_bounds_trim"),
    ("Multi/Activation.lean", "successor_starts_exact"),
):
    proof = Path("verification/rtdb/RTDB") / source
    assert f"theorem {theorem}" in proof.read_text(), theorem
subprocess.run(["git", "merge-base", "--is-ancestor", "68aec27a3f", "HEAD"], check=True)
print(f"Mapped all {len(invariants)} active read-index invariants and preserved {len(cases)} registered routes.")'` (.): exit 0

Result: PASS
