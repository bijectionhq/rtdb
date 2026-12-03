# W9 typed-replay-control-crosswalk

- SHA: `c8278247e7f6c352a0d52fc73b68077aadd5b64d`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import json
import subprocess

archive = "f24e2f64f826e3ff2779851684c585771eff11a6"
source = "verification/cases/lean-ReplayClosure.json"
program = Path("verification/PROGRAMME.md").read_text()
assert f"/blob/{archive}/{source}" in program
cases = json.loads(subprocess.check_output(["git", "show", f"{archive}:{source}"], text=True))["cases"]
assert {case["name"] for case in cases} == {
    "lean-typed-replay-closure-baseline",
    "lean-typed-replay-closure-retain-expired-receipt-tries",
    "lean-typed-replay-closure-skip-first-checkpointless-block",
}
assert cases[0]["expect"]["axiom_reports"] == 19
assert "expiring_receipt_garbage_l0_is_outside_the_checkpoint" in cases[1]["expect"]["failed_theorems"]
assert "a_suffix_without_a_checkpoint_can_adopt_block_zero" in cases[2]["expect"]["failed_theorems"]
assert "theorem first_covered_position" in Path("verification/rtdb/RTDB/Recovery/Cover.lean").read_text()
assert "theorem expired_status_is_unknown" in Path("verification/rtdb/RTDB/Core/Resolve.lean").read_text()
assert "release controls still need" in program
print("Checked the three archived cases and both maintained law citations.")'` (.): exit 0

Result: PASS
