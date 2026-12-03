# W9 hosted-replay-provider-census-release

- SHA: `53ba0523a3843338f297917be8228ed68925fdf1`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 75.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import csv, json, subprocess
def read(name): return Path(name).read_text()
proof = Path("verification/verus/hosted_replay_custody")
assert "read_drain_decision" not in (proof / "proof.rs").read_text() + (proof / "area.json").read_text()
area = json.loads((proof / "area.json").read_text())
assert len(area["required_functions"]) == 4 and len(area["controls"]) == 6
with Path("verification/rtdb/inventory.tsv").open() as table:
    rows = list(csv.DictReader(table, delimiter=chr(9)))
assert next(row for row in rows if row["path"].endswith("/read_drain_decision.rs"))["state"] == "retired"
assert "blocks_trim(hold.from" in read("rust/crates/db/src/multi/hold.rs")
evidence = read("verification/rtdb/evidence/W3-recovery-handoff-integrated-landed.md")
for phrase in ["Worktree changes: none", "ProviderRetainsClaim is violated", "NeverDrainsCancelledRead is violated", "Result: PASS"]:
    assert phrase in evidence
subprocess.run(["git", "merge-base", "--is-ancestor", "52719e64597e71d9d9561a48974fe1ce8928ad50", "HEAD"], check=True)
assert "theorem drop_local_waits_for_drain" in read("verification/rtdb/RTDB/Reclaim/Process.lean")
print("Checked rooted lifetime evidence, cleared census mount and retained replay decision coverage")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w9-retire-docs/verification/rtdb/run_area.py hosted_replay_custody` (.): exit 0

Result: PASS
