# W9 delegated-scan-replacement-cases

- SHA: `6e7cc759f8eb9898e6f805772c0894de8a4d9753`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_inventory.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import csv
import json
from pathlib import Path
import runpy
import sys
import subprocess

expected_sha = "36075da06e18fcd0b1634caa2684fa763f16f25e"
archive = json.loads(subprocess.check_output(
    ["git", "show", "f96cc70e5b^:verification/cases/tla-DelegatedScan.json"], text=True
))
old_cases = {case["name"] for case in archive["cases"]}
assert len(old_cases) == 7
original = Path("verification/cases/original-list.txt").read_text().splitlines()
assert {line.split()[1] for line in original if line.startswith("# tlc-delegated-scan")} == old_cases
sys.path.insert(0, str(Path("verification").resolve()))
runner = runpy.run_path("verification/run.py")
registered = {case["name"]: case for case in runner["registered_cases"]()}
assert old_cases.isdisjoint(registered)
new_cases = {
    "lean-delegated-scan-baseline",
    "lean-delegated-scan-allow-later-head",
    "lean-delegated-scan-accept-private-overlay",
    "lean-delegated-scan-erase-witness-without-advance",
    "tlc-rtdb-reclaim-reader-install-loses-hold",
    "tlc-rtdb-reclaim-reader-close-loses-hold",
    "tlc-rtdb-reclaim-authority-old-deletion-witness",
}
for name in sorted(new_cases):
    assert all(Path(path).is_file() for path in runner["case_inputs"](registered[name])), name
with Path("verification/rtdb/inventory.tsv").open() as f:
    rows = {row["path"]: row for row in csv.DictReader(f, delimiter="\t")}
for name in ("verification/tla/DelegatedScan.tla", "verification/tla/DelegatedScan.cfg"):
    assert rows[name]["state"] == "retired" and not Path(name).exists()
    assert "76f019a57e" in rows[name]["target"]
evidence_dir = Path("verification/rtdb/evidence")
native = (evidence_dir / "W9-delegated-scan-published-schema-landed.md").read_text()
assert expected_sha in native and "Tests passed: 4" in native
lean = (evidence_dir / "W4-query-delegated-scan-landed.md").read_text()
assert "RTDB.Query.All" in lean
reader = (evidence_dir / "W3-reader-authority-landed.md").read_text()
for evidence in (native, lean, reader):
    assert "Worktree changes: none" in evidence and "Result: PASS" in evidence
assert "Invariant OldGenerationRetainedAfterDrain is violated" in reader
assert reader.count("Invariant RetainsAdmittedIO is violated") == 2
for rev in ("f8f8cb2db7", "76f019a57e", "c57962767b", expected_sha):
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
print("Seven archived case names, seven maintained routes, two retirement rows and three passing receipts checked.")'` (.): exit 0

Result: PASS
