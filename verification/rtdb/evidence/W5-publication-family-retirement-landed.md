# W5 publication-family-retirement-landed

- SHA: `2119214df4df69039ff3aa5e34d2bd2f1be91359`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import json
from pathlib import Path
import runpy
import sys
sys.path.insert(0, "verification")
runner = runpy.run_path("verification/run.py")
root = Path("verification")
profiles = {"CheckpointPackEvidence": 6, "PackPublicationObservation": 8, "PublicationTagIdentity": 5, "PublicationVersion": 7}
retired = {f"verification/tla/{name}.{extension}" for name in profiles for extension in ("cfg", "tla")}
listed = {row.split("\t")[0] for row in (root / "rtdb/inventory.tsv").read_text().splitlines() if row.endswith("\tretired")}
assert retired <= listed and all(not Path(path).exists() for path in retired)
registered = {case["name"]: case for case in runner["registered_cases"]()}
assert all(retired.isdisjoint(runner["case_inputs"](case)) for case in registered.values())
original = set((root / "cases/original-list.txt").read_text().splitlines())
for model, count in profiles.items():
    manifest = json.loads((root / f"cases/tla-{model}.json").read_text())
    assert len(manifest["cases"]) == count
    for case in manifest["cases"]:
        name = case["name"]
        mounted = registered[name]
        assert name in original and mounted["source"] == "verification/tla/RTDBCompaction.tla"
        assert all(Path(path).is_file() for path in runner["case_inputs"](mounted))
    print(f"{model}: all {count} original TLC cases resolve to maintained inputs")'` (.): exit 0

Result: PASS
