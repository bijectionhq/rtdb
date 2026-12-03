# W9 checkpoint-table-manifest-live-guide

- SHA: `50b08d59c14452539e0a971a55d7e85b68826d54`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 46.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/README.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import json
import subprocess

guide = Path("verification/README.adoc").read_text()
cases = json.loads(Path("verification/cases/tla-CheckpointTableManifest.json").read_text())["cases"]
assert "tla/CheckpointTableManifest.tla" not in guide
assert "tla/RTDBReclaim-recovery.cfg" in guide
assert "rtdb/evidence/W5-checkpoint-composed-cases-landed.md" in guide
assert len(cases) == 4
assert {"AdvertisedRootsReadable", "NoReplacementOpenAfterCollection"} <= {case.get("violation") for case in cases}
assert any("acceptance_preserves_each_bound_table" in case.get("expect", {}).get("failed_theorems", []) for case in cases)
subprocess.run(["git", "merge-base", "--is-ancestor", "6a4ac56007", "HEAD"], check=True)
subprocess.run(["git", "cat-file", "-e", "385264ff64c9c5f4bb5499f366c1cba296a2527d:verification/tla/CheckpointTableManifest.tla"], check=True)
print("The live guide points to four composed cases, with the original model pinned in the historical results.")'` (.): exit 0

Result: PASS
