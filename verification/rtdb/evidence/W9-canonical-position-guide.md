# W9 canonical-position-guide

- SHA: `f7e85809f15c4b638e5c9402f62c59a855f1cf09`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-engine-proof-evidence.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import json
import re
from pathlib import Path
import subprocess

doc = Path("dev/doc/rtdb-engine-proof-evidence.md")
canonical = Path("verification/rtdb/RTDB/Log/MessagePosition.lean")
citation = re.search(r"\[Position theorems\]\(([^)]+)\)", doc.read_text())[1]
assert (doc.parent / citation).resolve() == canonical.resolve()
assert citation == "../../" + str(canonical)
assert "../../verification/lean/MessagePosition.lean" not in doc.read_text()

case = json.loads(Path("verification/cases/lean-MessagePosition.json").read_text())
assert case["defaults"]["files"] == case["defaults"]["args"] == [str(canonical)]
assert [entry["name"] for entry in case["cases"]] == [
    "lean-message-position-baseline",
    "lean-message-position-allow-sign-bit",
    "lean-message-position-short-epoch-spacing",
]
for entry in case["cases"]:
    for mutation in entry.get("mutations", []):
        assert mutation["file"] == str(canonical)
        assert canonical.read_text().count(mutation["find"]) == 1

receipt = Path("verification/rtdb/evidence/W1-position-path-landed.md").read_text()
revision = "050fa82e00cd49ee3ae98cf518e4416ff59ef7dc"
subprocess.run(["git", "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
assert revision in receipt and "Worktree changes: none" in receipt and "Result: PASS" in receipt
print("Direct canonical proof link, baseline, two controls and landed W1 evidence checked.")
'` (.): exit 0

Result: PASS
