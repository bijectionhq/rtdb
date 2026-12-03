# W9 compaction-group-archive-docs

- SHA: `b4309ea2603b3d2d664a81b9737aa432505a3399`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 53.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import json
import subprocess

tla = "verification/tla/CompactionGroup.tla"
archive = "fed43da745827ae58770393e6edcb683a403b862"
doc = Path("verification/results/2026-11-21.adoc").read_text()
assert f"blob/{archive}/{tla}" in doc
assert "link:../tla/CompactionGroup.tla" not in doc
subprocess.run(["git", "cat-file", "-e", f"{archive}:{tla}"], check=True)
group = json.loads(Path("verification/cases/tla-CompactionGroup.json").read_text())
assert group["defaults"]["source"] == "verification/tla/RTDBCompaction.tla"
assert "OnlyParentsCaptured" in {case.get("violation") for case in group["cases"]}
subprocess.run(["git", "merge-base", "--is-ancestor", "045cf18a20", "HEAD"], check=True)
print("The historical model and the independently checked group cases both resolve.")'` (.): exit 0

Result: PASS
