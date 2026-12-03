# W9 checked-roots-and-owned-inventory

- SHA: `36b7277aef2f7f0e66468bb630c6d3a4e6342cf2`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

collection = Path("rust/crates/db/src/domain/collection.rs").read_text()
assert all(name in collection for name in ("retirements::seals", "retirements::write_intent", "finish_intents"))
assert "fresh_successors" in Path("rust/crates/db/src/domain/erasure.rs").read_text()
programme = Path("verification/PROGRAMME.md").read_text()
assert "RootBasis::Reroot" in programme
assert "slow deleting pass is still active" in programme
for revision in ("868510665a", "7e40783771", "7fd0c27590", "74b8163a8d"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
logkeeper = Path.home() / "code/logkeeper"
subprocess.run(["git", "-C", str(logkeeper), "cat-file", "-e", "a8d54b0587afaf578fd33f26b66a8ccf0fb085da:docs/endgame/CONTRACT.md"], check=True)
print("Cold-root references, retirement inputs and sweep intent source resolve.")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import json
import re
import sys
from pathlib import Path

sys.path.insert(0, "verification/rtdb")
from check_inventory import ROOT, inventory
from run_area import area_inputs, manifests

rows = inventory()
available = manifests()
active = {(path, area) for (path, area), row in rows.items() if row["owner"] == "r-w9-retire-docs" and row["state"] == "active"}
owned = {area for _, area in active if area in available}
issues = [f"missing active W9 input {path} ({area})" for path, area in sorted(active) if not Path(path).is_file()]
checked = 0
for area in sorted(owned):
    manifest = available[area]
    inputs = {path.relative_to(ROOT) for path in area_inputs(manifest)}
    config = json.loads(manifest.read_text())
    for name, file in config.get("required_functions", {}).items():
        leaf = name.rsplit("::", 1)[-1]
        if Path(file) not in inputs or not re.search(r"\bfn\s+" + re.escape(leaf) + r"\b", Path(file).read_text()):
            issues.append(f"{area}: missing {name} in {file}")
    for name, control in config["controls"].items():
        changed = {}
        for mutation in control["mutate"]:
            path = Path(mutation["file"])
            before = changed.get(path, path.read_text())
            occurrences = before.count(mutation["find"])
            if path not in inputs or occurrences != 1:
                issues.append(f"{area}/{name}: {path}, {occurrences} matching anchors")
            changed[path] = before.replace(mutation["find"], mutation["replace"], 1)
            checked += 1
if issues:
    raise SystemExit("\n".join(issues))
print(f"{len(active)} active W9 inputs, {len(owned)} reachable Verus areas, {checked} exact mutation anchors.")'` (.): exit 0

Result: PASS

The scoped census found 290 active W9 inputs and 21 reachable Verus areas, with 143 exact mutation anchors.
It checked named source paths and anchor application without running solvers.
The guide checks verify landed source references and leave runtime qualification to the corresponding owner gates.
