# W9 post-r4-owned-model-inputs

- SHA: `beb31f4c420ed683d144bde2fbb50d36ec95ec4e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import json
import re
import sys
from pathlib import Path

sys.path.insert(0, "verification/rtdb")
from check_inventory import ROOT, inventory
from run_area import area_inputs, manifests

rows = inventory()
available = manifests()
owned = {
    area for (path, area), row in rows.items()
    if area in available and row["owner"] == "r-w9-retire-docs" and row["state"] == "active"
}
active = {
    (path, area) for (path, area), row in rows.items()
    if row["owner"] == "r-w9-retire-docs" and row["state"] == "active"
}
issues = []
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
for path, area in sorted(active):
    if not Path(path).is_file():
        issues.append(f"missing active W9 input {path} ({area})")
if issues:
    raise SystemExit("\n".join(issues))
print(f"{len(active)} active W9 inputs, {len(owned)} reachable Verus areas, {checked} exact mutation anchors.")
'` (.): exit 0

Result: PASS
