# W9 catalog-and-pack-retirement-guide

- SHA: `d9b14784eb637cb47d3630457fc6e89ef13dda41`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import json, subprocess
def source(name): return Path(name).read_text()
history = source("verification/results/2026-11-21.adoc")
for commit, model in [
    ("d9725442dd51360b52760375369b267734de9869", "verification/lean/CatalogRecovery.lean"),
    ("385264ff64c9c5f4bb5499f366c1cba296a2527d", "verification/tla/CheckpointTableManifest.tla"),
    ("d9eb3a115eab6b1817866bbaec4adcba59fccc93", "verification/lean/PackPublicationObservation.lean"),
]:
    subprocess.run(["git", "cat-file", "-e", commit + ":" + model], check=True)
    assert commit + "/" + model in history
for case, target in [
    ("CatalogRecovery", "verification/rtdb/RTDB/Repr/Catalog.lean"),
    ("PackPublicationObservation", "verification/rtdb/RTDB/Repr/Catalog/PublicationObservation.lean"),
]:
    cases = json.loads(source("verification/cases/lean-" + case + ".json"))
    assert target in cases["defaults"]["files"] and Path(target).is_file()
    assert target.removeprefix("verification/") + "[" in source("verification/README.adoc")
assert Path("verification/cases/tla-PackPublicationObservation.json").is_file()
print("Checked the three historical source pins and both maintained registered proof targets")'` (.): exit 0

Result: PASS
