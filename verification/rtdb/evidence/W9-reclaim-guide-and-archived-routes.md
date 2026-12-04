# W9 reclaim-guide-and-archived-routes

- SHA: `421409ba4aac99bd76ddb3f0d840c761588f9eb9`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_inventory.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import csv
import json
from pathlib import Path
import subprocess

root = Path("verification")
docs = [
    root / "README.adoc",
    root / "redesign/R4-residence-ledger.md",
    root / "redesign/R5-recovery-roots.md",
    root / "redesign/R5-offloaded-reclamation.md",
    root / "results/2026-11-21.adoc",
    Path("dev/doc/rtdb-formal-verification-design.adoc"),
]
guides = "\n".join(path.read_text() for path in docs)
profiles = (
    "replica-reader", "reference-manifest", "offloaded-replica",
    "replica-archive", "reset-retirement", "retained-release-receipt",
    "shared-reference-revision", "unversioned-retirement",
)
for profile in profiles:
    config = f"RTDBReclaim-{profile}.cfg"
    assert config in guides and (root / "tla" / config).is_file()
assert "RTDB/Reclaim/RetirementCertificate.lean" in guides
assert "RTDB/Reclaim/ReferenceRevision.lean" in guides
for path, history in (
    ("tla/SharedReferenceRevision.tla", "555fe7ec62"),
    ("lean/SharedReferenceRevision.lean", "555fe7ec62"),
    ("lean/RetirementCertificate.lean", "7174d32951"),
    ("lean/RetirementIdentity.lean", "29a5e51da2"),
):
    commit = subprocess.check_output(["git", "rev-parse", history], text=True).strip()
    assert f"/blob/{commit}/verification/{path}" in guides
    hashes = subprocess.check_output(["git", "rev-parse", f"HEAD:verification/{path}", f"{commit}:verification/{path}"], text=True).splitlines()
    assert len(set(hashes)) == 1
for name in ("replica-reference-models", "reset-receipt-fragment", "provider-copy-models-controls"):
    receipt = (root / "rtdb/evidence" / f"W3-{name}-landed.md").read_text()
    assert "Worktree changes: none" in receipt and "Result: PASS" in receipt
    tested = receipt.split("SHA: `", 1)[1].split("`", 1)[0]
    subprocess.run(["git", "merge-base", "--is-ancestor", tested, "origin/main"], check=True)
original = "verification/cases/original-list.txt"
old_list = set(subprocess.check_output(["git", "show", f"421409ba4a^:{original}"], text=True).splitlines())
now_list = set(Path(original).read_text().splitlines())
dropped = old_list - now_list
assert len(dropped) == 27 and now_list <= old_list
baseline = "6577743789"
paths = subprocess.check_output(["git", "ls-tree", "-r", "--name-only", baseline, "verification/cases"], text=True).splitlines()
routes = {}
for path in paths:
    if path.endswith(".json") and not path.endswith("schema.json"):
        manifest = json.loads(subprocess.check_output(["git", "show", f"{baseline}:{path}"], text=True))
        for case in manifest.get("cases", []):
            if case["name"] in dropped:
                routes[case["name"]] = manifest.get("defaults", {}) | case
assert set(routes) == dropped
with (root / "rtdb/inventory.tsv").open() as f:
    inventory = {row["path"]: row["state"] for row in csv.DictReader(f, delimiter="\t")}
live = set()
for path in (root / "cases").glob("*.json"):
    live.update(case["name"] for case in json.loads(path.read_text()).get("cases", []))
for name, route in routes.items():
    assert route["tool"] != "tlc" and name not in live
    assert all(not Path(route[k]).exists() and inventory[route[k]] == "retired" for k in ("source", "config"))
print("Checked eight maintained Reclaim configurations, four archived proof sources and 27 disabled routes with retired inputs.")'` (.): exit 0

Result: PASS
