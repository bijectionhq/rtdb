# W9 archived-symbolic-publication-routes

- SHA: `a2bf99f6b8f6629bcd0938cb7422dd048145db9b`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_inventory.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import json
from pathlib import Path
import subprocess

models = {
    "CheckpointPackEvidence": ("76717cebaa", "f7fc0f2eb8", 6),
    "PackPublicationObservation": ("e348272fab", "2119214df4", 8),
    "PublicationVersion": ("f564f281e6", "48137ee6a3", 7),
}
removed = set()
results = Path("verification/results/2026-11-21.adoc").read_text()
for model, (port, retirement, retained) in models.items():
    subprocess.run(["git", "merge-base", "--is-ancestor", retirement, "origin/main"], check=True)
    assert not Path(f"verification/tla/{model}.tla").exists()
    manifest = f"verification/cases/tla-{model}.json"
    archived_rev = subprocess.check_output(["git", "rev-parse", f"{port}^"], text=True).strip()
    archived = json.loads(subprocess.check_output(["git", "show", f"{archived_rev}:{manifest}"], text=True))
    current = json.loads(Path(manifest).read_text())
    old_tlc = {case["name"] for case in archived["cases"] if case.get("tool", archived["defaults"]["tool"]) == "tlc"}
    current_tlc = {case["name"] for case in current["cases"] if case.get("tool", current["defaults"]["tool"]) == "tlc"}
    assert len(current_tlc) == retained and current_tlc == old_tlc
    removed.update(case["name"] for case in archived["cases"] if case["name"] not in old_tlc)
    assert f"/blob/{archived_rev}/{manifest}" in results
path = "verification/cases/original-list.txt"
prior = set(subprocess.check_output(["git", "show", f"a2bf99f6b8^:{path}"], text=True).splitlines())
current = set(Path(path).read_text().splitlines())
assert len(removed) == 8 and prior - current == removed and current <= prior
receipt = Path("verification/rtdb/evidence/W5-publication-family-retirement-landed.md").read_text()
assert "Worktree changes: none" in receipt and "Result: PASS" in receipt
print("Checked eight disabled routes against the archived manifests and retained all 21 maintained TLC cases.")'` (.): exit 1

Result: FAIL — command exited 1
