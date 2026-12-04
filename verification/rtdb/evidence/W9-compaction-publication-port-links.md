# W9 compaction-publication-port-links

- SHA: `44fa2c7e34f7bc869e83cff42819f7f863675e72`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-formal-verification-design.adoc verification/README.adoc verification/redesign/R5-recovery-roots.md verification/results/2026-11-21.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import json
from pathlib import Path
import subprocess

root = Path("verification")
readme = (root / "README.adoc").read_text()
design = Path("dev/doc/rtdb-formal-verification-design.adoc").read_text()
redesign = (root / "redesign/R5-recovery-roots.md").read_text()
results = (root / "results/2026-11-21.adoc").read_text()
families = {
    "CheckpointPackEvidence": (6, "W5-checkpoint-pack-port-landed.md", "RTDBCompactionPackEvidenceHeld.cfg", readme, "949e4e6552"),
    "PackPublicationObservation": (8, "W5-pack-binding-port-landed.md", "RTDBCompactionPackBinding.cfg", readme, "d9eb3a115e"),
    "PublicationVersion": (7, "W5-publication-version-port-landed.md", "RTDBCompactionPublicationVersion.cfg", design, "4e53c43e21"),
    "PublicationTagIdentity": (5, "W5-publication-tag-port-landed.md", "RTDBCompactionTagIdentity.cfg", redesign, None),
}
for name, (count, receipt, config, doc, archive) in families.items():
    manifest = json.loads((root / "cases" / f"tla-{name}.json").read_text())
    assert len(manifest["cases"]) == count, name
    for case in manifest["cases"]:
        fields = {**manifest["defaults"], **case}
        assert fields["tool"] == "tlc" and fields["source"] == "verification/tla/RTDBCompaction.tla", name
        assert Path(fields["config"]).is_file(), fields["config"]
    assert config in doc and receipt in doc and f"/{name}.tla[" not in doc and f"/{name}.tla)" not in doc
    evidence = (root / "rtdb/evidence" / receipt).read_text()
    assert "Worktree changes: none" in evidence and "Result: PASS" in evidence
    tested = evidence.split("SHA: `", 1)[1].split("`", 1)[0]
    subprocess.run(["git", "merge-base", "--is-ancestor", tested, "origin/main"], check=True)
    if archive:
        path = f"verification/tla/{name}.tla"
        digests = subprocess.check_output(["git", "rev-parse", f"HEAD:{path}", f"{archive}:{path}"], text=True).splitlines()
        assert len(set(digests)) == 1
        exact = subprocess.check_output(["git", "rev-parse", archive], text=True).strip()
        assert f"/blob/{exact}/{path}" in results
assert "RTDBCompactionTagIdentityAtomic.cfg" in redesign
print("Checked four maintained model families, 26 re-registered cases, four clean receipts and three byte-identical archive links.")'` (.): exit 0

Result: PASS
