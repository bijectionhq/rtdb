# W9 restore-lineage-key-docs

- SHA: `e05089bbc72a79e66bdc54e1dcb9d1ba25f21ac3`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 40.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guarantees = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
programme = Path("verification/PROGRAMME.md").read_text()
cutover = Path("dev/doc/control-plane-cutover.md").read_text()
held = Path("verification/rtdb/evidence/W7-held-cut-proof-landed.md").read_text()
contract = Path("rust/proto/rtdb.adapter.v1.proto").read_text()
delivery = Path("rust/crates/adapter/src/flight.rs").read_text()
assert "### Draft 4, phase 3: the control plane on the head register" in cutover
assert "cap ≤ after < marker" in guarantees and "marker ≤ through" in programme
assert "optional uint64 cap = 1;" in contract and "optional uint64 at = 2;" in contract
assert "request.through.is_some_and(|through| at > through)" in delivery
assert "with no row data" in programme and "production backend still needs" in programme
assert "held_view_exact_before_deadline" in guarantees
assert "Worktree changes: none" in held and "Result: PASS" in held
for revision in (
    "6ff20dae6c55dcfbdcba29f086513cc91fdc8151",
    "5bd47a1bdd2bea42a6476fdf2d99f1683e4aaaf1",
    "e20fc67a403e1d12cf322a09ceb676feffa96234",
    "455bd8de8cf638505013a1524d3c359bcb5887b1",
    "71cca2fd436ce4312d2cef91044c489779df6353",
):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Restore transport bounds, held-cut evidence, history administration and five landed source revisions resolve.")
'` (.): exit 0

Result: PASS
