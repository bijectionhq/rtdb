# W9 retained-recovery-floor-guide-landed

- SHA: `4b179e2c98308844393e9fa485ffd4f93a73d203`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 57.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

w1 = Path("verification/rtdb/evidence/W1-position-retirement-landed.md").read_text()
w2 = Path("verification/rtdb/evidence/W2-local-retained-base-landed.md").read_text()
for receipt, revision in (
    (w1, "ff1189b7a67c7d7b3a0b774032c7f24fd94c4ea9"),
    (w2, "c30746b1dce6d478992f0f17ff364c5902b28da0"),
):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
    assert revision in receipt and "Worktree changes: none" in receipt and "Result: PASS" in receipt
assert "Tests passed: 9" in w2 and "Tests passed: 4" in w2

revision = "bf1254122f72d466f7f0bfb9e514280403e2ea3a"
source = subprocess.check_output(
    ["git", "show", f"{revision}:rust/crates/replication/src/open.rs"], text=True
)
open_from_root = source.split("pub async fn open_from_root(", 1)[1]
assert open_from_root.index("if through < retained_through") < open_from_root.index("BoundedCatalog::install")
assert "recovery_open_rejects_a_root_below_the_retained_prefix" in source
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert revision in guide and "W2-local-retained-base-landed.md" in guide
assert not Path("verification/lean/MessagePosition.lean").exists()
print("Checked the pre-install floor refusal and clean W1 retirement and Local reopen evidence.")
'` (.): exit 0

Result: PASS
