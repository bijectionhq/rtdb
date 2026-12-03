# W9 trie-layout-guide-release

- SHA: `92d86bdbec595476f5cac2752c60a55cbd6f1f73`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 44.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-engine-proof-evidence.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-engine-proof-evidence.md").read_text()
ports = {
    "LeafRuns": ("verification/lean/LeafRuns.lean", "after_any_leaf_history_read_orders_every_occurrence"),
    "TrieSiblingOrder": ("verification/lean/TrieSiblingOrder.lean", "sibling_order_recovers_the_source_run"),
    "WirePaths": ("verification/lean/TrieWirePaths.lean", "serialized_selection_preserves_order_and_multiplicity"),
}
for module, (previous, law) in ports.items():
    path = f"verification/rtdb/RTDB/Repr/Layout/{module}.lean"
    assert f"](../../{path})" in guide and previous not in guide, module
    assert f"theorem {law}" in Path(path).read_text(), module
evidence = Path("verification/rtdb/evidence/W5-sketch-page-representation-landed.md").read_text()
assert "Worktree changes: none" in evidence and "Result: PASS" in evidence
for revision in ("568f84e532", "70160c2edd", "8e38f2e6b8"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("All three trie evidence links resolve to the maintained layout proofs.")'` (.): exit 0

Result: PASS
