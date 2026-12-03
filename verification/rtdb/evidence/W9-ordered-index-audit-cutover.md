# W9 ordered-index-audit-cutover

- SHA: `f848ba07f37ed6ead2cead8cce7b07ea348862b0`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 43.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import re, subprocess; old = subprocess.check_output(["git", "show", "f848ba07f3^:verification/ordered-index/Axioms.lean"], text=True); names = re.findall(r"^#print axioms RTDB\.OrderedIndex\.(\w+)$", old, re.M); guide = Path("verification/ordered-index/README.md").read_text(); groups = [(Path("verification/ordered-index") / link, re.findall(r"`(\w+)`", row)) for link, row in re.findall(r"^\| \[[^]]+\]\((\.\./rtdb/RTDB/[^)]+)\) \| (.+) \|$", guide, re.M)]; assert len(groups) == 7; assert len(names) == len(set(names)) == 23 and sorted(names) == sorted(name for _, group in groups for name in group); assert all(re.search(rf"^theorem {name}\b", path.read_text(), re.M) for path, group in groups for name in group); assert not Path("verification/ordered-index/Axioms.lean").exists(); inventory = Path("verification/rtdb/inventory.tsv").read_text().splitlines(); assert [line.split("\t")[-1] for line in inventory if line.startswith("verification/ordered-index/Axioms.lean\t")] == ["retired"]; print("Verified 23 mapped declarations, seven modules and the auditor tombstone")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Recovery.OrderedTemporal RTDB.Recovery.OrderedIndex RTDB.Reclaim.PageReach RTDB.Repr.Layout.Buckets RTDB.Repr.Layout.OrderedRead RTDB.Repr.Layout.SeekRange RTDB.Repr.Layout.DistinctPage` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w9-retire-docs/verification/rtdb/audit_axioms.py --module RTDB.Recovery.OrderedTemporal --module RTDB.Recovery.OrderedIndex --module RTDB.Reclaim.PageReach --module RTDB.Repr.Layout.Buckets --module RTDB.Repr.Layout.OrderedRead --module RTDB.Repr.Layout.SeekRange --module RTDB.Repr.Layout.DistinctPage` (verification/rtdb): exit 0

Result: PASS
