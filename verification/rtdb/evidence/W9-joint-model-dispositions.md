# W9 joint-model-dispositions

- SHA: `d5fbb06394db20fc4e2920fde02029590f7cdc3c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 46.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
import sys
sys.path.insert(0, "verification/rtdb")
from check_inventory import inventory

rows = [row for row in inventory().values() if row["owner"] == "r-w9-retire-docs" and "(J27, J32); retire after the port" in row["target"]]
assert len(rows) == 25
for row in rows:
    assert row["verdict"] == "retire" and row["state"] == "active" and Path(row["path"]).is_file(), row
guide = Path("verification/kernel/README.md").read_text()
assert "G6.2, feed-cursor" in guide and "Bijection** legal-hold and custody policy" in guide
assert "Keep the model until every invariant has a target" in guide
assert "keep** the proofs while their production code exists" in guide
assert Path("verification/tla/DelegatedScan.tla").is_file()
subprocess.run(["git", "merge-base", "--is-ancestor", "75659a8dd9", "HEAD"], check=True)
print("Verified 25 active joint model classifications, the feed-cursor scope and both model-preservation rulings.")'` (.): exit 0

Result: PASS
