# W9 two-startup-guide

- SHA: `ea07a310fb7bb3f3917692ec11b62ed99f5b89d0`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 44.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/README.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("verification/README.adoc").read_text()
assert "distinguishing an unavailable recovery base from an empty database" in guide
assert "eventual admission under a common readable announcement" in guide
select = Path("verification/rtdb/RTDB/Recovery/Select.lean").read_text()
assert "theorem selection_is_function" in select and "theorem first_installed_is_greatest" in select
assert "theorem fold_congr" in Path("verification/rtdb/RTDB/Core/Fold.lean").read_text()
for path in ("mcrl2/CheckpointDiscovery.mcrl2", "hyperltl/CheckpointRecovery.hltl", "hyperltl/CheckpointRecoveryReachable.hltl"):
    assert (Path("verification") / path).is_file()
subprocess.run(["git", "merge-base", "--is-ancestor", "d9ecdbbd94", "HEAD"], check=True)
print("The guide maps checked selection and fold laws and keeps the original startup observations present.")'` (.): exit 0

Result: PASS
