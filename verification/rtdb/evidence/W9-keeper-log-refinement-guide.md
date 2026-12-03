# W9 keeper-log-refinement-guide

- SHA: `65e4d5f2558b5fedcedb9c4cb30c03eb3b703497`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

program = Path("verification/PROGRAMME.md").read_text()
sources = {
    "RTDB/System/Multi/Freshness.lean": ("query_target_covers_a_preceding_quorum_write", "confirmation_has_a_prefence_sample", "a_single_reply_can_miss_a_quorum_write", "a_fenced_reply_can_supply_the_only_intersection"),
    "RTDB/Log/Logkeeper.lean": ("page_records", "dropped_segment_covered", "logkeeper_view_sound"),
}
for path, theorems in sources.items():
    assert "rtdb/" + path in program
    content = (Path("verification/rtdb") / path).read_text()
    assert all(f"theorem {name}" in content for name in theorems)
for rev in ["d51b93f919", "0cae7d2ee4"]:
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
assert "under the same segment through a restart" in program
print("Checked five quorum and recovery laws and their two fresh-read controls.")'` (.): exit 0

Result: PASS
