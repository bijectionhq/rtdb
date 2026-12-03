# W9 tier-notice-programme

- SHA: `e528596161dc432f0054d6f6077424ba9b37bcdd`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

programme = Path("verification/PROGRAMME.md").read_text()
assert "one day for Free and 35 days for Standard" in programme
assert "The descendant stages an IID erase" in programme
assert "rtdb/unit-unreadable" in programme
edge = Path("rust/crates/multi/src/cell/edge.rs").read_text()
notices = Path("rust/crates/db/src/multi/notices.rs").read_text()
flight = Path("rust/crates/flight-sql/src/v1/error.rs").read_text()
assert "pub async fn set_tier" in edge
assert "Op::EraseIids" in notices and "iids: Vec<Iid>" in notices
assert "rtdb/unit-unreadable" in flight
for revision in ("f354afcae3d561d902648447b01919effc9ac185", "da786a7aaf7cf9e40a3f6ce4e8973511f1382112", "f313c82063b506e7c1081e37cd9f5d42a7fd28a0", "93f99c900e8fcc2ae7a04f010f1d8f0e5c3d5080"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Tier, erased notice and custody refusal source references resolve.")
'` (.): exit 0

Result: PASS
