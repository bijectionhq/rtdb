# W9 witnessed-append-programme

- SHA: `d076ac439dfceedcd836be1a9355ce84fdb21968`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

programme = Path("verification/PROGRAMME.md").read_text()
assert "observed a walked root" in programme
assert "An earlier append'"'"'s upper endpoint bounds that earlier append." in programme
assert "The forget-on-advance mutation exposes the lost deadline." in programme
assert "observed_settlement_preserves_publication_seeds" in Path("verification/rtdb/RTDB/Reclaim/Refines/Multi.lean").read_text()
assert "advance_forgets_arm" in Path("verification/tla/RTDBEraseForgetOnAdvance.cfg").read_text()
for revision in ("3046cf60d404a17862c8071281907ac78362e63b", "9305ffff7d7f54c4a74e4a3fb5949da2230a174e", "5e9acb429ac05592f9a30b5f21dceb9959de3926"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Concurrent settlement, append witness and ER-18 source references resolve.")
'` (.): exit 0

Result: PASS
