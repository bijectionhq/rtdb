# W9 position-named-retirement

- SHA: `9de3a92c54fc2cb8ccf3a07b7cd174bd5e354a2c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 27.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import csv, subprocess; rows={row["path"]: row for row in csv.DictReader(Path("verification/rtdb/inventory.tsv").open(), delimiter=chr(9)) if Path(row["path"]).name.startswith("PositionNamedRecovery")}; assert len(rows)==4; source="23a8b3adb58795bf2cd3302b7599c2a911121f31"; assert all(row["state"]=="retired" and not Path(path).exists() and subprocess.run(["git","cat-file","-e",source+":"+path]).returncode==0 for path,row in rows.items()); print("Four retired inputs remain reproducible at the historical source")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Core.History.Time RTDB.Recovery.Cursor RTDB.Recovery.Install RTDB.Recovery.Controls` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w9-retire-docs/verification/rtdb/audit_axioms.py --module RTDB.Core.History.Time --module RTDB.Recovery.Cursor --module RTDB.Recovery.Install --module RTDB.Recovery.Controls` (verification/rtdb): exit 0

Result: PASS
