# W3 retired-provider-drain-decision-landed

- SHA: `fba4adf26d8507bee8f72aec8d4ea41b4fa175f0`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 76.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized test '!' -e rust/crates/storage/src/read_drain_decision.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import subprocess; scan=subprocess.run(["git","grep","-q","-E","provider_drain_completed|release_read_registration|read_drain_decision","HEAD","--","rust","verification/verus"]); assert scan.returncode == 1, scan.returncode'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import csv; from pathlib import Path; rows=list(csv.reader(Path("verification/rtdb/inventory.tsv").read_text().splitlines(), delimiter=chr(9))); matching=[row for row in rows if row and row[0] == "rust/crates/storage/src/read_drain_decision.rs"]; assert len(matching) == 1 and matching[0][-1] == "retired", matching'` (.): exit 0

Result: PASS
