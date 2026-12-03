# W9 delegated-scan-lean-history-guide

- SHA: `0def5d704588f09fda20ad8e5d33dd09d4bdbd98`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 67.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
source = "2c89ffb515d4035d6be5ac142829ab7a4aa6d0a1"
old = "verification/lean/DelegatedScan.lean"
subprocess.run(["git", "cat-file", "-e", source + ":" + old], check=True)
subprocess.run(["git", "merge-base", "--is-ancestor", "66da2ab298de206b0dacace04b5923dc736e09ec", "HEAD"], check=True)
assert not Path(old).exists()
assert Path("verification/rtdb/RTDB/Query/DelegatedScan.lean").is_file()
assert Path("verification/tla/DelegatedScan.tla").is_file()
ledger = Path("verification/results/2026-11-21.adoc").read_text()
assert source + "/" + old in ledger
assert "W4-query-delegated-scan-landed.md" in ledger
receipt = Path("verification/rtdb/evidence/W4-query-delegated-scan-landed.md").read_text()
assert "Worktree changes: none" in receipt and "Result: PASS" in receipt
print("Checked the original Lean source pin, maintained checked proof and retained standalone TLA model")'` (.): exit 0

Result: PASS
