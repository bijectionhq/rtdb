# W9 release-registry-after-withdrawn-areas

- SHA: `79039f12c95fb984fd8b0c8678d94ade3efa920f`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import subprocess
import sys

checks = [
    ["verification/rtdb/check_retired_names.py"],
    ["verification/rtdb/check_inventory.py"],
    ["verification/run.py", "--check-case-list"],
]
results = [subprocess.run([sys.executable, *args], check=False).returncode for args in checks]
raise SystemExit(any(results))'` (.): exit 1

Result: FAIL — command exited 1

Retired names passed and the inventory covered 1,262 model and Verus input rows after the withdrawn areas were archived.
Case parity is the failing check. It requires `lean-typed-replay-closure-baseline`, `lean-typed-replay-closure-retain-expired-receipt-tries` and `lean-typed-replay-closure-skip-first-checkpointless-block`.
