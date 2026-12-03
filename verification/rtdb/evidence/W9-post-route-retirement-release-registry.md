# W9 post-route-retirement-release-registry

- SHA: `d84bdd84952807a8144d251e7dd63574126ba451`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import subprocess
import sys

checks = [
    ["verification/rtdb/check_inventory.py"],
    ["verification/run.py", "--check-case-list"],
]
results = [subprocess.run([sys.executable, *args], check=False).returncode for args in checks]
raise SystemExit(any(results))'` (.): exit 1

Result: FAIL — command exited 1

Retired names passed.
Inventory stops on `rust/crates/db/src/journal/replay_order.rs`, which moved in the log rename.
Case parity still requires `lean-typed-replay-closure-baseline`, `lean-typed-replay-closure-retain-expired-receipt-tries` and `lean-typed-replay-closure-skip-first-checkpointless-block`.
