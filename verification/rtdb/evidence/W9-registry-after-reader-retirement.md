# W9 registry-after-reader-retirement

- SHA: `18961e4fbbe10b0d2b9f19aff84492265b0141ff`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B -c 'from subprocess import run
from sys import executable

checks = [
    ["verification/rtdb/check_retired_names.py"],
    ["verification/rtdb/check_inventory.py"],
    ["verification/run.py", "--check-case-list"],
]
statuses = []
for command in checks:
    result = run([executable, *command], capture_output=True, text=True)
    print(f"{'"'"' '"'"'.join(command)}: exit {result.returncode}", flush=True)
    print(result.stdout + result.stderr, end="", flush=True)
    statuses.append(result.returncode)
raise SystemExit(any(statuses))'` (.): exit 1

Result: FAIL — command exited 1
