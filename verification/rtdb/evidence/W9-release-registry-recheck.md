# W9 release-registry-recheck

- SHA: `7b11187b5d530960d21d385458b0d9f1e94ee0b1`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 56.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import subprocess

checks = [
    ["python3", "verification/rtdb/check_inventory.py"],
    ["python3", "verification/run.py", "--check-case-list"],
]
status = 0
for check in checks:
    result = subprocess.run(check)
    print(f"{'"'"' '"'"'.join(check)} exited {result.returncode}", flush=True)
    status = status or result.returncode
raise SystemExit(status)'` (.): exit 1

Result: FAIL — command exited 1

Retired names passed.
Inventory failed on the withdrawn holder-handoff production source.
A separate per-area read located the remaining withdrawn inputs in `holder_handoff`, `member_probe`, `receiver_clock`, and `replicated_terminal_disposal`.
Case parity still requires the three typed replay closure routes for the baseline, the expired-receipt reachability control, and the checkpointless first-block control.
