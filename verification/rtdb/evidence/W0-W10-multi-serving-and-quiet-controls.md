# W0 W10-multi-serving-and-quiet-controls

- SHA: `dc7296443d7ea9ccda2330eb1bfde71f5819b656`
- Host: `sachas-mini-2.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 30.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/RTDB/System/Controls/run_controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/run_area.py --affected origin/main..HEAD` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS

- `short-custody-quiet` failed at `custody_quiet_covers_writer`.
- `short-erasure-deadline` failed at `arm_budget_positive`.
- `volatile-kafka` failed at `unqualified_kafka_is_refused_at_open`.

The peer adapter commit `4ab5c8e6b8` advanced `origin/main` between the build and this focused mutation check.
The range therefore also triggered a static shell check and reported zero affected Verus areas.
The gate ran no Rust build or test.
