# W3 native-repair-transitive-order-landed

- SHA: `e22466f99e7a345040c3f6ca845e83a01a123653`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 54.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-repair-cli.RLm0mjuc/join_lean_preview.py /tmp/r-w3-repair-cli.RLm0mjuc/order/CombinedRepair.lean RTDB.Reclaim.NativeRepair verification/rtdb/RTDB/Reclaim/NativeRepair.lean verification/rtdb/RTDB/Reclaim/NativeRepairControls.lean rust/crates/reclaim/qualification/TraceMain.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B rust/crates/reclaim/qualification/repair_cli_controls.py python3 -B /tmp/r-w3-repair-cli.RLm0mjuc/order/run_joined.py` (.): exit 0

Result: PASS

Separate captures still qualify an exact repair replay.
The tracked controls reject a local verification after replay, and reject a matching local enrollment after replay even when an independent file supplies the verified staging witness.
The focused command elaborates the tracked module and the standalone launcher together.
