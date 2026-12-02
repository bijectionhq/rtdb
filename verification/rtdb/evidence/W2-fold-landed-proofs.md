# W2 fold-landed-proofs

- SHA: `fc19caeca3361a0b40eb3fecde5c79988d96e07e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area retained_change_history` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area fold` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area replica_admission` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area framing_decoders` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area certified_checkpoint` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area readback_identity` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area codec` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area maintenance_class` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w2-fold/verification/rtdb/run_area.py fold replica_admission framing_decoders certified_checkpoint readback_identity retained_change_history codec maintenance_class` (.): exit 0

Result: PASS

All eight link baselines and their 38 negative controls passed.
All eight Verus areas checked every required function and matched all 54 negative-control diagnostics.
