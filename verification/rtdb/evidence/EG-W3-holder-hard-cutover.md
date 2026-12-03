# EG-W3 holder-hard-cutover

- SHA: `de6991e657f9e4a24f0c54da38258b20f3d6284b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py multi-replay` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py change-feed` (.): exit 0
- Invocation: `BIJECTION_LOCAL_EXECUTION=owner-authorized LANE=eg-multi-holder python3 verification/rtdb/gate.py EG-W3 holder-hard-cutover --range HEAD..HEAD --command 'git merge-base --is-ancestor HEAD origin/main' --command 'python3 verification/rtdb/shell_gate.py multi-replay' --command 'python3 verification/rtdb/shell_gate.py change-feed'`: exit 0.
- Verdict: the named source checks passed. The coordinator authorized landing before native compilation. No native build, test, or axiom audit ran at this SHA.
- The previous native holder check stopped in Logkeeper `9875c7da41`, with the same five compiler errors recorded in `EG-W1-2-route-cutover-descriptor-fixed.md`. Its earlier Maintenance descriptor error cleared after Format `cf9a7ba012`. Query still uses the retired snapshot and batch-time interfaces.

Result: PASS
