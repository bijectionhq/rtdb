# W2 shell-trace-landed

- SHA: `e49e70caec38546792d7bed86471e476c506715e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-lean-trace-build.FKt6Fk/.lake/build/bin/rtdb-tracecheck /tmp/r-w2-landed-shell-recovery-cache-recheck.jsonl` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py` (.): exit 0

- The checker was built at clean `6775e25f91` with Lean 4.35.0. The axiom audit checked 948 declarations. All 12 transitive checker modules match the trace replay revision.
- The checker accepted the native recovery capture through position 3. All five registered thin-shell checks passed.

Result: PASS
