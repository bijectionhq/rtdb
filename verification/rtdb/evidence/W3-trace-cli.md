# W3 trace-cli

- SHA: `e8e632bc4b82592cb6ce3af4035d2fda9aff2096`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 138.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-verify-trace-cli.py` (.): exit 0

From `verification/rtdb`, run `lake env lean --run RTDB/Reclaim/TraceMain.lean TRACE.jsonl`.
The gate generated each input by encoding the following `Event` lists using one `Lean.toJson` result per line.
`RTDB.Reclaim.Controls` supplies the serialization instances.

| Input | Events in order | Expected result |
|---|---|---|
| accepted | `.install 0 2`, `.appendDurable 2 1`, `.admitLocal 5`, `.beginIO 5`, `.closeLocal 5`, `.drainIO 5`, `.dropLocal 5` | Exit 0 |
| before-install | `.appendDurable 2 1` | Exit 1 and refusal at observation 1 |
| before-drain | `.admitLocal 5`, `.beginIO 5`, `.closeLocal 5`, `.dropLocal 5` | Exit 1 and refusal at observation 4 |

Result: PASS
