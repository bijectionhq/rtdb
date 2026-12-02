# W3 trace-relocated-cli

- SHA: `3533eabb323cca606dd0279719a38364513295a3`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 32.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-verify-relocated-trace-cli.py` (.): exit 0

Result: PASS

From `verification/rtdb`, invoke `lake env lean --run ../../rust/crates/reclaim/qualification/TraceMain.lean TRACE.jsonl`.
The normalized install and local drain capture passed at the new path.
`W3-trace-cli.md` records the normalized event lists used by this check.
The missing-install and missing-drain controls refused at observations one and four.

`--native` accepted the local late-upload capture identified in `W3-worker-capture.md`.
Replacing the first confirmed-delete digest with 32 zero bytes refused the observation because no matching grant had been observed.
Invoking the launcher without a trace path returned exit 2 with the new command in its usage output.
