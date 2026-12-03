# W6 WF1-cutover-targets

- SHA: `f7e7bf01b4eadd6eb5d9483fb2a2654b2043419a`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 35.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Writer RTDB.Serve RTDB.Multi.Activation RTDB.Liveness RTDB.Serve.Lease RTDB.Writer.Controls RTDB.Writer.Handoff RTDB.Writer.Kafka RTDB.Writer.Outcome RTDB.Writer.Policy RTDB.Writer.Replay RTDB.Liveness.Default` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w6-cutover-targets.gqt3WX/verification/rtdb/audit_axioms.py --module RTDB.Multi.Activation --module RTDB.Serve.Lease --module RTDB.Writer.Controls --module RTDB.Writer.Handoff --module RTDB.Writer.Kafka --module RTDB.Writer.Outcome --module RTDB.Writer.Policy --module RTDB.Writer.Replay --module RTDB.Liveness.Default` (verification/rtdb): exit 0

- Lake completed 26 jobs. The audit checked 4,935 declarations and passed the S0 and clock import fences.
- At this SHA, `RTDB.Liveness` registers `RTDB.Liveness.Default`. The guarded Multi Takeover proof needs the shared Logkeeper Lean package pin.

Result: PASS
