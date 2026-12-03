# W4 legacy-trace-audit

- SHA: `e69af5e24655eb6ce75585ff6db54a1ba371cecd`
- Host: `sachas-mini.home`
- Range: `9504a99c67a92b7e7ef8557643f5752659397413..e69af5e24655eb6ce75585ff6db54a1ba371cecd`
- Worktree changes: none
- free_disk_gib: 36.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit temporal` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code HEAD -- verification/traces/temporal.tsv` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w4-check-temporal-trace-retirement.py 9504a99c67a92b7e7ef8557643f5752659397413` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-temporal --features= --test visibility the_production_resolver_agrees_with_the_reference_trace` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Core.Temporal.Controls RTDB.Trace.Temporal` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w4-time-map-land.L5SxiL/verification/rtdb/audit_axioms.py --module RTDB.Core.Temporal.Controls --module RTDB.Trace.Temporal` (verification/rtdb): exit 0

Result: PASS
