# W2 fold-landed-native

- SHA: `fc19caeca3361a0b40eb3fecde5c79988d96e07e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit fold` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code HEAD -- rust/crates/fold/tests/fixtures/fold.json` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-fold --features=` (rust): exit 0
  - Tests passed: 38
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-fold --features= differential` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-tenure --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Recovery RTDB.Recovery.Controls RTDB.Recovery.CoverLedger RTDB.Recovery.Framing RTDB.Read.Ack RTDB.Read.Changes RTDB.Read.Fresh RTDB.Read.Readback RTDB.Read.FrozenReceipt RTDB.System.Execution rtdb-tracecheck` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w2-fold/verification/rtdb/audit_axioms.py --module RTDB.Recovery.Controls --module RTDB.Recovery.CoverLedger --module RTDB.Recovery.Framing --module RTDB.Read.Ack --module RTDB.Read.Changes --module RTDB.Read.Fresh --module RTDB.Read.Readback --module RTDB.Read.FrozenReceipt --module RTDB.System.Execution` (verification/rtdb): exit 0

Result: PASS

The oracle regenerated all 4,096 fixtures byte for byte before the native tests.
The 38 passing crate tests include the kernel dependency graph check, and the standalone differential also passed.
The Lean audit covered 9,127 declarations.
