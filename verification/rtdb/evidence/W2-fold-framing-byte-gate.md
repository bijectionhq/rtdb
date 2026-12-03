# W2 fold-framing-byte-gate

- SHA: `adf229fd00e02c2b6a74d0b914a0881bf550b410`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 72.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py framing_decoders --evidence /tmp/r-w2-fold-framing-landed-solver` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area framing_decoders` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Recovery.Framing` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/r-w2-fold-framing-receipt.0Ubt7s/verification/rtdb/audit_axioms.py --module RTDB.Recovery.Framing` (verification/rtdb): exit 0

Result: PASS

The outer invocation held one machine semaphore slot for the full gate.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized LANE=r-w2-fold "$HOME/code/lk-kernel-wave/heavy.sh" env RTDB_HEAVY=/usr/bin/env python3 verification/rtdb/gate.py W2 fold-framing-byte-gate --range HEAD..HEAD --command 'python3 verification/rtdb/run_area.py framing_decoders --evidence /tmp/r-w2-fold-framing-landed-solver' --command 'python3 verification/rtdb/link/run.py --area framing_decoders' --lean RTDB.Recovery.Framing
```

All 29 named Verus functions passed, including the three production byte operations.
All 19 Verus controls matched their expected diagnostics.
Both portable link controls failed at `link_bounded_field_end` as expected.
The targeted Lean axiom audit passed.
