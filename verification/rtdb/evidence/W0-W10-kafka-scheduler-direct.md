# W0 W10-kafka-scheduler-direct

- SHA: `a6be913b5e3c16b38a696b242779b450f5e4eeca`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 33.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/rtdb-w10-kafka-scheduler.tvCDvV/check-exact.py` (.): exit 0

Result: PASS

Direct Lean 4.35.0 with warnings as errors rebuilt the modules below in dependency order.

```text
RTDB.System.Assumptions
RTDB.System.Assumptions.DeclaredLoss
RTDB.Erase.Scope
RTDB.Erase.Ledger
RTDB.Erase.Physical
RTDB.System.Assumptions.Erasure
RTDB.System.Assumptions.ErasureProgress
RTDB.System.Assumptions.ErasureSettlement
RTDB.System.Assumptions.ErasureReceipts
RTDB.System.Assumptions.ErasureRewrite
RTDB.System.Assumptions.Kafka
RTDB.System.Assumptions.RecordedTime
RTDB.System.Assumptions.RetryScope
RTDB.System.Controls
RTDB.System.Default.HeldEvidence
RTDB.System.Default
RTDB.System
```

The axiom audit checked 12,316 declarations and the source fences passed.
The source landed at `0dd63448ed` with byte-identical tracked proof and gate inputs and a source-fence pass over 245 modules.
The worktree status recorded the untracked local Lake cache.
The scoped import closure has 120 modules and fingerprint `49ad138be4772d8af11977c0987e47ab3b57f6a7650da4c08ca95c3c75c956bd`.
Use the [direct check procedure](W0-W10-first-key-settlement-direct.md) with the [upstream-receipts Lake gate](W0-W10-system-upstream-receipts.md) as the cache baseline and `RTDB.System` and `RTDB.System.Assumptions.Kafka` as the targets.
To reproduce via Lake on the landed commit, run `python3 verification/rtdb/gate.py W0 W10-kafka-scheduler --range HEAD^..HEAD --lean RTDB.System RTDB.System.Assumptions.Kafka` with the lane environment and guard.
