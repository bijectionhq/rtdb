# W0 W10-rewrite-cut-direct

- SHA: `10a0b338ec9aded73f2b8ac9b16c8d6949014057`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 37.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/rtdb-w10-rewrite-scope.cxAzTr/check-exact.py` (.): exit 0

Result: PASS

Direct Lean 4.35.0 with warnings as errors rebuilt nine modules.
The dependency order was `RTDB.Erase.Scope`, `RTDB.Erase.Ledger`, `RTDB.Erase.Physical`, `RTDB.System.Assumptions.Erasure`, `RTDB.System.Assumptions.ErasureProgress`, `RTDB.System.Assumptions.ErasureSettlement`, `RTDB.System.Assumptions.ErasureReceipts`, `RTDB.System.Assumptions.ErasureRewrite` and `RTDB.System`.
The axiom audit checked 12,310 declarations and the source fences passed.
The source landed at `16f6358bb5` with byte-identical tracked proof and gate inputs and a source-fence pass over 240 modules.
The worktree status recorded the untracked local Lake cache.
The scoped import closure has 119 modules and fingerprint `36f7d1d076b760a586eca01840a617b86330baba527f9ee1c965a6d1772d0297`.
Use the [direct check procedure](W0-W10-first-key-settlement-direct.md) with the [upstream-receipts Lake gate](W0-W10-system-upstream-receipts.md) as the cache baseline and `RTDB.System` and `RTDB.System.Assumptions.ErasureRewrite` as the targets.
To reproduce via Lake on the landed commit, run `python3 verification/rtdb/gate.py W0 W10-rewrite-cut --range HEAD^..HEAD --lean RTDB.System RTDB.System.Assumptions.ErasureRewrite` with the lane environment and guard.
