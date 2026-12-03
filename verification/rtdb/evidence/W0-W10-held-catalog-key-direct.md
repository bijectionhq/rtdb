# W0 W10-held-catalog-key-direct

- SHA: `ba5617aeccc4162e56bf91cc0dc0d27cf39ab03a`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 29.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w10-settled-roots-commit.kJEDfq/check.py` (.): exit 0

Result: PASS

The direct check ran on the rebased proof commit `ba5617aecc` that landed on `origin/main`.
Every tracked proof and gate input matched the reported SHA.
The worktree status recorded the untracked local Lake cache.
The check reused cached objects from the `c35dcee4ec` System gate for unchanged dependency sources.
It elaborated `RTDB.Reclaim.Native`, `RTDB.Erase.Receipts`, `RTDB.Erase.Physical`, `RTDB.Reclaim.Provider`, `RTDB.Reclaim.Safety`, `RTDB.Reclaim.Classify`, `RTDB.Erase.Views`, `RTDB.System.Assumptions.Erasure`, `RTDB.System.Assumptions.ErasureProgress`, `RTDB.Reclaim.ReaderRetention`, `RTDB.Reclaim.Policy`, `RTDB.System.Assumptions.ErasureSettlement`, `RTDB.System.Assumptions.ErasureReceipts`, `RTDB.System.Controls`, `RTDB.System.Execution.FeedHolds`, `RTDB.Reclaim.Liveness`, `RTDB.Erase.Reclamation`, `RTDB.Recovery.CoverLedger`, `RTDB.System.Execution.Storage` and `RTDB.System`, in that order, with warnings as errors.
The source fences checked the RTDB tree, and the axiom audit checked 12,195 declarations in the imported System environment.
The `RTDB.System` and `RTDB.System.Assumptions.ErasureSettlement` closure has 116 modules and fingerprint `0bf9489c06057985c2548bd70406ecfb2090b5cdc8fb933a8a35806c4b68e5ed`.
The [first-settlement evidence](W0-W10-first-key-settlement-direct.md) records the scratch library, audit and fingerprint procedures.

The semaphore-held Lake stage awaits disk space.
From a fresh checkout of `ba5617aecc`, this gate checks the composed System target and its settlement projection.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/gate.py W0 W10-held-catalog-key --range HEAD^..HEAD --lean RTDB.System RTDB.System.Assumptions.ErasureSettlement
```
