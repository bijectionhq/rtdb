# W0 W10-first-key-settlement-direct

- SHA: `9783664245077424a0525ea0187b92a34ea0d53b`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 29.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w10-first-settlement.kCtm7V/check.py` (.): exit 0

Result: PASS

The command reused cached objects from the `c35dcee4ec` System gate for unchanged dependency sources.
It elaborated `RTDB.Reclaim.Native`, `RTDB.Erase.Receipts`, `RTDB.Erase.Physical`, `RTDB.Reclaim.Provider`, `RTDB.Reclaim.Safety`, `RTDB.Reclaim.Classify`, `RTDB.Erase.Views`, `RTDB.System.Assumptions.Erasure`, `RTDB.System.Assumptions.ErasureProgress`, `RTDB.System.Assumptions.ErasureSettlement`, `RTDB.System.Assumptions.ErasureReceipts`, `RTDB.System.Controls`, `RTDB.Reclaim.Policy`, `RTDB.System.Execution.FeedHolds`, `RTDB.Reclaim.Liveness`, `RTDB.Erase.Reclamation`, `RTDB.Recovery.CoverLedger`, `RTDB.System.Execution.Storage` and `RTDB.System`, in that order, with warnings as errors.
The source fences checked the RTDB tree, and the axiom audit checked 12,162 declarations in the imported System environment.
Every tracked proof and gate input matched the reported SHA.
The worktree status recorded the untracked local Lake cache.
The direct check ran on the rebased proof commit `9783664245` that landed on `origin/main`.
The System closure contains 115 modules and has fingerprint `6d4f0610e4c54fe2701dd1f6a768634ac025cc23f15bd7624844f66eae89464f`.
Its roots are `RTDB.System` and `RTDB.System.Assumptions.ErasureSettlement`.
The fingerprint is SHA-256 over path-sorted, newline-terminated `<path> <git blob id>` rows for those roots and their transitive RTDB imports, together with `audit_axioms.py`, `gate.py`, `lakefile.lean`, `lake-manifest.json`, `lean-toolchain` and `tools.env` under `verification/rtdb`.
An absent path has blob id `-`.
The semaphore-held Lake gate still awaits 30 GiB of disk space.

To reproduce the direct check, build `RTDB.System` at baseline `c35dcee4ec` through the gate and keep that build's `.lake/build/lib/lean` objects.
With the proof source checked out, make a scratch Lean library with links to the baseline objects for unchanged modules and compile the nineteen listed source modules in order.
Use Lean 4.35.0 with `LEAN_PATH` set to the scratch library, `--root` set to `verification/rtdb`, `-DwarningAsError=true` and `-o` set to each module's scratch `.olean`.
In the repository's `audit_axioms.py`, run `fence_errors` over the current RTDB sources and `audit_declarations` with the two roots and the scratch library as `extra_path`.

From a fresh checkout of the landed proof commit `9783664245`, the System build and declaration audit use the registered gate.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/gate.py W0 W10-first-key-settlement --range HEAD^..HEAD --lean RTDB.System RTDB.System.Assumptions.ErasureSettlement
```
