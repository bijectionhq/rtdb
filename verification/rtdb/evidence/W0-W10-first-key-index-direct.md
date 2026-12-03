# W0 W10-first-key-index-direct

- SHA: `c8594659b5382efdacc2f7c4e6d6b0790cb19cd2`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 40.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/rtdb-w10-settlement-index.d059TY/check-exact.py` (.): exit 0

Result: PASS

Direct Lean 4.35.0 with warnings as errors rebuilt `RTDB.System.Assumptions.ErasureSettlement`, `RTDB.System.Assumptions.ErasureReceipts` and `RTDB.System`, in that order.
The other imported objects came from the passing [scoped Lake gate](W0-W10-system-upstream-receipts.md).
The [first-settlement evidence](W0-W10-first-key-settlement-direct.md) records the scratch library, audit and fingerprint procedures.
Use the upstream-receipts gate’s Git tree and compiled library as the baseline and the two reported System roots as the targets.
All tracked proof and gate inputs matched the checked SHA.
The proof landed at `4d1e8d2d47` with the same import closure and gate inputs.
The worktree’s untracked evidence and Lake cache accounted for its status.
The source fences passed and the axiom audit checked 12,278 declarations.
The initial Lake invocation for this follow-up stopped before acquiring the machine semaphore.
The scoped import closure has 118 modules and fingerprint `eb8cea77de623c1719960517273d025baf0291f73da3a6c6e12fedf609df5288`.

To reproduce the checks via Lake on `4d1e8d2d47`, run `python3 verification/rtdb/gate.py W0 W10-first-key-index --range HEAD^..HEAD --lean RTDB.System RTDB.System.Assumptions.ErasureSettlement` with the lane environment and guard.
