# W2 receipt-ports

- SHA: `eb079c835f3315073ef05da6ff633e7253855ff8`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 69.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-fold-receipt.wwbNef/controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Read.Readback RTDB.Read.FrozenReceipt` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w2-fold/verification/rtdb/audit_axioms.py --module RTDB.Read.Readback --module RTDB.Read.FrozenReceipt` (verification/rtdb): exit 0

Result: PASS

The gate built `RTDB.Read.Readback` and `RTDB.Read.FrozenReceipt` and audited 4,279 declarations.
The four read-back controls rejected a missing sequence, control-as-transaction, different frame digest and wrong queue head.
The five frozen-receipt controls rejected acceptance of a replacement root at the same cut, an unrelated incarnation, a token beyond the frozen cut, a permanent answer for an absent witness and refusal of a matching witness.
