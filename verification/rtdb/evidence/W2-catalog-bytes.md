# W2 catalog-bytes

- SHA: `2647274502c7c0b9abfdca047bbd64399d8d76de`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 45.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit fold` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code HEAD -- rust/crates/fold/tests/fixtures/fold.json` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area certified_checkpoint` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Recovery.Image RTDB.Recovery.Oracle RTDB.Recovery.CoverLedger` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w2-fold/verification/rtdb/audit_axioms.py --module RTDB.Recovery.Image --module RTDB.Recovery.Oracle --module RTDB.Recovery.CoverLedger` (verification/rtdb): exit 0

Result: PASS

The production oracle emitted the same 4,096 catalog, cursor and install cases byte for byte.
The existing native differential uses that exact fixture and passed against the tool-emitted data in `W2-differential-independent.md`.
The recovery-ledger corollary elaborated against the landed W3 trim and reachability laws and W7 key protection law.
The fixed-width checkpoint digest link and both mutations passed the portable runner.
The Lean audit checked 6,395 declarations.
