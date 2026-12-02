# W2 framing-merged-proof

- SHA: `3f19d2c274df1bd75fa292d88828ae82a8e5baa5`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 52.3
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w2-fold/verification/rtdb/run_area.py framing_decoders` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Recovery.Framing` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w2-fold/verification/rtdb/audit_axioms.py --module RTDB.Recovery.Framing` (verification/rtdb): exit 0

Result: PASS

Every named framing function had successful solver evidence, and all nineteen controls matched their diagnostics.
The `drop_recognized_body` control independently failed at the production decoder and the chosen-append proof.
The Lake build checked `RTDB.Recovery.Framing`, and the axiom audit checked 6,396 declarations.
The portable link and both of its controls passed during the first gate, whose native section was resumed separately.
