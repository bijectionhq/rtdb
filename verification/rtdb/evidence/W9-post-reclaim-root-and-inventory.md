# W9 post-reclaim-root-and-inventory

- SHA: `64b24533afb0f92cdcdb26fb85ae22ad44392255`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.2
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_inventory.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/w9-root.pz98rP/check.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/w9-root.pz98rP/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w9-retire-docs/verification/rtdb/audit_axioms.py --module RTDB` (verification/rtdb): exit 0

Result: PASS

The inventory covers 1,259 model and Verus input rows.
The two disabled legacy case routes have retired inputs, and all seven maintained TLC cases retain their checked outcomes.
The Lean 4.35.0 target completed 277 jobs, and the axiom audit checked 22,699 declarations.
The full package target applies source fences to modules outside its import graph. The peripheral Query target has a separate landed build and audit in `W4-query-post-landing-lean.md`.
The shared-slot wrapper deferred two build attempts before invoking Lake while free disk was below 30 GiB.
