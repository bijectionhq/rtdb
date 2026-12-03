# W7 erase-executable-laws

- SHA: `52b4c227b427a41a28a4d323c7f35d86c75ee2b0`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Erase` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w7-erase/verification/rtdb/audit_axioms.py --module RTDB.Erase` (verification/rtdb): exit 0
- Audited 4,501 declarations.
- `git diff --exit-code 52b4c227b4 2657fde9b1 -- verification/rtdb ':(exclude)verification/rtdb/evidence'` confirmed identical Lean package inputs after the rebase.

Result: PASS
