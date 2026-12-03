# W6 WF2-release-closure

- SHA: `6c2a76e71e0d50b437540d938759c8c0bb1970d9`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present. The retry started with the untracked Lake outputs and failed-attempt evidence from the first check. Tracked proof inputs matched the SHA above.
- free_disk_gib: 42.3
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Serve.Lease` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w6-lease-closure.IXTt2n/verification/rtdb/audit_axioms.py --module RTDB.Serve.Lease` (verification/rtdb): exit 0

Result: PASS
