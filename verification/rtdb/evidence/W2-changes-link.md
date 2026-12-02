# W2 changes-link

- SHA: `4476c3e96020c91af431154910d2b7d7bfdce079`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 36.2
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area retained_change_history` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w2-fold/verification/rtdb/run_area.py retained_change_history` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Read.Changes RTDB.System.Execution` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w2-fold/verification/rtdb/audit_axioms.py --module RTDB.Read.Changes --module RTDB.System.Execution` (verification/rtdb): exit 0

Result: PASS

The retained-change equivalences passed, and all six link controls failed at their declared theorems.
The two new controls independently remove the history floor from the Rust projection and the Lean decision.
Verus checked every required function and matched all six expected area diagnostics.
The Lean audit covered 4,019 declarations.
The worktree entries were generated Lake files and the prior gate output.
