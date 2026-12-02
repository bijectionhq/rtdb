# W0 W10-multi-ready

- SHA: `0bdf52afa7920ca8829fdee6777ae216ec5432c5`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 30.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Multi.Ready` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Multi.Ready` (verification/rtdb): exit 0

Result: PASS

The scoped build completed 106 jobs, including compilation of `RTDB.System.Multi.Ready`, and the axiom audit checked 10,507 RTDB declarations.
The 105-module proof input and gate fingerprint for both named roots is `9d2b87760f96f4e4d48c36e671e588eef02813cd844f999bd01fe0df05e82f80`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
The reported worktree changes are Lake artifacts and the generated manifest, which were excluded from the commit.
