# W0 W10-default-retained-page

- SHA: `2d7e32ad2a61443ad6eae485986b653834885ae8`
- Host: `sachas-mini-2.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 57.3
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.PhysicalReplay` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.PhysicalReplay` (verification/rtdb): exit 0

Result: PASS

The scoped build completed 108 jobs and the axiom audit checked 10,562 RTDB declarations.
The 107-module proof input and gate fingerprint for both named roots is `ce3b538e4eda214e6efc03b4fc32fb5498d555f93cb66ed87088e5aaecfc28c9`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
The reported worktree changes are Lake artifacts and the generated manifest, which were excluded from the commit.

The rebase over `cab7b5d3ea` preserved all proof sources and build inputs.
The fingerprint changes to `f443433f0277b10de61f86481e1e109ba746f11f060540bc395121c2857e742b` because `3536de9e6e` added a release-dispatcher self-test in `gate.py`, outside the scoped build and audit path.
