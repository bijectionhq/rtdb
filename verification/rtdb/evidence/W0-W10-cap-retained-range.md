# W0 W10-cap-retained-range

- SHA: `b5d928c1cc242894670267882659e7c19a9078bf`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 33.3
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Controls RTDB.System.Execution.ByteRange` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Controls --module RTDB.System.Execution.ByteRange` (verification/rtdb): exit 0

Result: PASS

The clean Lake build completed 71 jobs and the axiom audit checked 7,765 RTDB declarations.
The 69-module `RTDB.System` proof input and gate fingerprint at the tested SHA is `0ec0dcfae10cb9b945fd75d215fe975ee11cd2a411e271d8baf522d6ab2c749a`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
The separately targeted `RTDB/System/Controls.lean` source has Git blob `36c8f0d1f3f3d74b167f9dc73f35d558aa0c17d6`; its imported modules are in that closure.
