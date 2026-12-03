# W5 catalog-and-pack-cases-landed

- SHA: `b9afd0b203325ebc0439fe802bf72b15cca03982`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import argparse
import os
import runpy
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, '"'"'verification'"'"')
runner = runpy.run_path('"'"'verification/run.py'"'"')
cases = [case for case in runner['"'"'registered_cases'"'"']() if case['"'"'name'"'"'].startswith(('"'"'lean-catalog-recovery-'"'"', '"'"'lean-pack-publication-observation-'"'"'))]
assert len(cases) == 7
os.environ['"'"'ELAN_TOOLCHAIN'"'"'] = os.environ['"'"'RTDB_LEAN_TOOLCHAIN'"'"']
with tempfile.TemporaryDirectory(prefix='"'"'rtdb-repr-catalog-recovery-cases-'"'"') as temporary:
    directory = Path(temporary)
    logs = directory / '"'"'logs'"'"'
    logs.mkdir()
    args = argparse.Namespace(lean=os.environ['"'"'RTDB_LEAN'"'"'], evidence=logs)
    runner['"'"'verify_registered'"'"'](args, directory / '"'"'cases'"'"', cases, '"'"'lean'"'"')
'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Reclaim.Compaction` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w5-catalog-recovery.it7v9g/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.Compaction` (verification/rtdb): exit 0

Result: PASS
