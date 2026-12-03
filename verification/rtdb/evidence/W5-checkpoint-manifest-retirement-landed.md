# W5 checkpoint-manifest-retirement-landed

- SHA: `32268a086ecd6770100d5933f9545ee91281de54`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 59.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import argparse
import os
import runpy
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, '"'"'verification'"'"')
runner = runpy.run_path('"'"'verification/run.py'"'"')
cases = [case for case in runner['"'"'registered_cases'"'"']() if case['"'"'name'"'"'].startswith('"'"'lean-checkpoint-table-manifest-'"'"')]
assert len(cases) == 3
os.environ['"'"'ELAN_TOOLCHAIN'"'"'] = os.environ['"'"'RTDB_LEAN_TOOLCHAIN'"'"']
with tempfile.TemporaryDirectory(prefix='"'"'rtdb-repr-checkpoint-cases-'"'"') as temporary:
    directory = Path(temporary)
    logs = directory / '"'"'logs'"'"'
    logs.mkdir()
    args = argparse.Namespace(lean=os.environ['"'"'RTDB_LEAN'"'"'], evidence=logs)
    runner['"'"'verify_registered'"'"'](args, directory / '"'"'cases'"'"', cases, '"'"'lean'"'"')
'` (.): exit 0

Result: PASS
