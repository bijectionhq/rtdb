# W5 checkpoint-tla-retirement-semaphore-landed

- SHA: `fd56bd2fc3d2aa78f88ff8075ca6bbc93e6817d8`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import argparse
import os
import runpy
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, '"'"'verification'"'"')
runner = runpy.run_path('"'"'verification/run.py'"'"')
cases = [case for case in runner['"'"'registered_cases'"'"']() if case['"'"'name'"'"'].startswith('"'"'tlc-checkpoint-table-manifest'"'"')]
assert {case['"'"'name'"'"'] for case in cases} == {
    '"'"'tlc-checkpoint-table-manifest'"'"', '"'"'tlc-checkpoint-table-manifest-partial'"'"',
    '"'"'tlc-checkpoint-table-manifest-trust-path'"'"', '"'"'tlc-checkpoint-table-manifest-open-witness'"'"',
}
assert all(case['"'"'source'"'"'] == '"'"'verification/tla/RTDBReclaim.tla'"'"' for case in cases if case['"'"'tool'"'"'] == '"'"'tlc'"'"')
os.environ['"'"'ELAN_TOOLCHAIN'"'"'] = os.environ['"'"'RTDB_LEAN_TOOLCHAIN'"'"']
with tempfile.TemporaryDirectory(prefix='"'"'rtdb-repr-checkpoint-cases-'"'"') as temporary:
    directory = Path(temporary)
    logs = directory / '"'"'logs'"'"'
    logs.mkdir()
    args = argparse.Namespace(lean=os.environ['"'"'RTDB_LEAN'"'"'], java=os.environ['"'"'RTDB_JAVA'"'"'], tlc=os.environ['"'"'RTDB_TLC'"'"'], evidence=logs)
    runner['"'"'verify_registered'"'"'](args, directory / '"'"'cases'"'"', cases, '"'"'lean'"'"', '"'"'tlc'"'"')
'` (.): exit 0

Result: PASS
