# W5 wire-paths-retirement-landed

- SHA: `1ded45bb96a0227cfd92ff6dff1079e15f14ad86`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 65.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import argparse
import os
import runpy
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, '"'"'verification'"'"')
runner = runpy.run_path('"'"'verification/run.py'"'"')
cases = [case for case in runner['"'"'registered_cases'"'"']() if case['"'"'name'"'"'].startswith('"'"'lean-trie-wire-paths-'"'"')]
assert {case['"'"'name'"'"'] for case in cases} == {
    '"'"'lean-trie-wire-paths-baseline'"'"',
    '"'"'lean-trie-wire-paths-drop-nonempty-root'"'"',
    '"'"'lean-trie-wire-paths-derive-wrong-child-path'"'"',
}
assert all(case['"'"'files'"'"'] == ['"'"'verification/rtdb/RTDB/Repr/Layout/WirePaths.lean'"'"'] for case in cases)
os.environ['"'"'ELAN_TOOLCHAIN'"'"'] = os.environ['"'"'RTDB_LEAN_TOOLCHAIN'"'"']
with tempfile.TemporaryDirectory(prefix='"'"'rtdb-w5-wire-paths-'"'"') as temporary:
    directory = Path(temporary)
    logs = directory / '"'"'logs'"'"'
    logs.mkdir()
    args = argparse.Namespace(lean=os.environ['"'"'RTDB_LEAN'"'"'], evidence=logs)
    runner['"'"'verify_registered'"'"'](args, directory / '"'"'cases'"'"', cases, '"'"'lean'"'"')'` (.): exit 0

Result: PASS
