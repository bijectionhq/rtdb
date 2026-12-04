# W1 history-and-log3-landed

- SHA: `54ebcac51fcb82f4a2557d01a89dfd403b2677fd`
- Host: `sachas-mini-2.home`
- Range: `54ebcac51fcb82f4a2557d01a89dfd403b2677fd..54ebcac51fcb82f4a2557d01a89dfd403b2677fd`
- Worktree changes: none
- free_disk_gib: 29.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh python3 -c 'import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys
import tempfile
from types import SimpleNamespace

root = Path.cwd()
sys.path.insert(0, str(root / '"'"'verification'"'"'))
verify = runpy.run_path(str(root / '"'"'verification/run.py'"'"'))['"'"'verify_tlc_case'"'"']
manifest_path = '"'"'verification/cases/tla-Kernel.json'"'"'
old = json.loads(subprocess.check_output(['"'"'git'"'"', '"'"'show'"'"', f'"'"'5f2bcddc42:{manifest_path}'"'"'], text=True))
new = json.loads(Path(manifest_path).read_text())

def registered_laws(manifest):
    return [(case['"'"'name'"'"'], case['"'"'order'"'"'], case.get('"'"'violation'"'"')) for case in manifest['"'"'cases'"'"']]

assert registered_laws(old) == registered_laws(new)
with tempfile.TemporaryDirectory(prefix='"'"'rtdb-history-cases-'"'"') as tmp:
    scratch = Path(tmp)
    evidence = scratch / '"'"'evidence'"'"'
    evidence.mkdir()
    args = SimpleNamespace(java=os.environ['"'"'RTDB_JAVA'"'"'], tlc=os.environ['"'"'RTDB_TLC'"'"'], evidence=evidence)
    compare_baselines = Path(old['"'"'defaults'"'"']['"'"'source'"'"']).is_file()
    state_counts = r'"'"'([\d,]+) states generated, ([\d,]+) distinct states found, 0 states left on queue'"'"'
    for previous, current in zip(old['"'"'cases'"'"'], new['"'"'cases'"'"'], strict=True):
        name = current['"'"'name'"'"']
        if sys.argv[1:] and name not in sys.argv[1:]:
            continue
        verify(args, scratch, {**new['"'"'defaults'"'"'], **current})
        if compare_baselines and '"'"'violation'"'"' not in current:
            legacy_name = f'"'"'{name}-legacy'"'"'
            verify(args, scratch, {**old['"'"'defaults'"'"'], **previous, '"'"'name'"'"': legacy_name})
            previous_counts = re.search(state_counts, (evidence / f'"'"'{legacy_name}.stdout'"'"').read_text())
            current_counts = re.search(state_counts, (evidence / f'"'"'{name}.stdout'"'"').read_text())
            assert previous_counts and current_counts
            assert previous_counts.groups() == current_counts.groups(), name
            print(f'"'"'{name}: generated and distinct state counts match the original'"'"')
'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Log.Controls` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w1-log-link/verification/rtdb/audit_axioms.py --module RTDB.Log.Controls` (verification/rtdb): exit 0

Result: PASS
