# W1 position-path-landed

- SHA: `050fa82e00cd49ee3ae98cf518e4416ff59ef7dc`
- Host: `sachas-mini-2.home`
- Range: `050fa82e00cd49ee3ae98cf518e4416ff59ef7dc..050fa82e00cd49ee3ae98cf518e4416ff59ef7dc`
- Worktree changes: none
- free_disk_gib: 30.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import csv
import json
from pathlib import Path
import re
import runpy
import subprocess
import sys
import tempfile
from types import SimpleNamespace

legacy = Path('"'"'verification/lean/MessagePosition.lean'"'"')
canonical = Path('"'"'verification/rtdb/RTDB/Log/MessagePosition.lean'"'"')
reader_guide = Path('"'"'dev/doc/rtdb-engine-proof-evidence.md'"'"')
citation = re.search(r'"'"'\[Position theorems\]\(([^)]+)\)'"'"', reader_guide.read_text())[1]
assert legacy.is_symlink() and legacy.samefile(canonical)
assert (reader_guide.parent / citation).samefile(canonical)
assert subprocess.check_output(['"'"'git'"'"', '"'"'ls-files'"'"', '"'"'-s'"'"', str(legacy)], text=True).startswith('"'"'120000 '"'"')
with Path('"'"'verification/rtdb/inventory.tsv'"'"').open(newline='"'"''"'"') as source:
    row = next(row for row in csv.DictReader(source, delimiter='"'"'\t'"'"') if row['"'"'path'"'"'] == str(legacy))
assert row['"'"'state'"'"'] == '"'"'active'"'"' and row['"'"'target'"'"'] == '"'"'RTDB.Log.MessagePosition compatibility link'"'"'

root = Path.cwd()
sys.path.insert(0, str(root / '"'"'verification'"'"'))
verify = runpy.run_path(str(root / '"'"'verification/run.py'"'"'))['"'"'verify_lean_case'"'"']
manifest = json.loads(Path('"'"'verification/cases/lean-MessagePosition.json'"'"').read_text())
lean = Path.home() / '"'"'.elan/toolchains/leanprover--lean4---v4.35.0/bin/lean'"'"'
subprocess.run([str(lean), str(legacy)], check=True)
with tempfile.TemporaryDirectory(prefix='"'"'rtdb-position-link-'"'"') as tmp:
    scratch = Path(tmp)
    evidence = scratch / '"'"'evidence'"'"'
    evidence.mkdir()
    args = SimpleNamespace(lean=str(lean), evidence=evidence)
    for case in manifest['"'"'cases'"'"']:
        verify(args, scratch, {**manifest['"'"'defaults'"'"'], **case})
'` (.): exit 0

Result: PASS
