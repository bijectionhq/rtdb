# W1 position-retirement-landed

- SHA: `ff1189b7a67c7d7b3a0b774032c7f24fd94c4ea9`
- Host: `sachas-mini-2.home`
- Range: `ff1189b7a67c7d7b3a0b774032c7f24fd94c4ea9..ff1189b7a67c7d7b3a0b774032c7f24fd94c4ea9`
- Worktree changes: none
- free_disk_gib: 49.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_inventory.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import json
from pathlib import Path
import re

legacy = Path('"'"'verification/lean/MessagePosition.lean'"'"')
canonical = Path('"'"'verification/rtdb/RTDB/Log/MessagePosition.lean'"'"')
guide = Path('"'"'dev/doc/rtdb-engine-proof-evidence.md'"'"')
citation = re.search(r'"'"'\[Position theorems\]\(([^)]+)\)'"'"', guide.read_text())[1]
manifest = json.loads(Path('"'"'verification/cases/lean-MessagePosition.json'"'"').read_text())
assert not legacy.exists() and not legacy.is_symlink()
assert (guide.parent / citation).resolve() == canonical.resolve() and canonical.is_file()
assert manifest['"'"'defaults'"'"']['"'"'args'"'"'] == manifest['"'"'defaults'"'"']['"'"'files'"'"'] == [str(canonical)]
assert all(change['"'"'file'"'"'] == str(canonical)
           for case in manifest['"'"'cases'"'"'] for change in case.get('"'"'mutations'"'"', ()))
print('"'"'The legacy path is gone. The guide and all three release cases use the canonical proof.'"'"')'` (.): exit 0

Result: PASS
