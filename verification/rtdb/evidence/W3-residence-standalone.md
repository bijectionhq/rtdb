# W3 residence-standalone

- SHA: `0b46eda89307d655e3561c2d818fa892655dd9cf`
- Host: `sachas-mini.home`
- Range: `HEAD~1..HEAD`
- Worktree changes: none
- free_disk_gib: 34.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-residence-without-recovery.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B verification/run.py --list` (.): exit 0

Result: PASS

The first command used the following script from the repository root.

```python
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path.cwd() / 'verification'))
sys.modules['recovery_trace'] = None

from residence_trace import digest, project

assert digest([*range(31), 255])
for invalid in ([0] * 31, [0] * 33, [0] * 31 + [True],
                [0] * 31 + [-1], [0] * 31 + [256], bytes(32)):
    assert not digest(invalid)

source = Path('verification/traces/residence-authorities.json')
observations = json.loads(source.read_text())
assert len(project(observations)) == len(observations['events'])
print('Residence projection and exact digest checks passed with the recovery checker unavailable')
```
