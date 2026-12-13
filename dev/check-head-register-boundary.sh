#!/bin/sh
set -eu

cd "$(dirname "$0")/.."

types='ShardPlacement|MarkFoldState|PlacedDecide|placement_epoch|shard_placement|with_shard_placement|mark_fold_state'
messages='PlacedHeadSnapshot|PlacementTrailSnapshot'
proto='placement(_trail)?\.proto|proto[[:space:]]*::[[:space:]]*(PlacedHeadSnapshot|PlacementTrailSnapshot)|PLACED_HEAD_SNAPSHOT_(ID|NAME)|PLACEMENT_TRAIL_(ID|NAME)'

status=0
git grep --untracked --exclude-standard -nE \
    "(^|[^[:alnum:]_])($types|$proto)([^[:alnum:]_]|$)|(^|[^[:alnum:]_.])($messages)([^[:alnum:]_]|$)" \
    -- ':(glob)rust/crates/**' \
    ':(exclude)rust/crates/shard/**' \
    ':(exclude)rust/crates/shard-api/**' \
    ':(exclude)rust/crates/shard-proof/**' || status=$?
case "$status" in
    0) echo "Base crates must use the opaque head arm and its decision ports" >&2; exit 1 ;;
    1) ;;
    *) exit "$status" ;;
esac

# Host installs the runtime at the composition root. Existing serving and
# fixture couplings are tracked line for line until the runtime cutover.
python3 -I -B - <<'PYTHON'
from collections import Counter
from pathlib import Path
import re
import subprocess
import sys

candidates = subprocess.run(
    ["git", "grep", "--untracked", "--exclude-standard", "-lz", "-w", "rtdb_shard",
     "--", ":(glob)rust/crates/**/*.rs", ":(exclude)rust/crates/shard/**",
     ":(exclude)rust/crates/shard-api/**", ":(exclude)rust/crates/shard-proof/**",
     ":(exclude)rust/crates/host/**"],
    capture_output=True,
)
if candidates.returncode not in (0, 1):
    sys.stderr.buffer.write(candidates.stderr)
    sys.exit(candidates.returncode)

allow = Counter(Path("dev/head-register-runtime-imports.allow").read_text(encoding="utf-8").splitlines())
failed = False
for path in candidates.stdout.decode().split("\0"):
    if not path:
        continue
    source = Path(path).read_text(encoding="utf-8")
    for match in re.finditer(r"\brtdb_shard\s*::", source):
        start = source.rfind("\n", 0, match.start()) + 1
        end = source.find("\n", match.end())
        usage = source[start:end if end >= 0 else len(source)].replace("\n", r"\n").strip()
        key = f"{path}\t{usage}"
        if allow[key] > 0:
            allow[key] -= 1
            continue
        line = source.count("\n", 0, start) + 1
        print(f"{path}:{line}: Route shard runtime calls through an installed port", file=sys.stderr)
        failed = True
sys.exit(failed)
PYTHON
