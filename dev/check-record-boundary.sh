#!/bin/sh
set -eu

cd "$(dirname "$0")/.."

record_types='AdoptedTail|CopyKind|HoldSpec|HolderSlots|LastGrant|LossBatchOwner|LossDecision|LossRefutation|MarkGrant|MarkIssued|PlacedRecord|RecordScope|ScopedErase|ShardRecord|ShareKind|ShareRef|XactCutoverScan|XactOpening|XactOutcome'

status=0
git grep --untracked --exclude-standard -nE \
    "(^|[^[:alnum:]_])($record_types)([^[:alnum:]_]|$)|(^|[^[:alnum:]_])rtdb_shard_proof[[:space:]]*::[[:space:]]*record([^[:alnum:]_]|$)" \
    -- ':(glob)rust/crates/**/*.rs' \
    ':(exclude)rust/crates/shard/**' \
    ':(exclude)rust/crates/shard-api/**' \
    ':(exclude)rust/crates/shard-proof/**' || status=$?
case "$status" in
    0) echo "Base crates must carry placed operations as opaque extension bytes" >&2; exit 1 ;;
    1) ;;
    *) exit "$status" ;;
esac

# Git grep nominates files; match across lines so a grouped import cannot
# conceal either the record module or its uniquely qualified Share type.
python3 -I -B - <<'PYTHON'
from pathlib import Path
import re
import subprocess
import sys

sources = subprocess.run(
    ["git", "grep", "--untracked", "--exclude-standard", "-lz", "-w", "rtdb_shard_proof",
     "--", ":(glob)rust/crates/**/*.rs", ":(exclude)rust/crates/shard/**",
     ":(exclude)rust/crates/shard-api/**", ":(exclude)rust/crates/shard-proof/**"],
    capture_output=True,
)
if sources.returncode not in (0, 1):
    sys.stderr.buffer.write(sources.stderr)
    sys.exit(sources.returncode)

imports = re.compile(r"\brtdb_shard_proof\s*::\s*(?:(record|Share)\b|\{([^}]*)\})")
failed = False
for path in sources.stdout.decode().split("\0"):
    if not path:
        continue
    source = Path(path).read_text(encoding="utf-8")
    for match in imports.finditer(source):
        if match[1] or re.search(r"\b(?:record|Share)\b", match[2]):
            line = source.count("\n", 0, match.start()) + 1
            print(f"{path}:{line}: Base crates must use opaque record extensions", file=sys.stderr)
            failed = True
sys.exit(failed)
PYTHON
