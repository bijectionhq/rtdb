#!/bin/sh
set -eu

cd "$(dirname "$0")/.."

record_types='AdoptedTail|CopyKind|HoldSpec|HolderSlots|LastGrant|LossBatchOwner|LossDecision|LossRefutation|MarkGrant|MarkIssued|PlacedRecord|RecordScope|ScopedErase|ShardRecord|ShareKind|ShareRef|XactCutoverScan|XactOpening|XactOutcome'

# The shard-proof record module also owns Share, whose unqualified name is
# used independently by the base budget and history code.
status=0
git grep --untracked --exclude-standard -nE \
    "(^|[^[:alnum:]_])($record_types)([^[:alnum:]_]|$)|(^|[^[:alnum:]_])rtdb_shard_proof[[:space:]]*::[[:space:]]*record([^[:alnum:]_]|$)" \
    -- ':(glob)rust/crates/**/*.rs' \
    ':(exclude)rust/crates/shard/**' \
    ':(exclude)rust/crates/shard-api/**' \
    ':(exclude)rust/crates/shard-proof/**' || status=$?
case "$status" in
    0) echo "Base crates must carry placed operations as opaque extension bytes" >&2; exit 1 ;;
    1) exit 0 ;;
    *) exit "$status" ;;
esac
