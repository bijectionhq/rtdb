#!/bin/sh
set -eu

cd "$(dirname "$0")/.."

types='ShardPlacement|MarkFoldState'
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
    1) exit 0 ;;
    *) exit "$status" ;;
esac
