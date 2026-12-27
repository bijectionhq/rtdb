#!/bin/sh
set -u
cd "$(dirname "$0")/.." || exit 2

case "$#:$*" in
    0:) graph_mode=--landing; shell_mode=--missing-only ;;
    1:--full) graph_mode=; shell_mode= ;;
    *) echo "usage: $0 [--full]" >&2; exit 2 ;;
esac

failed=0
python3 -I -B verification/storage_rights.py || failed=1
python3 -I -B verification/credential_fields.py || failed=1
python3 -I -B dev/check-s3e-boundary.py || failed=1
python3 -I -B dev/check-logkeeper-pin.py || failed=1
python3 -I -B tools/crate-graph/check.py ${graph_mode:+"$graph_mode"} || failed=1
python3 -E -B verification/rtdb/shell_gate.py ${shell_mode:+"$shell_mode"} || failed=1
exit "$failed"
