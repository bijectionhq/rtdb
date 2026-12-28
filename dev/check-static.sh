#!/bin/sh
set -u
cd "$(dirname "$0")/.." || exit 2

case "$#:$*" in
    0:) shell_mode=--missing-only ;;
    1:--full) shell_mode= ;;
    *) echo "usage: $0 [--full]" >&2; exit 2 ;;
esac

failed=0
python3 -I -B verification/storage_rights.py || failed=1
python3 -I -B verification/credential_fields.py || failed=1
python3 -I -B dev/check-s3e-boundary.py || failed=1
python3 -I -B dev/check-logkeeper-pin.py || failed=1
python3 -I -B dev/lint-proto-schemas.py || failed=1
python3 -I -B dev/lint-schema-families.py || failed=1
python3 -I -B dev/lint-signing-domains.py || failed=1
python3 -I -B dev/lint-stored-growth.py || failed=1
python3 -I -B dev/lint-telemetry-contract.py || failed=1
python3 -I -B dev/lint-topology-contract.py || failed=1
python3 -I -B dev/lint-verification-contract.py || failed=1
python3 -I -B tools/crate-graph/check.py || failed=1
python3 -E -B verification/rtdb/shell_gate.py ${shell_mode:+"$shell_mode"} || failed=1
exit "$failed"
