#!/bin/sh
set -eu
python3 -I -B "$(dirname "$0")/check-s3e-boundary.py"
exec python3 -I -B "$(dirname "$0")/check-static.py" "$@"
