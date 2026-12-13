#!/bin/sh
set -eu
sh "$(dirname "$0")/check-record-boundary.sh"
sh "$(dirname "$0")/check-head-register-boundary.sh"
exec python3 -I -B "$(dirname "$0")/check-static.py" "$@"
