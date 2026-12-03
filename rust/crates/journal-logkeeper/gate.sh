#!/usr/bin/env bash
set -euo pipefail

# From the verified Logkeeper checkout, run the registered gate as:
# LK_W9_GATE_HELD=1 RTDB_ROOT=/path/to/rtdb \
#   LOGKEEPER_RTDB_GATE=/path/to/rtdb/rust/crates/journal-logkeeper/gate.sh \
#   python3 verification/wave/gate.py W9
# The registered gate acquires the machine semaphore before launching this child.
if [[ $# != 1 || ! $1 =~ ^[0-9a-f]{40}$ ]]; then
    echo "usage: gate.sh LOGKEEPER_SHA" >&2
    exit 2
fi
if [[ ${LK_W9_GATE_HELD:-0} != 1 ]]; then
    echo "Launch this child through the registered W9 gate with LK_W9_GATE_HELD=1" >&2
    exit 2
fi

root_hint=${RTDB_ROOT:-"$(dirname "${BASH_SOURCE[0]}")/../../.."}
root=$(cd "$root_hint" && pwd -P)
export BIJECTION_LOCAL_EXECUTION=owner-authorized
export CARGO_TARGET_DIR="$HOME/code/kernel-wave/targets/rtdb-t2"
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_TERM_COLOR=never
export CARGO_PROFILE_DEV_DEBUG=0 RUSTUP_TOOLCHAIN=1.94.1
export RTDB_HEAVY=/usr/bin/env

worktree=$(git -C "$root" status --porcelain)
if [[ -n $worktree ]]; then
    echo "W9 needs a clean RTDB worktree" >&2
    exit 1
fi
rtdb_sha=$(git -C "$root" rev-parse HEAD)
rtdb_main_sha=$(git -C "$root" rev-parse origin/main)
if ! git -C "$root" merge-base --is-ancestor "$rtdb_sha" "$rtdb_main_sha"; then
    echo "W9 evidence requires the tested RTDB commit on origin/main" >&2
    exit 1
fi
printf 'RTDB commit: %s\nRTDB origin/main: %s\nWorktree changes: none\n' "$rtdb_sha" "$rtdb_main_sha"

manifest="$root/verification/rtdb/lake-manifest.json"
if [[ ! -f $manifest ]]; then
    echo "W9 needs the shared Logkeeper pin in $manifest" >&2
    exit 1
fi

python3 - "$manifest" "$1" <<'PY'
import json
from pathlib import Path
import sys

sources = json.loads(Path(sys.argv[1]).read_text())["packages"]
pins = [source.get("rev") for source in sources if source["name"] == "logkeeper"]
if pins != [sys.argv[2]]:
    raise SystemExit(f"Expected Lean Logkeeper pin {sys.argv[2]}, got {pins}")
PY

runner="$root/verification/rtdb/system/run.py"
if [[ ! -f $runner ]]; then
    echo "W9 needs the registered RTDB system trace runner at $runner" >&2
    exit 1
fi

cd "$root"
W9_LOGKEEPER_PIN="$1" python3 rust/crates/journal-logkeeper/evidence/check-fmt-v3.py
printf 'Logkeeper pin: %s\n' "$1"

cd "$root/rust"
cargo test --locked -p rtdb-journal-logkeeper --features= -- --test-threads=1
cargo test --locked -p rtdb-journal-logkeeper --features=system-trace -- --test-threads=1
if ! dst=$(cargo test --locked -p rtdb-journal-logkeeper --lib --features=system-trace,dst -- \
    scheduled_ fixture_stamp_authenticates_the_challenge_and_distinct_keeper_shares --test-threads=1 2>&1); then
    printf '%s\n' "$dst" >&2
    exit 1
fi
printf '%s\n' "$dst"
for test_name in \
    scheduled_custody_preserves_a_batch_with_a_lost_acknowledgement \
    scheduled_keeper_handoff_replays_a_lost_reply_and_terminal_head \
    fixture_stamp_authenticates_the_challenge_and_distinct_keeper_shares; do
    if ! rg -q "^test .*::$test_name \.\.\. ok$" <<< "$dst"; then
        echo "Keeper-backed adapter test did not pass: $test_name" >&2
        exit 1
    fi
done
python3 "$runner" --seeds 500

observed_sha=$(git -C "$root" rev-parse HEAD)
worktree=$(git -C "$root" status --porcelain)
if [[ $observed_sha != "$rtdb_sha" || -n $worktree ]]; then
    echo "RTDB commit or worktree changed during W9" >&2
    exit 1
fi
