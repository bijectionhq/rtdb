#!/usr/bin/env bash
# Measures RTDB's crate and module boundaries from source; builds nothing.
# usage: tools/crate-graph/run.sh [OUT_DIR] [--self-test]
# Writes OUT_DIR (default rust/target/crate-graph) with meta.json, crates.json, edges.json and one .txt report per
# script; dev/doc/crate-graph.md is written from these. Appends the headline numbers for HEAD to trend.jsonl.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
out="$repo/rust/target/crate-graph"
self_test=0
for arg in "$@"; do
  case "$arg" in
    --self-test) self_test=1 ;;
    *) out="$arg" ;;
  esac
done
mkdir -p "$out"
py() { PYTHONDONTWRITEBYTECODE=1 python3 -I "$@"; }

if ((self_test)); then
  py "$here/tools/test_usage.py"
  py "$here/tools/test_deadmods.py"
  py "$here/tools/test_deaditems.py"
  py "$here/tools/test_persisted.py"
  py "$here/tools/test_modgraph.py"
  py "$here/tools/test_cyclegate.py"
  py "$here/tools/test_ideal.py"
  py "$here/tools/test_stalerefs.py"
  py "$here/tools/test_purity.py"
  py "$here/tools/test_features.py"
  py "$here/tools/test_concepts.py"
  py "$here/tools/test_trend.py"
fi

(cd "$repo/rust" && cargo metadata --no-deps --offline --format-version 1) > "$out/meta.json"

step() {
  local name=$1
  shift
  echo "== $name"
  py "$@" > "$out/$name.txt"
  head -n 3 "$out/$name.txt"
}

step graph "$here/graph.py" "$out/meta.json" "$out"
step usage "$here/usage.py" "$out/meta.json" "$out"
step testonly "$here/testonly.py" "$out"
step analyze "$here/analyze.py" "$out"
step global "$here/global.py" "$out"
step modules "$here/modules.py" "$out/meta.json" "$out"
step surface "$here/surface.py" "$out/meta.json" "$out"
step ideal "$here/ideal.py" "$out"
step whatif "$here/whatif.py" "$out"
step modgraph "$here/modgraph.py" "$out/meta.json" "$out" --json
step stalerefs "$here/stalerefs.py" --meta "$out/meta.json" --print
step purity "$here/purity.py" --meta "$out/meta.json" --print
step features "$here/features.py" "$out/meta.json" "$out"
step concepts "$here/concepts.py" "$out/meta.json" "$out"
step deadmods "$here/tools/deadmods.py" "$out/meta.json" --json "$out/deadmods.json"
step deaditems "$here/tools/deaditems.py" "$out/meta.json" --json "$out/deaditems.json"
py "$here/trend.py" --append "$out"
echo "reports in $out"
