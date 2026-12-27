#!/usr/bin/env bash
# The build-free landing gate (DEVIATIONS item 12): fails if a segment predecessor is compared directly, if a field a
# positional encoding may reach is skipped while serializing, on committed conflict markers, on a law cited from
# Bijection, on a crate-graph,
# persisted-name, purity, sealed-unit, root-entrypoint, proto or schema-family violation, if a Verus
# area's bindings to source no longer resolve, or if a proof shell or its mutation self-test fails.
# Runs only under bash: process substitution and [[ ]] below are bash-only, and under sh they print syntax errors
# while the script still exits 0, silently skipping checks. Re-exec under bash when started by another shell.
# (macOS /bin/sh is bash in POSIX mode, which also rejects process substitution.)
if [ -z "${BASH_VERSION:-}" ] || shopt -oq posix 2>/dev/null; then exec bash "$0" "$@"; fi
set -uo pipefail
cd "$(dirname "$0")/.."

command -v rg >/dev/null || { echo "lint-vocabulary: ripgrep (rg) is required" >&2; exit 2; }

failed=0

# Compare a segment roll through continuation_of. The predecessor variant can still select the path to take.
field_path='(?:\b\w+\s*\.\s*)*'
genesis_predecessor='\b(?:\w*genesis|genesis_\w+)\s*\.\s*predecessor\b'
predecessor_field="${field_path}(?:${genesis_predecessor}|\b\w+\s*\.\s*predecessor\s*\.\s*(?:base|chain|end|fence|id|members|seal|checkpoint)\b)"'(?:\s*\.\s*\w+)*'
predecessor_value="${field_path}"'\b\w+\s*\.\s*predecessor\b'
comparison='(?:==|!=|<=?|>=?)'
operand_prefix='(?:[&*(!]\s*)*'
comparison_method='\.\s*(?:eq|ne|lt|le|gt|ge|cmp|partial_cmp)\s*\('
continuity_hits=$(rg -U --no-heading --line-number --glob '*.rs' \
  --glob '!rust/crates/log/src/segment_continuity.rs' \
  -e "${predecessor_field}"'\s*(?:\)\s*)*'"${comparison}" \
  -e "${comparison}"'\s*'"${operand_prefix}${predecessor_field}" \
  -e "${predecessor_field}\s*${comparison_method}|${comparison_method}\s*${operand_prefix}${predecessor_field}" \
  -e "${predecessor_value}\s*${comparison}\s*${operand_prefix}${predecessor_value}" \
  -e "${predecessor_value}\s*(?:==|!=)\s*${operand_prefix}Predecessor::" \
  -e "Predecessor::\w+\s*(?:==|!=)\s*${operand_prefix}${predecessor_value}" rust)
status=$?
if ((status > 1)); then
  echo "lint-vocabulary: rg failed with status $status for segment continuity" >&2
  exit 2
fi
if [[ -n $continuity_hits ]]; then
  echo "Direct comparison of segment predecessor fields. Call continuation_of:"
  echo "$continuity_hits"
  failed=1
fi

# The replication admission, the catalog pages and a write intent's fingerprint are positional bincode (a
# transaction's record, canonical request and submit frame are the tx family's protobuf): a field skipped while
# serializing shifts every field after it, and the value no longer decodes or digests as it did. In the crates whose
# types those encodings reach, a field may be skipped only where its type is encoded self-describingly alone, as named
# below by file and field.
positional_crates=(tx tx-contract budget value index columnar format history plan sql query sql-indexes lang eval keys unit-store catalog cow-tree fold-core fold-persisted maintenance)
self_describing_skips=(
  'rust/crates/erase-ledger/src/erase_ledger.rs:(anchors|shards|scoped_partitions|custody_edep)'
  'rust/crates/erase-ledger/src/masking_mark.rs:publisher_marks'
  'rust/crates/value/src/diagnostics.rs:(code|data|message)'
  'rust/crates/fold-persisted/src/meta/fold_meta.rs:(admitted_schemas|ancestors|attached|count_epochs|custody|definitions|edge|erase_by|erasures_closed_through|evicted_restore|fork_caps|fork_depth|fork_pins|history_window_micros|index_since|kept_names|latest_custody_revocation|pins|restores|scoped_holds|shard_placement|succeeds_loss|witnessed_lo)'
  'rust/crates/fold-persisted/src/meta/fold_meta/custody.rs:(created_at|original|releases|reservations|revoked_at)'
  # The placement map is reached only through fold metadata's CBOR.
  # A row-deadline timer is JSON alone: an invitation's payload and the fired index's register envelope.
  'rust/crates/row-deadlines/src/lib.rs:(target|escrow)'
  'rust/crates/plan/src/relation.rs:(ascending_id|corpus|includes_expired|nullness|offset|ordered_top_k|score)'
  # The binary record writes a receipt through `record_receipt`, which leaves this out.
  'rust/crates/tx-contract/src/receipt.rs:adapter'
)
skip_roots=("${positional_crates[@]/#/rust/crates/}")
skip_roots=("${skip_roots[@]/%//src}")
skip_attribute='#\[serde\([^\n]*skip_serializing'
skip_fields=$(rg -U --no-heading --only-matching --glob '*.rs' -r '$1' \
  -e "$skip_attribute"'[^\n]*\n(?:[ \t]*(?:#\[|///)[^\n]*\n)*[ \t]*(?:pub(?:\([a-z:]+\))? )?([a-z_0-9]+):' "${skip_roots[@]}")
status=$?
skip_sites=$(rg --no-heading --count-matches --glob '*.rs' -e "$skip_attribute" "${skip_roots[@]}")
sites_status=$?
if ((status > 1 || sites_status > 1)); then
  echo "lint-vocabulary: rg failed for 'skip_serializing'" >&2
  exit 2
fi
if (($(printf '%s' "$skip_fields" | grep -c .) != $(printf '%s\n' "$skip_sites" | awk -F: '{n += $NF} END {print n + 0}'))); then
  echo "skip_serializing on something other than a named field, in a crate a positional encoding reaches:"
  printf '%s\n' "$skip_sites"
  failed=1
fi
skip_hits=$(printf '%s' "$skip_fields" | rg -v -e "^($(IFS='|'; echo "${self_describing_skips[*]}"))\$")
if [[ -n $skip_hits ]]; then
  echo "A field a positional (bincode) encoding may reach is skipped while serializing:"
  echo "$skip_hits"
  failed=1
fi

# Nothing builds until the final pass, so a committed merge conflict would go unseen: refuse conflict markers in any
# tracked file.
markers=$(git grep -n -I -E '^(<<<<<<<|>>>>>>>)( |$)' -- . || true)
if [[ -n $markers ]]; then
  echo "Unresolved merge conflict markers:"
  echo "$markers"
  failed=1
fi

# Shared laws flow from Logkeeper to RTDB to Bijection. RTDB states its own storage laws and cites none from above it.
upward=$(git grep -n -I -E "Bijection[./](Laws|Theory|Base)|Bijection('s)?( Lean)? \`?(Laws|Theory)[./]|^import Bijection" -- .)
status=$?
if ((status > 1)); then
  echo "lint-vocabulary: git grep failed with status $status for upward law citations" >&2
  exit 2
fi
if [[ -n $upward ]]; then
  echo "A law of Bijection cited from RTDB. Cite the RTDB or Logkeeper law, or state it under verification/rtdb/RTDB:"
  echo "$upward"
  failed=1
fi

# The crate-graph checks enforce the layer and module-path policy in dev/architecture/README.md.
dev/check-static.sh --full || failed=1
python3 -I -B verification/credential_fields.py --self-test || failed=1
python3 -I -B tools/crate-graph/tools/test_persisted.py || failed=1
python3 -I -B tools/crate-graph/tools/test_production_features.py || failed=1
python3 -I -B tools/crate-graph/purity.py --selftest || failed=1
python3 -I -B tools/crate-graph/error_codes.py --selftest || failed=1
python3 -I -B tools/crate-graph/sealed.py --selftest || failed=1
python3 -I -B tools/crate-graph/root_entrypoints.py --self-test || failed=1
python3 -I -B tools/crate-graph/kernel_vocabulary.py --selftest || failed=1

# Protobuf numbering, reservations, and owner-crate compilation across rust/proto/ and rust/crates/*/proto/.
python3 -I -B dev/lint-proto-schemas.py || failed=1
python3 -I -B dev/lint-proto-schemas.py --selftest || failed=1
# Per-family Schema / SchemaId / SchemaAdmitted invariants (replaces global FORMAT_VERSION / lint-format-rows.py).
python3 -I -B dev/lint-schema-families.py || failed=1
python3 -I -B dev/lint-schema-families.py --selftest || failed=1
# Every stored kind has its row in dev/architecture/stored-growth.md.
python3 -I -B dev/lint-stored-growth.py || failed=1
python3 -I -B dev/lint-stored-growth.py --selftest || failed=1
# contracts/telemetry.json publishes what the sources emit and the alert rules read.
python3 -I -B dev/lint-telemetry-contract.py || failed=1
python3 -I -B dev/lint-telemetry-contract.py --selftest || failed=1
# contracts/signing-domains.json publishes every context that RTDB signs under.
python3 -I -B dev/lint-signing-domains.py || failed=1
python3 -I -B dev/lint-signing-domains.py --selftest || failed=1
# contracts/topology.json publishes the outputs of the cell's module and what its Terraform holds.
python3 -I -B dev/lint-topology-contract.py || failed=1
python3 -I -B dev/lint-topology-contract.py --selftest || failed=1
# contracts/verification.json publishes RTDB's proof areas and their status.
python3 -I -B dev/lint-verification-contract.py || failed=1
python3 -I -B dev/lint-verification-contract.py --selftest || failed=1
# No tag of a digest, a code, a derived key or a signature begins another one.
python3 -I -B tools/crate-graph/domain_tags.py || failed=1
python3 -I -B tools/crate-graph/domain_tags.py --selftest || failed=1

# A Verus area whose required function, mutation `find` or `#[path]` source no longer resolves (static; no Verus run).
python3 -I -B verification/rtdb/check_verus_bindings.py || failed=1

python3 -E -B verification/rtdb/shell_gate.py --selftest || failed=1

exit $failed
