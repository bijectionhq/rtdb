#!/usr/bin/env bash
# Fails if a word IDEAL §12 renamed appears in rust/, dev/doc/, allium/ or aws/, if `drift_micros` is read outside the Store ordering clock,
# if the node's clock is read where erasure, collection or hold code judges a deadline, or if a field a positional
# encoding may reach is skipped while serializing, or if a Verus area's bindings to source no longer resolve.
# Logkeeper's and Bijection's own names (`journal_contract`, `journal_history`, Logkeeper's `JournalId`, the store's
# `place_journal_at` and `owned.journal`, the `signed-journal-v2` capability) and third-party text are not ours to rename.
set -uo pipefail
cd "$(dirname "$0")/.."

command -v rg >/dev/null || { echo "lint-vocabulary: ripgrep (rg) is required" >&2; exit 2; }

paths=(rust dev/doc allium aws)
excluded=(
  --glob '!rust/vendor/**'
  --glob '!**/*LICEN[CS]E*' --glob '!**/*COPYRIGHT*' --glob '!**/*NOTICE*' --glob '!**/ASSEMBLY_EXCEPTION'
  --glob '!rust/crates/kafka-connect/src/converter/charset/**'
  --glob '!rust/crates/java-date/data/**'
  --glob '!rust/crates/text/src/stop_words.rs'
  --glob '!rust/crates/java-date/src/java_regex/java_unicode_data.rs'
  --glob '!*.lock'
  --glob '!**/.terraform/**'
)

failed=0

# The allowlist: one `NAME<TAB>REGEX<TAB>why` per line, `#` for comments. A hit (`path:line:match`) of the check
# NAME that REGEX matches is an unrelated meaning of the word and passes.
allow_file=dev/lint-vocabulary.allow

# check NAME PATTERN ALLOWED [rg flags...]: every whole-word match of PATTERN, less the matches ALLOWED names in full.
check() {
  local name=$1 pattern=$2 allowed=$3
  shift 3
  local hits
  local raw status
  raw=$(rg --no-heading --line-number --only-matching -w "${excluded[@]}" "$@" -e "$pattern" "${paths[@]}")
  status=$?
  if ((status > 1)); then
    echo "lint-vocabulary: rg failed with status $status for '$name'" >&2
    exit 2
  fi
  hits=$(printf '%s' "$raw" | { if [[ -n $allowed ]]; then rg -v -e ":($allowed)\$"; else cat; fi; })
  local listed
  listed=$(awk -F'\t' -v name="$name" '$1 == name && $2 != "" { print $2 }' "$allow_file")
  if [[ -n $hits && -n $listed ]]; then
    hits=$(printf '%s\n' "$hits" | rg -v -f <(printf '%s\n' "$listed"))
  fi
  if [[ -n $hits ]]; then
    echo "Banned word '$name' (IDEAL §12):"
    echo "$hits"
    failed=1
  fi
}

check announce '[A-Za-z0-9_]*[Aa]nnounc[A-Za-z0-9_]*' '' -i
check holder '[A-Za-z0-9_]*holder[A-Za-z0-9_]*' '[A-Za-z0-9_]*[Pp]laceholder[A-Za-z0-9_]*|PLACEHOLDERS?|(Decode|Encode|Coder|CLDRMap)Holder' -i
check journal '[A-Za-z0-9_.-]*journal[A-Za-z0-9_-]*' \
  'journal[-_](contract|history)|JournalId|place_journal_at|owned\.journal|signed-journal-v2' -i
check JournalId 'JournalId' '' --glob '!rust/crates/log/src/keeper/mod.rs'
check incarnation '[A-Za-z0-9_]*incarnation[A-Za-z0-9_]*' '' -i
check inc 'inc|Inc' '' --glob '*.rs' --glob '*.md' --glob '*.adoc' --glob '*.allium' \
  --glob '!rust/crates/expr/**' --glob '!rust/crates/xtql/**' --glob '!rust/crates/java-date/src/java_regex/java_unicode_data.rs'
check head_lin '[A-Za-z0-9_]*head_lin[A-Za-z0-9_]*|HeadLin' '' \
  --glob '!rust/crates/fold-core/src/kafka.rs' --glob '!dev/doc/control-plane-cutover.md'
check q_W 'q_W|qW|q_w' '' --glob '!dev/doc/control-plane-cutover.md'
# residence -> writer (IDEAL §12). The writer meaning: `rtdb_multi::residence` -> `rtdb_multi::databases`,
# `Residences` -> `WriterDatabases`, `residence(db)`/`scratch(db)` -> `writer_database(db)`/`reader_database(db)`,
# `AgentParts::residences`/`Agent::residences()` -> `databases`, `MultiServing::*_residence*` -> `*_writer*`. No new
# name is a bare `writer`, so none reads as Logkeeper's segment writer (`open_writer`, `NodeWriter`, the writer key and
# tick). Other meanings: `LocalErasureResidence` -> `LocalErasureEnrollment`, `FragmentResidence` -> `FragmentOrigin`,
# `residence_trace` -> `authority_trace`. Memory residency (`resident`, `residency`) is not this word.
check residence '[A-Za-z0-9_]*residences?[A-Za-z0-9_]*' '' -i
# tenure -> writer epoch and upload tag (IDEAL §0.3): `Tenure` -> `WriterEpoch`, `TenureTag` -> `WriterUploadTag`,
# `TagWriter::Tenure` -> `TagWriter::Epoch`, `KeyFamily::TenureTag` -> `KeyFamily::UploadTag`, kernel `TenureKind` ->
# `AuthorityKind`.
check tenure '[A-Za-z0-9_]*tenure[A-Za-z0-9_]*' '' -i
# The writer lease is gone: a writer holds its seat by its own seal of the head, and loses it to a fence.
check 'writer lease' 'writer[ _-]leases?|lease[ _-]ticks?' '' -i
check shred '[A-Za-z0-9_]*shred[A-Za-z0-9_]*' '' -i
# A lineage position is a cut or a cap, never a basis (IDEAL §0.2); `RootBasis` and the read and transaction basis stay.
# `ForkBasis` -> `ForkOrigin`, `FORK_BASIS` -> `FORK_ROOT_BASIS` (its code `rtdb/fork-basis` is persisted and stays), a fork-basis
# pin -> a fork edge, `ForkBasisInTheGenesis` -> `ForkCutInTheGenesis`; the basis hold is gone.
check 'fork basis' '[A-Za-z0-9_]*fork[_ -]?basis[A-Za-z0-9_]*' '' -i
check 'basis hold' 'basis[_ -]hold' '' -i
check stamp 'StampSource|ChallengeStamps|StampedInterval|StampDecisionClock|KeeperStamps|NoStamps|FixedStamps|VirtualStamps|with_stamps|STAMP_DRIFT_MICROS' ''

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

# `drift_micros` is an ordering hint for the Store ordering clock: visibility, expiry, deletion and admission take
# keeper-witnessed time (`Log::witness`). Comments, field declarations and initialisers from a literal or constant
# pass; any other line naming it must be one of the reads below, so a new read anywhere fails.
drift_reads=(
  'rust/crates/writer/src/domain.rs:drift_micros: self.options.drift_micros,'
  'rust/crates/writer/src/multi.rs:if options.drift_micros < 0 {'
  'rust/crates/writer/src/multi/pipeline.rs:let skew = self.database.options.drift_micros;'
  # The DST fixture's virtual witness source, built only in Flight unit tests.
  'rust/crates/flight-sql/src/dst.rs:lower: Timestamp(now.saturating_sub(self.drift_micros)),'
  'rust/crates/flight-sql/src/dst.rs:upper: Timestamp(now.saturating_add(self.drift_micros)),'
)
drift_raw=$(rg --no-heading --line-number -w --glob '*.rs' "${excluded[@]}" -e drift_micros rust)
status=$?
if ((status > 1)); then
  echo "lint-vocabulary: rg failed with status $status for 'drift_micros'" >&2
  exit 2
fi
drift_hits=$(printf '%s' "$drift_raw" \
  | sed -E 's/^([^:]+):[0-9]+:[[:space:]]*/\1:/' \
  | rg -v -e '^[^:]+:///?' -e '^[^:]+:(pub )?drift_micros: [A-Za-z0-9_]+,$' \
  | grep -vxF -f <(printf '%s\n' "${drift_reads[@]}"))
if [[ -n $drift_hits ]]; then
  echo "drift_micros read outside the Store ordering clock and its options plumbing:"
  echo "$drift_hits"
  failed=1
fi

# Erasure deadlines, disposal deadlines and holds are judged by keeper-witnessed time (`Log::witness`), never by the
# node's clock. In the erasure, collection and hold code, any read of the node's clock must be one of the reads below,
# each of which only orders or paces work, so a new read anywhere fails.
clock_files=(
  rust/crates/erasure/src/passes/erasure.rs rust/crates/erasure/src/passes/collection.rs rust/crates/erasure/src/passes/collector.rs rust/crates/fold-persisted/src/ledger/erase_ledger.rs
  rust/crates/erasure/src/passes/erase_progress.rs rust/crates/erasure/src/passes/erasure/*.rs
  rust/crates/writer/src/multi/reclaim.rs rust/crates/writer/src/multi/obligations.rs
  rust/crates/writer/src/multi/store_hold.rs rust/crates/writer/src/multi/park.rs rust/crates/writer/src/multi/erasure.rs
)
clock_reads=(
  # When the next disposal pass runs.
  'rust/crates/erasure/src/passes/collection.rs:Timestamp((self.storage.options().clock)().0.saturating_add(micros(self.storage.options().disposal_pace)))'
  # What the parked database's timers are ordered from, and when the weekly sampled sweep is due.
  'rust/crates/writer/src/multi/obligations.rs:let now = (self.database.clock)();'
  # A failed custody key destroy's due item, due at once.
  'rust/crates/writer/src/multi/reclaim.rs:let set = ObligationSet { through, obligations: vec![Obligation { at: (self.database.clock)(), reason: ObligationReason::Revoke }] };'
  # A failed erase on a newly published root needs a due item at once.
  'rust/crates/writer/src/multi/erasure.rs:let set = ObligationSet { through: 0, obligations: vec![Obligation { at: (self.database.clock)(), reason: ObligationReason::Erase }] };'
  # The transport's local sample of a Store hold's remaining allowance, which the keepers' upper bound decided.
  'rust/crates/writer/src/multi/store_hold.rs:let wall = SystemTime::now();'
)
clock_raw=$(rg --no-heading --line-number -e 'options(\(\))?\.clock\)\(\)|\(self\.(database\.)?clock\)\(\)|SystemTime::now\(\)' "${clock_files[@]}")
status=$?
if ((status > 1)); then
  echo "lint-vocabulary: rg failed with status $status for the node's clock" >&2
  exit 2
fi
clock_hits=$(printf '%s' "$clock_raw" \
  | sed -E 's/^([^:]+):[0-9]+:[[:space:]]*/\1:/' \
  | rg -v -e '^[^:]+:///?' \
  | grep -vxF -f <(printf '%s\n' "${clock_reads[@]}"))
if [[ -n $clock_hits ]]; then
  echo "the node's clock read where a deadline or hold is judged; use keeper-witnessed time:"
  echo "$clock_hits"
  failed=1
fi

# The transaction record, the adapter frame, the replication admission and the catalog pages are positional bincode:
# a field skipped while serializing shifts every field after it, and the value no longer decodes. In the crates whose
# types those encodings reach, a field may be skipped only where its type is encoded self-describingly alone, as named
# below by file and field.
positional_crates=(tx budget value columnar format plan sql query spatial expr keys unit-store metrics fold-core fold-persisted maintenance)
self_describing_skips=(
  'rust/crates/fold-persisted/src/ledger/erase_ledger.rs:source_cursor'
  'rust/crates/format/src/diagnostics.rs:(code|data|message)'
  'rust/crates/fold-persisted/src/meta/fold_meta.rs:(ancestors|attached|count_epochs|custody|definitions|edge|erase_by|erasures_closed_through|evicted_restore|fork_caps|fork_depth|fork_pins|format_floor|history_window_micros|index_since|kept_names|last_store_reading|latest_custody_revocation|pins|restores|scoped_holds|shard_placement|source|source_cursor|source_reinstated|source_replay_below|store_history_floor|store_writer_fences|succeeds_loss|witnessed_lo)'
  'rust/crates/fold-persisted/src/meta/fold_meta/custody.rs:(created_at|original|releases|reservations|revoked_at)'
  # The placement map is reached only through fold metadata's CBOR.
  'rust/crates/fold-persisted/src/meta/fold_meta/shard_placement.rs:(lease|prepared|streams)'
  'rust/crates/fold-persisted/src/store_writer.rs:claim'
  'rust/crates/plan/src/relation.rs:(ascending_id|corpus|nullness|offset|ordered_top_k|score)'
  'rust/crates/storage/src/reclaim/image.rs:key_settlements'
  # The binary record writes a receipt through `record_receipt`, which leaves these two out.
  'rust/crates/tx/src/transact.rs:(adapter|store_reading)'
  'rust/crates/tx/src/transact/address_close.rs:(audit|log_erasure)'
  'rust/crates/tx/src/transact/receipts.rs:(installed|receipt_namespace|timed_store|workload|workload_digest)'
  'rust/crates/tx/src/transaction_api/workload.rs:authoring_controls'
  'rust/crates/tx/src/transaction_api/workload.rs:clear_source_tables'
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

# The crate-graph checks enforce the layer and module-path policy in dev/doc/crate-graph-target.md.
# For its other checks (dev/doc/crate-graph.md §9), a persisted name changes only with a FORMAT_VERSION bump, and
# stale references in verification/, bindings/, allium/, dev/doc/ and docs/ stay at or below their baseline, and no
# new effect enters a pure crate, no new read of the node's clock enters a kernel crate, and the §7 dissolution of
# rtdb-writer into new band crates closes no crate cycle.
python3 -I -B tools/crate-graph/check.py || failed=1
python3 -I -B tools/crate-graph/root_entrypoints.py || failed=1

# Register key declarations and the IAM policies that grant access to them live in separate files.
python3 -I -B tools/registers-iam/check.py || failed=1

python3 -I -B dev/lint-proto-schema.py || failed=1
# Parallel lanes can take the same next free field number in different places without a textual conflict.
python3 -I -B dev/lint-proto-numbers.py || failed=1
# Two lanes bumping FORMAT_VERSION to the same next number merge cleanly; each format keeps one cutover row.
python3 -I -B dev/lint-format-rows.py || failed=1

# A Verus area whose required function, mutation `find` or `#[path]` source no longer resolves (static; no Verus run).
python3 -I -B verification/rtdb/check_verus_bindings.py || failed=1

python3 -B verification/rtdb/shell_gate.py || failed=1
python3 -B verification/rtdb/shell_gate.py --selftest || failed=1

exit $failed
