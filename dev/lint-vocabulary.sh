#!/usr/bin/env bash
# Fails if a word IDEAL §12 renamed appears in rust/, dev/doc/, allium/ or aws/, or if `drift_micros` is read outside the Store ordering clock.
# Logkeeper's and Bijection's own names (`journal_contract`, `journal_history`, Logkeeper's `JournalId`, the store's
# `place_journal_at` and `owned.journal`, the `signed-journal-v2` capability) and third-party text are not ours to rename.
set -uo pipefail
cd "$(dirname "$0")/.."

command -v rg >/dev/null || { echo "lint-vocabulary: ripgrep (rg) is required" >&2; exit 2; }

paths=(rust dev/doc allium aws)
excluded=(
  --glob '!rust/vendor/**'
  --glob '!**/*LICEN[CS]E*' --glob '!**/*COPYRIGHT*' --glob '!**/*NOTICE*' --glob '!**/ASSEMBLY_EXCEPTION'
  --glob '!rust/crates/kafka/src/connect/converter/charset/**'
  --glob '!rust/crates/java-date/data/**'
  --glob '!rust/crates/text/src/stop_words.rs'
  --glob '!rust/crates/expr/src/string/java_unicode_data.rs'
  --glob '!*.lock'
  --glob '!**/.terraform/**'
)

failed=0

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
check JournalId 'JournalId' '' --glob '!rust/crates/logkeeper/src/lib.rs'
check incarnation '[A-Za-z0-9_]*incarnation[A-Za-z0-9_]*' '' -i
check inc 'inc|Inc' '' --glob '*.rs' --glob '*.md' --glob '*.adoc' --glob '*.allium' \
  --glob '!rust/crates/expr/**' --glob '!rust/crates/xtql/**'
check head_lin '[A-Za-z0-9_]*head_lin[A-Za-z0-9_]*|HeadLin' '' \
  --glob '!rust/crates/fold/src/kafka.rs' --glob '!rust/crates/kafka/src/barrier.rs' --glob '!dev/doc/control-plane-cutover.md'
check q_W 'q_W|qW|q_w' '' --glob '!dev/doc/control-plane-cutover.md'
check stamp 'StampSource|ChallengeStamps|StampedInterval|StampDecisionClock|KeeperStamps|NoStamps|FixedStamps|VirtualStamps|with_stamps|STAMP_DRIFT_MICROS' ''

# `drift_micros` is an ordering hint for the Store ordering clock: visibility, expiry, deletion and admission take
# keeper-witnessed time (`Log::witness`). Comments, field declarations and initialisers from a literal or constant
# pass; any other line naming it must be one of the reads below, so a new read anywhere fails.
drift_reads=(
  'rust/crates/db/src/domain.rs:drift_micros: self.options.drift_micros,'
  'rust/crates/db/src/multi.rs:if options.drift_micros < 0 {'
  'rust/crates/db/src/multi/pipeline.rs:let skew = self.options.drift_micros;'
  # The DST fixture's virtual witness source, built only under the `dst` feature.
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

exit $failed
