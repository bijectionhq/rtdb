//! Pure join-state, spill-threshold, probe-dispatch, kept-rows and residual-pass
//! decision steps for `batch_join`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RESIDUAL_PAIRS_PER_PASS: usize = 65_536;

/// A batch or offset table owns its header even when its descriptor array is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> count * width + 256 <= usize::MAX,
    out matches Some(bytes) ==> bytes == count * width + 256,
))]
pub(crate) fn descriptor_bytes(count: usize, width: usize) -> Option<usize> {
    match count.checked_mul(width) {
        Some(payload) => payload.checked_add(256),
        None => None,
    }
}

/// Only outputs left after delivery need queue space. Overflow requests the largest reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> remaining == 0,
    out matches Some(bytes) ==> bytes == (if remaining * width + 256 <= usize::MAX {
        remaining * width + 256
    } else { usize::MAX as int }),
))]
pub(crate) fn pending_bytes(remaining: usize, width: usize) -> Option<usize> {
    if remaining == 0 { return None; }
    match descriptor_bytes(remaining, width) {
        Some(bytes) => Some(bytes),
        None => Some(usize::MAX),
    }
}

/// Failed rows store a dense mask of computed columns only.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (width <= position && position < columns
        && row * (columns - width) + (columns - width) <= mask@.len()
        && mask@[row * (columns - width) + (position - width)]),
))]
#[allow(clippy::indexing_slicing, reason = "The key is within a complete mask row.")]
pub(crate) fn failed_key(mask: &[bool], width: usize, columns: usize, row: usize, position: usize) -> bool {
    if position < width || position >= columns { return false; }
    let stride = columns - width;
    #[cfg(verus_keep_ghost)]
    proof! { vstd::slice::axiom_spec_len(mask); }
    let start = match row.checked_mul(stride) {
        Some(start) => start,
        None => return false,
    };
    if start > mask.len() || stride > mask.len() - start { return false; }
    mask[start + (position - width)]
}

/// A failed key projection is retried individually only for a row-local error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (can_fail && row_error),
))]
// lean-link: join_failures = RTDB.Query.Failures.retryKeyRows
pub(crate) fn retry_key_rows(can_fail: bool, row_error: bool) -> bool {
    can_fail && row_error
}

/// Pure candidate-source dispatch mode for `probe_membership`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ProbeMode {
    AntiHashBuckets,
    BuildOrder,
    HashBuckets,
}

/// Pure state transition for `KeptRows::keep`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum KeptRowsStep {
    /// Start the contiguous span at `row..row + 1`.
    InitSpan,
    /// Extend the contiguous span by one adjacent row.
    ExtendSpan,
    /// Spill the existing span into `picks` and then push `row`.
    SpillSpanThenPush,
    /// Append `row` directly into `picks`.
    PushPick,
}

/// Whether a probe row can appear in the answer even when the build side has no rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (is_anti || preserves_probe),
))]
// lean-link: join_failures = RTDB.Query.Failures.readsProbeAlone
pub(crate) fn reads_probe_alone(is_anti: bool, preserves_probe: bool) -> bool {
    is_anti || preserves_probe
}

/// Whether accumulated build rows exceed the in-memory threshold and must spill to disk.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    threshold < 0 ==> out == true,
    threshold >= 0 ==> (out <==> (rows as int > threshold as int)),
))]
pub(crate) fn build_exceeds_spill_threshold(rows: usize, threshold: i64) -> bool {
    if threshold < 0 {
        true
    } else {
        let cap: u64 = threshold as u64;
        (rows as u64) > cap
    }
}

/// Whether an error opening or reading the probe side can be suppressed because build is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (build_rows == 0 && !reads_probe_alone),
))]
// lean-link: join_failures = RTDB.Query.Failures.ignoresProbeError
pub(crate) fn probe_error_ignored_on_empty_build(
    build_rows: usize,
    reads_probe_alone: bool,
) -> bool {
    build_rows == 0 && !reads_probe_alone
}

/// Whether a join can build a single-key flat hash index instead of the general hash index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (build_key_count == 1 && probe_key_count == 1 && theta_empty && !has_residual),
))]
pub(crate) fn can_use_flat_index(
    build_key_count: usize,
    probe_key_count: usize,
    theta_empty: bool,
    has_residual: bool,
) -> bool {
    build_key_count == 1 && probe_key_count == 1 && theta_empty && !has_residual
}

/// Whether an anti join can probe direct scalar hash buckets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (is_anti && !build_keys_empty && theta_empty && !has_residual && keys_in_bounds),
))]
pub(crate) fn direct_anti_equality_ok(
    is_anti: bool,
    build_keys_empty: bool,
    theta_empty: bool,
    has_residual: bool,
    keys_in_bounds: bool,
) -> bool {
    is_anti && !build_keys_empty && theta_empty && !has_residual && keys_in_bounds
}

/// Whether `hash_probe` should pre-hash typed probe keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!is_anti && probe_len > 0 && !probe_keys_empty),
))]
pub(crate) fn can_hash_probe(
    is_anti: bool,
    probe_len: usize,
    probe_keys_empty: bool,
) -> bool {
    !is_anti && probe_len > 0 && !probe_keys_empty
}

/// Whether an inner join with residual can use the columnar Arrow residual kernel.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (has_residual && !is_volatile && (both_native || all_date_free)),
))]
pub(crate) fn can_use_arrow_residual(
    has_residual: bool,
    is_volatile: bool,
    both_native: bool,
    all_date_free: bool,
) -> bool {
    has_residual && !is_volatile && (both_native || all_date_free)
}

/// A residual evaluator consumes exactly one comparison after the projected keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (comparisons == keys + 1),
))]
// lean-link: join_failures = RTDB.Query.Failures.singleResidual
fn single_residual(comparisons: usize, keys: usize) -> bool {
    keys < comparisons && comparisons - keys == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> comparisons@.len() == keys + 1,
    out matches Some(test) ==> keys < comparisons@.len() && *test == comparisons@[keys as int],
))]
#[allow(clippy::indexing_slicing, reason = "The key prefix leaves exactly one comparison.")]
pub(crate) fn residual_expression<T>(comparisons: &[T], keys: usize) -> Option<&T> {
    if single_residual(comparisons.len(), keys) { Some(&comparisons[keys]) } else { None }
}

/// The indexed ranges must come from the build and the lookup point from the probe.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (period < sides@.len() && point < sides@.len()
        && sides@[period as int].0 && !sides@[point as int].0),
    out matches Some((ranges, ticks)) ==> (
        period < sides@.len() && point < sides@.len()
        && sides@[period as int] == (true, ranges) && sides@[point as int] == (false, ticks)
    ),
))]
#[allow(clippy::indexing_slicing, reason = "Both residual positions are checked before lookup.")]
pub(crate) fn period_columns(sides: &[(bool, usize)], period: usize, point: usize) -> Option<(usize, usize)> {
    if period >= sides.len() || point >= sides.len() { return None; }
    match (sides[period], sides[point]) {
        ((true, ranges), (false, ticks)) => Some((ranges, ticks)),
        _ => None,
    }
}

/// A residual column, its row and its date interpretation all belong to the same input.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (if on_build { position < build.0@.len() } else { position < probe.0@.len() }),
    out matches Some((column, row, dates)) ==> (if on_build {
        position < build.0@.len() && *column == build.0@[position as int] && row == build.1 && dates == build.2
    } else {
        position < probe.0@.len() && *column == probe.0@[position as int] && row == probe.1 && dates == probe.2
    }),
))]
#[allow(clippy::indexing_slicing, reason = "The position is checked against the selected side.")]
pub(crate) fn residual_cell<'a, T>(
    on_build: bool, position: usize, build: (&'a [T], usize, bool), probe: (&'a [T], usize, bool),
) -> Option<(&'a T, usize, bool)> {
    let (columns, row, dates) = if on_build { build } else { probe };
    if position >= columns.len() { return None; }
    Some((&columns[position], row, dates))
}

/// Whether a left join without hash keys can use the dedicated `PeriodProbe` fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (is_left && build_keys_empty && probe_len > 1),
))]
pub(crate) fn can_use_period_probe(
    is_left: bool,
    build_keys_empty: bool,
    probe_len: usize,
) -> bool {
    is_left && build_keys_empty && probe_len > 1
}

/// Whether `probe_residual_columns` should flush the current batch of candidate pairs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (candidate_count >= limit || (probe_len > 0 && row < probe_len && row + 1 == probe_len)),
))]
pub(crate) fn residual_pass_ready(
    candidate_count: usize,
    limit: usize,
    row: usize,
    probe_len: usize,
) -> bool {
    candidate_count >= limit || (probe_len > 0 && row < probe_len && row + 1 == probe_len)
}

/// Selects the candidate-iteration mode for semi/anti membership probing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (is_anti && anti_compatible) ==> out is AntiHashBuckets,
    (is_anti && !anti_compatible) ==> out is BuildOrder,
    !is_anti ==> out is HashBuckets,
))]
pub(crate) fn probe_membership_mode(is_anti: bool, anti_compatible: bool) -> ProbeMode {
    if is_anti {
        if anti_compatible {
            ProbeMode::AntiHashBuckets
        } else {
            ProbeMode::BuildOrder
        }
    } else {
        ProbeMode::HashBuckets
    }
}

/// Decides the state transition when recording one kept probe row in `KeptRows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (span_start >= span_end) ==> out is InitSpan,
    (span_start < span_end && picks_empty && row == span_end) ==> out is ExtendSpan,
    (span_start < span_end && picks_empty && row != span_end) ==> out is SpillSpanThenPush,
    (span_start < span_end && !picks_empty) ==> out is PushPick,
))]
pub(crate) fn kept_rows_step(
    span_start: usize,
    span_end: usize,
    picks_empty: bool,
    row: usize,
) -> KeptRowsStep {
    if span_start >= span_end {
        KeptRowsStep::InitSpan
    } else if picks_empty {
        if row == span_end {
            KeptRowsStep::ExtendSpan
        } else {
            KeptRowsStep::SpillSpanThenPush
        }
    } else {
        KeptRowsStep::PushPick
    }
}

/// Whether `KeptRows` kept every row of `probe` and emits all of its columns unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (span_start < span_end && span_start == 0 && span_end == probe_len && width == probe_cols),
))]
pub(crate) fn kept_rows_is_whole(
    span_start: usize,
    span_end: usize,
    probe_len: usize,
    width: usize,
    probe_cols: usize,
) -> bool {
    span_start < span_end && span_start == 0 && span_end == probe_len && width == probe_cols
}

/// Overflow- and `i32::MAX`-checked row accumulator for spilled probe partitions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> (total as int == acc as int + batch_len as int && total <= i32::MAX as usize),
    out is None <==> (acc as int + batch_len as int > i32::MAX as int),
))]
pub(crate) fn disk_join_rows_fit_i32(acc: usize, batch_len: usize) -> Option<usize> {
    let limit = i32::MAX as usize;
    if acc > limit || batch_len > limit - acc {
        None
    } else {
        Some(acc + batch_len)
    }
}

/// Whether `Spec::build` needs to retain the residual condition beside failed keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((left_can_fail || right_can_fail) && comparisons_len > key_count),
))]
// lean-link: join_failures = RTDB.Query.Failures.needResidual
pub(crate) fn need_beside_keys_residual(
    left_can_fail: bool,
    right_can_fail: bool,
    comparisons_len: usize,
    key_count: usize,
) -> bool {
    (left_can_fail || right_can_fail) && comparisons_len > key_count
}

/// Returns the output column side order `[1, 0]` when swapped or `[0, 1]` otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    swapped ==> out == [1usize, 0usize],
    !swapped ==> out == [0usize, 1usize],
))]
pub(crate) fn gather_side_order(swapped: bool) -> [usize; 2] {
    if swapped { [1, 0] } else { [0, 1] }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod failure_tests {
    use super::*;

    #[test]
    fn descriptor_overflow_refuses_tables_and_saturates_pending_outputs() {
        assert_eq!(descriptor_bytes(0, usize::MAX), Some(256));
        assert_eq!(pending_bytes(0, usize::MAX), None);
        assert_eq!(pending_bytes(3, 10), Some(286));
        assert_eq!(descriptor_bytes(1, usize::MAX - 256), Some(usize::MAX));
        for (count, width) in [(1, usize::MAX - 255), (2, usize::MAX / 2 + 1)] {
            assert_eq!(descriptor_bytes(count, width), None);
            assert_eq!(pending_bytes(count, width), Some(usize::MAX));
        }
    }

    #[test]
    fn exactly_one_comparison_must_follow_the_keys() {
        let comparisons = [11, 12, 13];
        assert_eq!(residual_expression(&comparisons, 2), Some(&13));
        for keys in [0, 1, 3, 4, usize::MAX] {
            assert_eq!(residual_expression(&comparisons, keys), None);
        }
        assert_eq!(residual_expression(&comparisons[..1], 0), Some(&11));
    }

    #[test]
    fn period_lookup_translates_only_build_ranges_and_probe_points() {
        let sides = [(false, 7), (true, 4), (true, 1)];
        assert_eq!(period_columns(&sides, 1, 0), Some((4, 7)));
        for (period, point) in [(0, 1), (1, 2), (0, 0), (3, 0), (1, usize::MAX)] {
            assert_eq!(period_columns(&sides, period, point), None);
        }
    }

    #[test]
    fn residuals_read_the_selected_sides_column_row_and_date_policy() {
        let build = (&[11, 12][..], 5, true);
        let probe = (&[21][..], 3, false);
        assert_eq!(residual_cell(true, 1, build, probe), Some((&12, 5, true)));
        assert_eq!(residual_cell(false, 0, build, probe), Some((&21, 3, false)));
        assert_eq!(residual_cell(false, 1, build, probe), None);
        assert_eq!(residual_cell(true, 2, build, probe), None);
    }

    #[test]
    fn a_retried_key_keeps_the_residual_on_either_side() {
        for (left, right) in [(true, false), (false, true), (true, true)] {
            assert!(need_beside_keys_residual(left, right, 3, 2));
            assert!(!need_beside_keys_residual(left, right, 2, 2));
        }
        assert!(!need_beside_keys_residual(false, false, 3, 2));
    }

    #[test]
    fn a_probe_error_matters_to_an_anti_or_preserved_row_even_without_a_build() {
        for (anti, kept) in [(false, false), (true, false), (false, true), (true, true)] {
            let alone = reads_probe_alone(anti, kept);
            assert_eq!(probe_error_ignored_on_empty_build(0, alone), !anti && !kept);
            assert!(!probe_error_ignored_on_empty_build(1, alone));
        }
    }

    #[test]
    fn original_columns_and_partial_rows_never_alias_failed_keys() {
        let mask = [true, false, false, true, true];
        assert!(!failed_key(&mask, 3, 5, 0, 2));
        assert!(failed_key(&mask, 3, 5, 0, 3));
        assert!(!failed_key(&mask, 3, 5, 0, 4));
        assert!(!failed_key(&mask, 3, 5, 1, 3));
        assert!(failed_key(&mask, 3, 5, 1, 4));
        assert!(!failed_key(&mask, 3, 5, 1, 5));
        assert!(!failed_key(&mask, 3, 5, 2, 3));
        assert!(!failed_key(&mask, 3, 5, usize::MAX, 3));
        assert!(!failed_key(&mask, 3, 3, 0, 3));
        assert!(retry_key_rows(true, true));
        assert!(!retry_key_rows(false, true));
        assert!(!retry_key_rows(true, false));
    }
}
