//! Pure decision, validation and arithmetic steps for cut-pinned text statistics epochs,
//! owner partials, source histories and sample range trees.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure classification of how a queried term's document frequency is served across admitted partitions.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RareMode {
    Published,
    Exact,
    Except,
}

/// Pure decision for rewinding a place's epochs to a restore cap.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RestoreCapAction {
    BeforeSince,
    AlreadyWithinCap,
    Rewind,
}

/// Overlap between a sample radix-tree node's `[first, last]` span and a target inclusive range.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NodeOverlap {
    Disjoint,
    Covered,
    Partial,
}

/// Whether a signed text projection entry header matches the commit version and carries a valid single-row summary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (entry_at == expected_at && rows == 1 && length >= 0 && sums_empty),
))]
pub(crate) fn entry_header_valid(
    entry_at: u64,
    expected_at: u64,
    rows: i64,
    length: i64,
    sums_empty: bool,
) -> bool {
    entry_at == expected_at && rows == 1 && length >= 0 && sums_empty
}

/// Whether a decoded posting key has a non-empty term and no trailing bytes after the row id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!term_empty && tail_empty)))]
pub(crate) fn posting_key_valid(term_empty: bool, tail_empty: bool) -> bool {
    !term_empty && tail_empty
}

/// Whether a document expiry timestamp is finite (not the unbounded `i64::MAX` sentinel).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> expiry != i64::MAX))]
pub(crate) fn expiry_is_bounded(expiry: i64) -> bool {
    expiry != i64::MAX
}

/// Whether a place's netted partition delta retains at least one non-zero corpus counter or expiry entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (documents != 0 || length != 0 || !frequencies_empty || !expiries_empty),
))]
pub(crate) fn corpus_change_nonempty(
    documents: i128,
    length: i128,
    frequencies_empty: bool,
    expiries_empty: bool,
) -> bool {
    documents != 0 || length != 0 || !frequencies_empty || !expiries_empty
}

/// Classifies whether a queried term is served wholly from published axes, wholly from exact postings, or mixed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Published <==> frequent_count == partition_count,
    out is Exact <==> (frequent_count != partition_count && frequent_count == 0),
    out is Except <==> (frequent_count != partition_count && frequent_count != 0),
))]
pub(crate) fn rare_term_mode(frequent_count: usize, partition_count: usize) -> RareMode {
    if frequent_count == partition_count {
        RareMode::Published
    } else if frequent_count == 0 {
        RareMode::Exact
    } else {
        RareMode::Except
    }
}

/// Whether a rare-term classification still requires reading signed postings.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(mode is Published)))]
pub(crate) fn rare_term_needs_postings(mode: RareMode) -> bool {
    !matches!(mode, RareMode::Published)
}

/// Whether a posting under a given label contributes to a rare-term exact count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match mode {
        RareMode::Published => false,
        RareMode::Exact => true,
        RareMode::Except => !in_frequent,
    },
))]
pub(crate) fn rare_term_admits(mode: RareMode, in_frequent: bool) -> bool {
    match mode {
        RareMode::Published => false,
        RareMode::Exact => true,
        RareMode::Except => !in_frequent,
    }
}

/// Adds a signed delta to a counter, refusing both `i128` overflow and negative totals.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(sum) ==> (sum as int == count as int + delta as int && sum >= 0),
    out is None <==> ((count as int + delta as int) < 0
        || (count as int + delta as int) > (i128::MAX as int)
        || (count as int + delta as int) < (i128::MIN as int)),
))]
pub(crate) fn checked_nonneg_sum(count: i128, delta: i128) -> Option<i128> {
    if delta > 0 && count > i128::MAX - delta {
        return None;
    }
    if delta < 0 && count < i128::MIN - delta {
        return None;
    }
    let sum = count + delta;
    if sum < 0 {
        return None;
    }
    Some(sum)
}

/// Whether a non-source-backed erasure call is admitted (refused when source histories are present).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !has_sources))]
pub(crate) fn erasure_without_sources_allowed(has_sources: bool) -> bool {
    !has_sources
}

/// Whether a label partition may be dropped after an erase (only when no live documents or source versions remain).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!counts_positive && !holds_label)))]
pub(crate) fn should_drop_emptied_label(counts_positive: bool, holds_label: bool) -> bool {
    !counts_positive && !holds_label
}

/// Selects the restore-cap transition for a place whose history covers `[since, through]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is BeforeSince <==> cap < since,
    out is AlreadyWithinCap <==> (cap >= since && through <= cap),
    out is Rewind <==> (cap >= since && through > cap),
))]
pub(crate) fn restore_cap_action(since: u64, through: u64, cap: u64) -> RestoreCapAction {
    if cap < since {
        RestoreCapAction::BeforeSince
    } else if through <= cap {
        RestoreCapAction::AlreadyWithinCap
    } else {
        RestoreCapAction::Rewind
    }
}

/// Whether a sample clock stays monotonic relative to the previous sample and within the latest live clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((!has_previous || clock >= previous) && (!has_latest || clock <= latest)),
))]
pub(crate) fn epoch_clock_monotonic(
    has_previous: bool,
    previous: i64,
    clock: i64,
    has_latest: bool,
    latest: i64,
) -> bool {
    (!has_previous || clock >= previous) && (!has_latest || clock <= latest)
}

/// Whether a pruned term frequency axis has retired to a single `None` sample at or below the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (latest_is_none && same_endpoints && last_le_floor),
))]
pub(crate) fn axis_term_retired(
    latest_is_none: bool,
    same_endpoints: bool,
    last_le_floor: bool,
) -> bool {
    latest_is_none && same_endpoints && last_le_floor
}

/// Whether a live corpus's document and total length counters are non-negative and consistent at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (documents >= 0 && length >= 0 && (documents != 0 || length == 0)),
))]
pub(crate) fn live_corpus_consistent(documents: i128, length: i128) -> bool {
    documents >= 0 && length >= 0 && (documents != 0 || length == 0)
}

/// Whether a place's `[since, through]` window is ordered and does not exceed the head's cut, and unlabelled tables hold no labels.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (since <= through && through <= head_through && (has_visibility || !has_named_label)),
))]
pub(crate) fn place_bounds_valid(
    since: u64,
    through: u64,
    head_through: u64,
    has_visibility: bool,
    has_named_label: bool,
) -> bool {
    since <= through && through <= head_through && (has_visibility || !has_named_label)
}

/// Whether an owner's signed label partial holds zero across every counter and map.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (documents == 0 && length == 0 && terms_empty && expiries_empty),
))]
pub(crate) fn partial_is_zero(
    documents: i64,
    length: i64,
    terms_empty: bool,
    expiries_empty: bool,
) -> bool {
    documents == 0 && length == 0 && terms_empty && expiries_empty
}

/// Whether a new cut strictly advances past the current `through` version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at > through))]
pub(crate) fn cut_strictly_advances(at: u64, through: u64) -> bool {
    at > through
}

/// Whether an anchor publication over a summed partial is allowed at `cut_version`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (is_history && cut_version > through)))]
pub(crate) fn publish_sum_allowed(is_history: bool, cut_version: u64, through: u64) -> bool {
    is_history && cut_version > through
}

/// Whether a source-scope image admits a signed count (`Whole` requires strictly positive; `Owner` admits any non-zero).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> if is_whole { count > 0 } else { count != 0 },
))]
pub(crate) fn source_scope_admits_count(is_whole: bool, count: i128) -> bool {
    if is_whole { count > 0 } else { count != 0 }
}

/// Whether a sample subtraction range is non-empty and applies a non-zero correction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (start <= end && amount != 0)))]
pub(crate) fn sample_range_valid(start: u64, end: u64, amount: i128) -> bool {
    start <= end && amount != 0
}

/// Classifies the overlap of a radix-tree node `[node_first, node_last]` against `[range_start, range_end]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Disjoint <==> (node_last < range_start || node_first > range_end),
    out is Covered <==> (!(node_last < range_start || node_first > range_end)
        && range_start <= node_first && node_last <= range_end),
    out is Partial <==> (!(node_last < range_start || node_first > range_end)
        && !(range_start <= node_first && node_last <= range_end)),
))]
pub(crate) fn sample_node_overlap(
    node_first: u64,
    node_last: u64,
    range_start: u64,
    range_end: u64,
) -> NodeOverlap {
    if node_last < range_start || node_first > range_end {
        NodeOverlap::Disjoint
    } else if range_start <= node_first && node_last <= range_end {
        NodeOverlap::Covered
    } else {
        NodeOverlap::Partial
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (from <= time && time < to),
))]
pub(crate) fn slice_active(time: i64, from: i64, to: i64) -> bool {
    from <= time && time < to
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if 0 <= minimum - amount <= i128::MAX { Some((minimum - amount) as i128) } else { None }),
))]
pub(crate) fn sample_difference(minimum: i128, amount: i128) -> Option<i128> {
    if amount > minimum || (amount < 0 && minimum > i128::MAX + amount) {
        None
    } else {
        Some(minimum - amount)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if common < prefix { Some(at < first) } else { None }),
))]
pub(crate) fn outside_prefix(common: u32, prefix: u32, at: u64, first: u64) -> Option<bool> {
    if common < prefix { Some(at < first) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (document && length),
))]
pub(crate) fn source_header_valid(document: bool, length: bool) -> bool {
    document && length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (prune && zero),
))]
pub(crate) fn remove_counter(prune: bool, zero: bool) -> bool {
    prune && zero
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at < baseline),
))]
pub(crate) fn before_baseline(at: u64, baseline: u64) -> bool {
    at < baseline
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (live && documents_empty && expiry_empty),
))]
pub(crate) fn empty_place(live: bool, documents_empty: bool, expiry_empty: bool) -> bool {
    live && documents_empty && expiry_empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (decision > head && head >= through && !backwards && !changes),
))]
pub(crate) fn inherit_at(decision: u64, head: u64, through: u64, backwards: bool, changes: bool) -> bool {
    decision > head && head >= through && !backwards && !changes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match expiry { None => false, Some(at) => at <= now },
))]
pub(crate) fn expired_at(expiry: Option<i64>, now: i64) -> bool {
    match expiry { None => false, Some(at) => at <= now }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (all && !named),
))]
pub(crate) fn implicit_label(all: bool, named: bool) -> bool {
    all && !named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (from <= through && through < decision),
))]
pub(crate) fn correction_window(from: u64, through: u64, decision: u64) -> bool {
    from <= through && through < decision
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((give_back && count < 0) || (!give_back && count > 0)),
))]
pub(crate) fn in_correction_pass(count: i128, give_back: bool) -> bool {
    (give_back && count < 0) || (!give_back && count > 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bounds && sources && clocks),
))]
pub(crate) fn place_consistent(bounds: bool, sources: bool, clocks: bool) -> bool {
    bounds && sources && clocks
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (positive && same_minimum),
))]
pub(crate) fn timeline_consistent(positive: bool, same_minimum: bool) -> bool {
    positive && same_minimum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (documents && length && terms),
))]
pub(crate) fn histories_valid(documents: bool, length: bool, terms: bool) -> bool {
    documents && length && terms
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (documents && length && consistent),
))]
pub(crate) fn live_totals_valid(documents: bool, length: bool, consistent: bool) -> bool {
    documents && length && consistent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (documents == expected_documents && length == expected_length),
))]
pub(crate) fn selected_denominators(documents: u64, length: u64, expected_documents: u64, expected_length: u64) -> bool {
    documents == expected_documents && length == expected_length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if same { earliest } else { Some(stale) }),
))]
pub(crate) fn selection_change(same: bool, stale: u64, earliest: Option<u64>) -> Option<u64> {
    if same { earliest } else { Some(stale) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((match previous { Some(p) => p <= clock, None => true })
        && (match latest { Some(l) => clock <= l, None => true })),
))]
pub(crate) fn clock_in_order(previous: Option<i64>, clock: i64, latest: Option<i64>) -> bool {
    let (has_previous, lower) = match previous { Some(p) => (true, p), None => (false, 0) };
    let (has_latest, upper) = match latest { Some(l) => (true, l), None => (false, 0) };
    epoch_clock_monotonic(has_previous, lower, clock, has_latest, upper)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (absent && same && match last { Some(at) => at <= floor, None => false }),
))]
pub(crate) fn retire_axis(absent: bool, same: bool, last: Option<u64>, floor: u64) -> bool {
    let below = match last { Some(at) => at <= floor, None => false };
    axis_term_retired(absent, same, below)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 && !out.1,
))]
pub(crate) fn correction_order() -> (bool, bool) {
    (true, false)
}
