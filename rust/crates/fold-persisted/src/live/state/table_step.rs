//! Pure verified state-decision and memory-bound steps for `live/state/table.rs`.
//!
//! Covers binary-key eligibility/sorting/byte-accounting, row bounds and located-row
//! byte bounds, erasure-mask carry/horizon predicates, system-time monotonicity,
//! block-page schema/source selection, copy error fallback, and chunk/operation
//! relayout admission gates.
//!
//! `verification/verus/w9_ffcb_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a table maintains an in-memory binary-key directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_typed || is_receipts),
))]
pub fn binary_keys_eligible(is_typed: bool, is_receipts: bool) -> bool {
    is_typed || is_receipts
}

/// Whether newly gathered binary keys should be bulk-sorted before inserting into an empty map.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (entries_empty && pending_len > 1usize),
))]
pub fn binary_keys_should_sort(entries_empty: bool, pending_len: usize) -> bool {
    entries_empty && pending_len > 1
}

/// How two entries of the binary-key directory compare. The IID only orders entries with the same key bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    key != Ordering::Equal ==> out == key,
    key == Ordering::Equal ==> out == iid,
))]
pub(super) fn entry_order(key: Ordering, iid: Ordering) -> Ordering {
    match key {
        Ordering::Equal => iid,
        Ordering::Less | Ordering::Greater => key,
    }
}

/// Saturating accumulation of reserved bytes for one newly inserted binary key (`key_len + 128`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (acc as int + key_len as int + 128 <= usize::MAX as int)
            ==> out as int == acc as int + key_len as int + 128,
        (acc as int + key_len as int + 128 > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn binary_key_bytes_step(acc: usize, key_len: usize) -> usize {
    let entry = if key_len <= usize::MAX - 128 {
        key_len + 128
    } else {
        usize::MAX
    };
    if entry <= usize::MAX - acc {
        acc + entry
    } else {
        usize::MAX
    }
}

/// Whether a live table row index lies strictly below the retained row count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row < row_count),
))]
pub fn row_in_table_bounds(row: u32, row_count: u32) -> bool {
    row < row_count
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum IidLookup<L, M> {
    Absent,
    Prepaid(L, M),
    Shared(L),
}

/// A prepaid lookup loads the whole leaf directly.
/// A shared lookup locates only the requested IID on a cache miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Absent <==> leaf is None,
    out is Prepaid <==> (leaf is Some && prepaid is Some),
    out matches IidLookup::Prepaid(found, budget) ==> leaf == Some(found) && prepaid == Some(budget),
    out matches IidLookup::Shared(found) ==> leaf == Some(found) && prepaid is None,
))]
pub(super) fn iid_lookup_step<L, M>(leaf: Option<L>, prepaid: Option<M>) -> IidLookup<L, M> {
    match (leaf, prepaid) {
        (None, _) => IidLookup::Absent,
        (Some(found), Some(budget)) => IidLookup::Prepaid(found, budget),
        (Some(found), None) => IidLookup::Shared(found),
    }
}

/// The first partition counts earlier IIDs, the second counts equal ones in the suffix.
/// A leaf with no matching rows still gives the insertion point.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    counts is None ==> out == Some((0usize, 0usize)),
    out matches Some((lo, hi)) ==> lo <= hi && (lo < hi ==> counts is Some && hi <= (counts->0).0),
    counts matches Some((total, first, equal)) ==> {
        &&& (out is Some <==> first + equal <= total)
        &&& (out matches Some((lo, hi)) ==> lo == first && hi == first + equal)
    },
))]
pub(super) fn iid_span_step(counts: Option<(usize, usize, usize)>) -> Option<(usize, usize)> {
    let Some((total, first, equal)) = counts else { return Some((0, 0)) };
    if first > total || equal > total - first { return None; }
    Some((first, first + equal))
}

/// Use the newer table's time even if it regresses, so the subsequent ordering check can refuse it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    newer matches Some(time) ==> out == time,
    newer is None && older is Some ==> Some(out) == older,
    newer is None && older is None ==> out == minimum,
))]
pub(super) fn merge_time_step<T>(older: Option<T>, newer: Option<T>, minimum: T) -> T {
    match (older, newer) {
        (_, Some(time)) => time,
        (Some(previous), None) => previous,
        (None, None) => minimum,
    }
}

/// Byte reservation for `count` located rows of size `entry_bytes` plus 256 bytes overhead.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == count as int * entry_bytes as int + 256,
        out is None ==> count as int * entry_bytes as int + 256 > usize::MAX as int,
))]
pub fn located_row_bytes_total(count: usize, entry_bytes: usize) -> Option<usize> {
    let body = match count.checked_mul(entry_bytes) {
        Some(v) => v,
        None => return None,
    };
    body.checked_add(256)
}

/// Only a non-receipt put can retain its key under a keyed rewrite.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!keyed || receipts || !put),
))]
pub(super) fn probe_erased_key(keyed: bool, receipts: bool, put: bool) -> bool {
    keyed && !receipts && put
}

/// Whether a row being checked for erasure masking still carries payload or delete evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!deletes || has_admission || has_units),
))]
pub fn mask_carries_payload(deletes: bool, has_admission: bool, has_units: bool) -> bool {
    !deletes || has_admission || has_units
}

/// Whether a masked event's final operation clears any carried retry horizon.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_delete || is_erase),
))]
pub fn mask_clears_retry_horizon(is_delete: bool, is_erase: bool) -> bool {
    is_delete || is_erase
}

/// Whether `next` system time does not regress behind `prev`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        prev matches Some(p) ==> (out <==> next >= p),
        prev is None ==> out,
))]
pub fn system_time_nondecreasing(prev: Option<i64>, next: i64) -> bool {
    match prev {
        Some(previous) => next >= previous,
        None => true,
    }
}

/// Whether an append range added at least one new row (`end > first`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (end > first),
))]
pub fn append_has_new_rows(first: u32, end: u32) -> bool {
    end > first
}

/// Whether a live table's block pages keep the `_recency` column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!relation_empty && all_have_recency),
))]
pub fn block_pages_use_recency(relation_empty: bool, all_have_recency: bool) -> bool {
    !relation_empty && all_have_recency
}

/// Whether block-page schema assembly must append origins, positions, or evidence fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (include_origins || include_positions || !evidence_empty),
))]
pub fn block_pages_needs_extra_fields(
    include_origins: bool,
    include_positions: bool,
    evidence_empty: bool,
) -> bool {
    include_origins || include_positions || !evidence_empty
}

/// Whether block-page copying can interleave directly from existing funded source batches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!recency && all_schema_match),
))]
pub fn block_pages_reuse_sources(recency: bool, all_schema_match: bool) -> bool {
    !recency && all_schema_match
}

/// Error handling disposition when fast-path block-page copying fails.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyFallback {
    ExhaustedFallback,
    PropagateError,
}

/// Falls back to event-ref copying only on memory exhaustion; other errors propagate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ExhaustedFallback <==> memory_exhausted,
        out is PropagateError <==> !memory_exhausted,
))]
pub fn copy_error_fallback(memory_exhausted: bool) -> CopyFallback {
    if memory_exhausted {
        CopyFallback::ExhaustedFallback
    } else {
        CopyFallback::PropagateError
    }
}

/// Per-field alignment disposition during `BlockPages::align_chunk`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlignFieldAction {
    ReuseColumn,
    AlignOp,
    SynthesizeNull,
    Unsupported,
}

/// Selects how a source batch column maps onto the captured target schema field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ReuseColumn <==> (found && same_field && !is_op),
        out is AlignOp <==> (found && is_op),
        out is SynthesizeNull <==> (!found && is_optional_evidence),
        out is Unsupported <==> ((found && !same_field && !is_op) || (!found && !is_optional_evidence)),
))]
pub fn align_field_action(
    found: bool,
    same_field: bool,
    is_op: bool,
    is_optional_evidence: bool,
) -> AlignFieldAction {
    if found {
        if is_op {
            AlignFieldAction::AlignOp
        } else if same_field {
            AlignFieldAction::ReuseColumn
        } else {
            AlignFieldAction::Unsupported
        }
    } else if is_optional_evidence {
        AlignFieldAction::SynthesizeNull
    } else {
        AlignFieldAction::Unsupported
    }
}

/// Whether aligning a `put` union leg must abort and fall back to event-ref copying.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((remap && !source_eq_target) || target_has_run_end || source_nulls != 0usize || any_uncopyable),
))]
pub fn put_leg_copy_blocked(
    remap: bool,
    source_eq_target: bool,
    target_has_run_end: bool,
    source_nulls: usize,
    any_uncopyable: bool,
) -> bool {
    (remap && !source_eq_target) || target_has_run_end || source_nulls != 0 || any_uncopyable
}

/// How many of the `total` remaining IIDs one leaf answers: the first, and the `following` ones under its path.
/// A leaf at the root has no path to match and answers them all.
/// A nonempty request always advances, and never past its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= total,
    total > 0 ==> out > 0,
    following is None ==> out == total,
    following matches Some(matched) ==> out as int == if matched < total { matched as int + 1 } else { total as int },
))]
pub(super) fn leaf_group_len(total: usize, following: Option<usize>) -> usize {
    match following {
        Some(matched) if matched < total => matched + 1,
        Some(_) | None => total,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum GroupRead<M, R, I> {
    Prepaid(M),
    Cached(R),
    Single(I),
    Sparse,
    Whole,
}

/// A prepaid read never takes shared rows.
/// On a cache miss, a single IID or a sparse read set can probe only the requested rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Prepaid <==> prepaid is Some,
    out is Cached <==> (prepaid is None && cached is Some),
    out is Single <==> (prepaid is None && cached is None && count == 1),
    out is Sparse <==> (prepaid is None && cached is None && count != 1 && sparse),
    out is Whole <==> (prepaid is None && cached is None && count != 1 && !sparse),
    out matches GroupRead::Prepaid(memory) ==> prepaid == Some(memory),
    out matches GroupRead::Cached(rows) ==> cached == Some(rows),
    out matches GroupRead::Single(iid) ==> iid == first,
))]
pub(super) fn group_read_step<M, R, I>(prepaid: Option<M>, cached: Option<R>, count: usize, first: I, sparse: bool) -> GroupRead<M, R, I> {
    match (prepaid, cached) {
        (Some(memory), _) => GroupRead::Prepaid(memory),
        (None, Some(rows)) => GroupRead::Cached(rows),
        (None, None) if count == 1 => GroupRead::Single(first),
        (None, None) if sparse => GroupRead::Sparse,
        (None, None) => GroupRead::Whole,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum FilterAction { Share, Rebuild, Drop }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Share <==> !omitted,
        out is Rebuild <==> omitted && retained > 0,
        out is Drop <==> omitted && retained == 0,
))]
pub(super) fn filter_action(omitted: bool, retained: usize) -> FilterAction {
    if !omitted { FilterAction::Share }
    else if retained == 0 { FilterAction::Drop }
    else { FilterAction::Rebuild }
}

/// Running extrema retain the first row at each system time.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) struct PutSpan {
    pub oldest: (usize, i64),
    pub newest: (usize, i64),
    pub through: u64,
    pub iid_count: usize,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.oldest == (0usize, time), out.newest == (0usize, time),
    out.through == 0, out.iid_count == 1,
))]
pub(super) fn initial_put_span(time: i64) -> PutSpan {
    PutSpan { oldest: (0, time), newest: (0, time), through: 0, iid_count: 1 }
}

/// The first row compares against itself and cannot introduce a duplicate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (put && order != Ordering::Less),
    out matches Some(next) ==> {
        &&& next.oldest == (if row.1 < span.oldest.1 { row } else { span.oldest })
        &&& next.newest == (if row.1 > span.newest.1 { row } else { span.newest })
        &&& next.through == (if position > span.through { position } else { span.through })
        &&& next.iid_count as int == if order == Ordering::Greater && span.iid_count < usize::MAX {
            span.iid_count as int + 1
        } else { span.iid_count as int }
    },
))]
pub(super) fn extend_put_span(
    span: PutSpan, row: (usize, i64), position: u64, put: bool, order: Ordering,
) -> Option<PutSpan> {
    if !put { return None; }
    let iid_count = match order {
        Ordering::Less => return None,
        Ordering::Equal => span.iid_count,
        Ordering::Greater => span.iid_count.saturating_add(1),
    };
    Some(PutSpan {
        oldest: if row.1 < span.oldest.1 { row } else { span.oldest },
        newest: if row.1 > span.newest.1 { row } else { span.newest },
        through: if position > span.through { position } else { span.through },
        iid_count,
    })
}
