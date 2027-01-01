//! Row addressing, retained charges and binary-offset bounds for projections.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn in_bounds(row: usize, len: usize) -> bool { row < len }

pub open spec fn overhead(total: usize, buffers: usize) -> int {
    if total > buffers { total - buffers } else { 0 }
}

pub open spec fn bounded(len: usize, limit: usize) -> usize {
    if len < limit { len } else { limit }
}
}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the current leg.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is None) == (forall|k: int| 0 <= k < legs@.len() ==> (#[trigger] legs@[k]).0 != leg),
        out matches Some(source) ==> exists|k: int| 0 <= k < legs@.len()
            && (#[trigger] legs@[k]) == (leg, source)
            && forall|p: int| 0 <= p < k ==> (#[trigger] legs@[p]).0 != leg,
))]
pub(crate) fn cached_leg(legs: &[(i8, usize)], leg: i8) -> Option<usize> {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= legs@.len(),
            forall|p: int| 0 <= p < i ==> (#[trigger] legs@[p]).0 != leg,
        decreases legs@.len() - i,
    ))]
    while i < legs.len() {
        let (known, source) = legs[i];
        if known == leg {
            #[cfg(verus_keep_ghost)]
            proof! { assert(legs@[i as int] == (leg, source)); }
            return Some(source);
        }
        i += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == in_bounds(position, rows),
))]
pub(crate) fn within_batch(position: usize, rows: usize) -> bool {
    position < rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match rows { Some(n) => in_bounds(offset, n), None => false },
))]
pub(crate) fn within_put(offset: usize, rows: Option<usize>) -> bool {
    match rows { Some(n) => within_batch(offset, n), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (source == 0 && end <= rows),
))]
pub(crate) fn can_slice(source: usize, end: usize, rows: usize) -> bool {
    source == 0 && end <= rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == overhead(total, buffers),
))]
pub(crate) fn header_bytes(total: usize, buffers: usize) -> usize {
    if buffers < total { total - buffers } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (array + field + logical <= usize::MAX),
        out matches Some(bytes) ==> bytes == array + field + logical,
))]
pub(crate) fn retained(array: usize, field: usize, logical: usize) -> Option<usize> {
    match array.checked_add(field) {
        Some(bytes) => bytes.checked_add(logical),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (count * width + base <= usize::MAX),
        out matches Some(bytes) ==> bytes == count * width + base,
))]
pub(crate) fn reserve_bytes(count: usize, width: usize, base: usize) -> Option<usize> {
    match count.checked_mul(width) {
        Some(bytes) => bytes.checked_add(base),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires position <= columns,
    ensures out + position == columns,
))]
pub(crate) fn trailing(columns: usize, position: usize) -> usize {
    columns - position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width > 0,
    ensures out == (i32::MAX as int) / (width as int),
))]
pub(crate) fn position_limit(width: usize) -> usize {
    i32::MAX as usize / width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(len, limit),
))]
pub(crate) fn position_capacity(len: usize, limit: usize) -> usize {
    if len <= limit { len } else { limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (present < limit),
        out matches Some(next) ==> next == present + 1,
))]
pub(crate) fn append_position(present: usize, limit: usize) -> Option<usize> {
    if present < limit { Some(present + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> owners@.len() == 1,
        out matches Some(owner) ==> *owner == owners@[0],
))]
#[allow(clippy::indexing_slicing, reason = "The length check guarantees a single owner.")]
pub(super) fn sole_owner<T>(owners: &[T]) -> Option<&T> {
    if owners.len() == 1 { Some(&owners[0]) } else { None }
}

pub(super) enum Placement { Span(usize, usize), Spill, Append }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        picks > 0 ==> out == Some(Placement::Append),
        picks == 0 && (source != 0 || (start < end && offset != end))
            ==> out == Some(Placement::Spill),
        picks == 0 && source == 0 && (start >= end || offset == end) ==> (
            (out is Some) == (offset < usize::MAX)
            && (out matches Some(step) ==> step == Placement::Span(
                if start < end { start } else { offset }, (offset + 1) as usize))),
))]
pub(super) fn place_cell(picks: usize, start: usize, end: usize, source: usize, offset: usize) -> Option<Placement> {
    if picks != 0 { return Some(Placement::Append); }
    if source != 0 || (start < end && end != offset) { return Some(Placement::Spill); }
    let first = if start >= end { offset } else { start };
    Some(Placement::Span(first, offset.checked_add(1)?))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (if picks == 0 { span } else { picks }) == expected,
        out matches Some(lend) ==> (lend <==> picks == 0 && expected > 0),
))]
pub(super) fn lend_span(span: usize, picks: usize, expected: usize) -> Option<bool> {
    let resolved = if picks == 0 { span } else { picks };
    if resolved != expected { return None; }
    Some(picks == 0 && span > 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0 && first + count <= rows && consecutive),
))]
pub(super) fn file_projection(first: usize, count: usize, rows: usize, consecutive: bool) -> bool {
    consecutive && count != 0 && file_put_end(first, count, rows).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (start + winners <= puts),
        out matches Some(end) ==> end == start + winners,
))]
pub(super) fn file_put_end(start: usize, winners: usize, puts: usize) -> Option<usize> {
    let end = start.checked_add(winners)?;
    if end <= puts { Some(end) } else { None }
}

#[cfg(test)]
#[test]
fn file_projection_requires_an_in_bounds_nonempty_contiguous_range() {
    assert!(file_projection(0, 2, 2, true));
    assert!(file_projection(1, 2, 4, true));
    assert!(file_projection(1, 3, 4, true));
    assert!(!file_projection(1, 0, 2, true));
    assert!(!file_projection(1, 2, 2, true));
    assert!(!file_projection(usize::MAX, 1, usize::MAX, true));
    assert!(!file_projection(0, 2, 2, false));
    assert_eq!(file_put_end(3, 2, 5), Some(5));
    assert_eq!(file_put_end(3, 2, 4), None);
    assert_eq!(file_put_end(usize::MAX, 1, usize::MAX), None);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (batches <= winners && stored_only),
))]
pub(super) fn live_projection(batches: usize, winners: usize, stored_only: bool) -> bool {
    batches <= winners && stored_only
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (winners == headers || !repeated),
))]
pub(super) fn keep_location(winners: usize, headers: usize, repeated: bool) -> bool {
    winners == headers || !repeated
}

pub(super) enum Funding<T> { Attach(T), Begin(T), Extend, Reserve }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        charge matches Some(held) ==> out == if separate {
            Funding::<T>::Attach(held)
        } else { Funding::<T>::Begin(held) },
        charge is None ==> out == if separate { Funding::<T>::Reserve } else { Funding::<T>::Extend },
))]
pub(super) fn funding<T>(charge: Option<T>, separate: bool) -> Funding<T> {
    match charge {
        Some(held) => if separate { Funding::Attach(held) } else { Funding::Begin(held) },
        None => if separate { Funding::Reserve } else { Funding::Extend },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> requested && evidence,
))]
pub(super) fn show_positions(requested: bool, evidence: bool) -> bool {
    requested && evidence
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (!compact && start + count <= len),
        out matches Some(end) ==> end == start + count,
))]
pub(crate) fn iid_end(compact: bool, start: usize, count: usize, len: usize) -> Option<usize> {
    if compact { return None; }
    let end = start.checked_add(count)?;
    if end <= len { Some(end) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (source.0 == handle && source.1 as int == position),
))]
pub(crate) fn iid_at(source: (u32, u32), handle: u32, position: usize) -> bool {
    source.0 == handle && source.1 as usize == position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fixed_16 && nulls == 0),
))]
pub(crate) fn reuse_iids(fixed_16: bool, nulls: usize) -> bool {
    fixed_16 && nulls == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is None) <==> end > len,
        out matches Some(whole) ==> (whole <==> start == 0 && end == len),
))]
pub(crate) fn whole_iids(start: usize, end: usize, len: usize) -> Option<bool> {
    if !can_slice(0, end, len) { return None; }
    Some(start == 0 && end == len)
}

#[cfg(test)]
#[test]
fn span_spills_once_and_only_complete_nonempty_spans_are_lent() {
    use Placement::*;
    assert!(matches!(place_cell(0, 0, 0, 0, 4), Some(Span(4, 5))));
    assert!(matches!(place_cell(0, 4, 5, 0, 5), Some(Span(4, 6))));
    assert!(matches!(place_cell(0, 4, 5, 0, 4), Some(Spill)));
    assert!(matches!(place_cell(0, 4, 5, 1, 5), Some(Spill)));
    assert!(matches!(place_cell(2, 4, 5, 0, 5), Some(Append)));
    assert!(place_cell(0, 0, 0, 0, usize::MAX).is_none());
    assert_eq!(lend_span(0, 0, 0), Some(false));
    assert_eq!(lend_span(2, 0, 2), Some(true));
    assert_eq!(lend_span(2, 3, 2), None);
    assert_eq!(lend_span(2, 3, 3), Some(false));
}

#[cfg(test)]
#[test]
fn live_projection_admits_stored_fields_and_skips_consecutive_losers() {
    assert!(live_projection(2, 2, true));
    assert!(!live_projection(3, 2, true));
    assert!(!live_projection(1, 2, false));
    assert!(keep_location(2, 2, true));
    assert!(keep_location(2, 3, false));
    assert!(!keep_location(2, 3, true));
}

#[cfg(test)]
#[test]
fn first_backing_changes_funding_for_subsequent_columns() {
    assert!(matches!(funding(None::<u8>, false), Funding::Extend));
    assert!(matches!(funding(Some(1), false), Funding::Begin(1)));
    assert!(matches!(funding(Some(2), true), Funding::Attach(2)));
    assert!(matches!(funding(None::<u8>, true), Funding::Reserve));
    assert!(!show_positions(true, false));
    assert!(show_positions(true, true));
}

#[cfg(test)]
#[test]
fn iid_reuse_requires_contiguous_event_positions_in_one_batch() {
    assert_eq!(iid_end(false, 2, 3, 5), Some(5));
    assert_eq!(iid_end(true, 2, 3, 5), None);
    assert_eq!(iid_end(false, usize::MAX, 1, usize::MAX), None);
    assert!(iid_at((1, 2), 1, 2));
    assert!(!iid_at((0, 2), 1, 2));
    assert!(!iid_at((1, 3), 1, 2));
    assert!(!reuse_iids(true, 1));
    assert!(!reuse_iids(false, 0));
    assert_eq!(whole_iids(0, 5, 5), Some(true));
    assert_eq!(whole_iids(2, 5, 5), Some(false));
    assert_eq!(whole_iids(0, 5, 4), None);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (logical && field && array),
))]
pub(crate) fn same_layout(logical: bool, field: bool, array: bool) -> bool {
    logical && field && array
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_name && same_type),
))]
pub(crate) fn aligned_field(same_name: bool, same_type: bool) -> bool {
    same_name && same_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (view == events),
))]
pub(crate) fn same_row_count(view: usize, events: usize) -> bool {
    view == events
}

#[cfg(test)]
#[test]
fn compact_views_require_event_and_schema_alignment() {
    assert!(!same_row_count(2, 3));
    assert!(same_row_count(3, 3));
    assert!(!aligned_field(false, true));
    assert!(!aligned_field(true, false));
    assert!(aligned_field(true, true));
    assert!(!same_layout(true, true, false));
    assert!(!same_layout(false, true, true));
    assert!(!same_layout(true, false, true));
    assert!(same_layout(true, true, true));
}
