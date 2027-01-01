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
