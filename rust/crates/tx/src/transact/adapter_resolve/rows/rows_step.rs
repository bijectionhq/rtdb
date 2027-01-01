//! Row history selection, index coordinates and staged prefix reuse.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn addressable(place_len: usize, id_len: usize) -> bool {
    place_len > 0 && id_len > 0
}

pub(crate) open spec fn committed(position: u64, head: u64) -> bool {
    0 < position <= head
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.prefixSpan
pub closed spec fn prefix_span_spec(since: u64, through: u64, head: u64, eligible: bool) -> Option<(u64, u64)> {
    if eligible && since <= through && through <= head { Some((since, through)) } else { None }
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.absencePrefix
pub closed spec fn absence_prefix_spec(through: u64, head: u64, eligible: bool, defined: bool, restored: bool) -> bool {
    through <= head && eligible && defined && !restored
}

} // verus!

/// Only the candidate-key scan can begin later than the guard's actual basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == prefix_span_spec(since, through, head, eligible),
))]
pub(crate) fn prefix_span(since: u64, through: u64, head: u64, eligible: bool) -> Option<(u64, u64)> {
    if since > through || through > head || !eligible { None } else { Some((since, through)) }
}

/// An absence has no lower bound, but its definition must already stand and no restore may intervene.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == absence_prefix_spec(through, head, eligible, defined, restored),
))]
pub(crate) fn absence_prefix(through: u64, head: u64, eligible: bool, defined: bool, restored: bool) -> bool {
    defined && !restored && prefix_span(0, through, head, eligible).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        generation matches Some(n) ==> out == n,
        generation is None ==> out == 0,
))]
pub(crate) fn table_generation(generation: Option<u64>) -> u64 {
    match generation {
        Some(n) => n,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        split is None ==> out is None,
        split matches Some(pair) ==> out == if pair.1 == 0 { Some(pair.0) } else { None },
))]
pub(crate) fn family_member<T>(split: Option<(T, usize)>) -> Option<T> {
    match split {
        Some((place, 0)) => Some(place),
        _ => None,
    }
}

/// Whether a predicate names one place and no family of places, so that one range of the change index covers it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (places == 1 && families == 0),
))]
pub(crate) fn names_one_place(places: usize, families: usize) -> bool {
    places == 1 && families == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (addressable(place_len, id_len)),
))]
pub(crate) fn row_address_valid(place_len: usize, id_len: usize) -> bool {
    place_len != 0 && id_len != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (committed(position, head)),
))]
pub(crate) fn change_committed(position: u64, head: u64) -> bool {
    position != 0 && position <= head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (committed(position, head) && addressable(place_len, id_len)),
))]
pub(crate) fn change_valid(position: u64, head: u64, place_len: usize, id_len: usize) -> bool {
    change_committed(position, head) && row_address_valid(place_len, id_len)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (position > since),
))]
pub(crate) fn in_suffix(position: u64, since: u64) -> bool {
    position > since
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (written == Some(position)),
))]
pub(crate) fn written_here(written: Option<u64>, position: u64) -> bool {
    matches!(written, Some(at) if at == position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (match address { Some(bytes) => bytes@ == row@, None => false }),
))]
pub(crate) fn index_witness(address: Option<&[u8]>, row: &[u8]) -> bool {
    let matched = match address {
        Some(bytes) => bytes == row,
        None => false,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(bytes) = address {
            if matched { assert(bytes@ =~= row@); }
        }
    }
    matched
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!bound && !series && !expires && !restricted),
))]
pub(crate) fn prefix_safe(bound: bool, series: bool, expires: bool, restricted: bool) -> bool {
    !bound && !series && !expires && !restricted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_database && defined <= through),
))]
pub(crate) fn definition_visible(same_database: bool, defined: u64, through: u64) -> bool {
    same_database && defined <= through
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_prefix_narrows_only_the_scan_and_a_restore_cancels_the_absence() {
    assert_eq!(prefix_span(4, 9, 9, true), Some((4, 9)));
    assert_eq!(prefix_span(4, 4, 9, true), Some((4, 4)));
    assert_eq!(prefix_span(4, 3, 9, true), None);
    assert_eq!(prefix_span(4, 10, 9, true), None);
    assert_eq!(prefix_span(4, 5, 9, false), None);
    assert!(absence_prefix(0, 0, true, true, false));
    assert!(!absence_prefix(4, 9, true, true, true));
    assert!(!absence_prefix(4, 9, true, false, false));
    assert!(!absence_prefix(10, 9, true, true, false));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (eligible && same_mask),
))]
pub(crate) fn prefix_matches(eligible: bool, same_mask: bool) -> bool {
    eligible && same_mask
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_mask { Some(span) } else { None },
))]
pub(crate) fn validated_span(span: (u64, u64), same_mask: bool) -> Option<(u64, u64)> {
    if same_mask { Some(span) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match header { Some(at) => Some(at), None => written },
))]
pub(crate) fn source_position(header: Option<u64>, written: Option<u64>) -> Option<u64> {
    match header { Some(at) => Some(at), None => written }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures known ==> out == Ok(()), !known ==> out == Err(untold),
))]
pub(crate) fn image_result<E>(known: bool, untold: E) -> Result<(), E> {
    if known { Ok(()) } else { Err(untold) }
}

#[cfg(test)]
#[test]
fn prefix_reuse_and_image_evidence_are_bound_to_the_read() {
    assert!(!prefix_matches(true, false));
    assert!(!prefix_matches(false, true));
    assert_eq!(validated_span((3, 5), false), None);
    assert_eq!(validated_span((3, 5), true), Some((3, 5)));
    assert_eq!(source_position(Some(7), Some(4)), Some(7));
    assert_eq!(source_position(None, Some(4)), Some(4));
    assert_eq!(image_result(false, 9), Err(9));
}
