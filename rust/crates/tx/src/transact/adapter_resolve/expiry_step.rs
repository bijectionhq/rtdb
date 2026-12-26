//! Expiry seek bounds and row address validation after temporal and place selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: predecessor_step
pub(crate) enum Entry {
    Skip,
    Malformed,
    Keep,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: predecessor_step = RTDB.Transaction.Predecessor.expirySelected
pub open spec fn selected(place_in_window: Option<bool>) -> bool {
    place_in_window == Some(true)
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.expiryAddress
pub open spec fn addressable(place: usize, id: usize) -> bool {
    place <= u16::MAX && id > 0
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.expiryEntry
pub(crate) open spec fn decision(place_in_window: Option<bool>, place: usize, id: usize) -> Entry {
    if !selected(place_in_window) { Entry::Skip }
    else if addressable(place, id) { Entry::Keep }
    else { Entry::Malformed }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (ends is None ==> out is None),
        (ends matches Some((from, to)) ==> out == Some((Some(from), to))),
))]
pub(crate) fn scan_bounds(ends: Option<(i64, Option<i64>)>) -> Option<(Option<i64>, Option<i64>)> {
    match ends {
        Some((from, to)) => Some((Some(from), to)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (value matches Some(v) ==> out == Ok(v)),
        (value is None ==> out is Err),
))]
pub(crate) fn decoded<T>(value: Option<T>) -> Result<T, ()> {
    match value { Some(v) => Ok(v), None => Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(place_in_window),
))]
pub(crate) fn selected_place(place_in_window: Option<bool>) -> bool {
    match place_in_window { Some(admits) => admits, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes <= u16::MAX,
))]
pub(crate) fn place_fits(bytes: usize) -> bool {
    bytes <= u16::MAX as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > 0,
))]
pub(crate) fn has_id(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == addressable(place, id),
))]
pub(crate) fn valid_address(place: usize, id: usize) -> bool {
    place_fits(place) && has_id(id)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decision(place_in_window, place, id),
))]
pub(crate) fn entry_plan(place_in_window: Option<bool>, place: usize, id: usize) -> Entry {
    if !selected_place(place_in_window) { return Entry::Skip; }
    if valid_address(place, id) { Entry::Keep } else { Entry::Malformed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (plan is Skip ==> out == Ok(None)),
        (plan is Malformed ==> out is Err),
        (plan is Keep ==> out == Ok(Some((place, id)))),
))]
pub(crate) fn take_address<P, I>(plan: Entry, place: P, id: I) -> Result<Option<(P, I)>, ()> {
    match plan {
        Entry::Skip => Ok(None),
        Entry::Malformed => Err(()),
        Entry::Keep => Ok(Some((place, id))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_selected_well_formed_expiry_yields_an_address() {
        let longest = usize::from(u16::MAX);
        for admitted in [None, Some(false)] {
            assert_eq!(take_address(entry_plan(admitted, longest + 1, 0), 7, 9), Ok(None));
        }
        assert_eq!(take_address(entry_plan(Some(true), longest + 1, 1), 7, 9), Err(()));
        assert_eq!(take_address(entry_plan(Some(true), longest, 0), 7, 9), Err(()));
        assert_eq!(take_address(entry_plan(Some(true), longest, 1), 7, 9), Ok(Some((7, 9))));
        assert_eq!(decoded::<u8>(None), Err(()));
    }
}
