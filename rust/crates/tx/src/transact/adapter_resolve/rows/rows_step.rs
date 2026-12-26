//! Row history selection, index coordinates and staged prefix reuse.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn addressable(place_len: usize, id_len: usize) -> bool {
    place_len <= u16::MAX && id_len > 0
}

pub(crate) open spec fn committed(position: u64, head: u64) -> bool {
    0 < position <= head
}

} // verus!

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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (addressable(place_len, id_len)),
))]
pub(crate) fn row_address_valid(place_len: usize, id_len: usize) -> bool {
    place_len <= u16::MAX as usize && id_len != 0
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
