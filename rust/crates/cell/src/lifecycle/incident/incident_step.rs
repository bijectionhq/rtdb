//! What a head and an incident must show before the head is taken to leave the dispute out.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What a record says of an optional seal: `None` where it states one that does not decode.
pub open spec fn read_back<T>(stated: bool, read: Option<T>) -> Option<Option<T>> {
    if !stated { Some(None) } else if read is Some { Some(read) } else { None }
}

}

/// Whether a parked checkpoint is of the disputed segment and ends exactly at the cut of its head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_segment && same_database && through == cut && same_chain,
))]
pub(super) fn parks_segment(same_segment: bool, same_database: bool, through: u64, cut: u64, same_chain: bool) -> bool {
    same_segment && same_database && through == cut && same_chain
}

/// Tells a held seal that the record does not state from one that it states and that does not decode.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == read_back(stated, read)))]
pub(super) fn recorded<T>(stated: bool, read: Option<T>) -> Option<Option<T>> {
    if !stated {
        Some(None)
    } else if read.is_some() {
        Some(read)
    } else {
        None
    }
}

/// A head with no certified end proves nothing, and nothing proven quarantines.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> excluded == Some(true)))]
pub(super) fn proves(excluded: Option<bool>) -> bool {
    match excluded {
        Some(excluded) => excluded,
        None => false,
    }
}
