//! How a slot of the in-memory key service stands, and why a generation without a live key opens nothing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a generation stands in the memory of its service.
#[derive(Clone, Copy)]
pub(super) enum Standing {
    Absent,
    Live,
    Destroyed,
}

/// Why a generation opens nothing.
#[derive(Clone, Copy)]
pub(super) enum Refusal {
    Unknown,
    Destroyed,
}

/// How a slot stands. `live` says whether the slot holds a key, and is `None` where there is no slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Absent <==> live is None,
        out is Live <==> live == Some(true),
        out is Destroyed <==> live == Some(false),
))]
pub(super) fn standing(live: Option<bool>) -> Standing {
    match live {
        None => Standing::Absent,
        Some(true) => Standing::Live,
        Some(false) => Standing::Destroyed,
    }
}

/// Why no key opens for a generation without a live one: `held` says whether it has a slot, which is then a tombstone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Destroyed <==> held,
))]
pub(super) fn refusal(held: bool) -> Refusal {
    if held { Refusal::Destroyed } else { Refusal::Unknown }
}
