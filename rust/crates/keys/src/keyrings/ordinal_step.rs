//! Which ordinal a publication seals an object under, and whose keyring it names for one that another upload stored first.
//!
//! The page keys of an object come from its ordinal, so no ordinal of a keyring goes to two objects. A stored object keeps
//! the seal of the upload that stored it: the publication names that keyring, and gives up the ordinal of its own upload.
//! `verification/verus/ordinal_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The next ordinal of a keyring that only this publication fills, and what comes after it. `None` past the last ordinal of
/// a unit seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> next <= u16::MAX,
        out matches Some((ordinal, after)) ==> ordinal == next && after == next + 1,
))]
pub(super) fn allot(next: u32) -> Option<(u16, u32)> {
    if next > u16::MAX as u32 { None } else { Some((next as u16, next + 1)) }
}

/// What a publication does with a stored object that it uploaded too.
#[derive(Clone, Copy)]
pub(super) enum Stored {
    /// It is this publication's own upload.
    Own,
    /// Another upload stored it first. The ordinal of this one is given up.
    Beaten,
    /// Its keyring is none that this publication may name.
    Foreign,
    /// It has this publication's keyring and not the ordinal that the object was given.
    Conflict,
}

/// `family` says that the stored seal is of the publication's fork family, `shared` that several publications fill the
/// publication's keyring, `own_ring` that the stored seal names that keyring, and `own_ordinal` that it has the ordinal
/// that this publication gave the object and did not give up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Own <==> family && own_ring && own_ordinal,
        out is Conflict <==> family && own_ring && !own_ordinal,
        out is Beaten <==> family && !own_ring && !shared,
))]
pub(super) fn stored(family: bool, shared: bool, own_ring: bool, own_ordinal: bool) -> Stored {
    if !family || (shared && !own_ring) {
        Stored::Foreign
    } else if !own_ring {
        Stored::Beaten
    } else if own_ordinal {
        Stored::Own
    } else {
        Stored::Conflict
    }
}
