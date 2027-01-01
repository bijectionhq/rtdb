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
        out is Foreign <==> !family || (shared && !own_ring),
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

#[derive(Clone, Copy)]
pub(super) enum Ordinal {
    Owned(u16),
    Withdrawn(u16),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ordinal matches Ordinal::Owned(n) ==> out == Ok(n),
        ordinal matches Ordinal::Withdrawn(n) ==> out == Err(n),
))]
pub(super) fn publication(ordinal: Ordinal) -> Result<u16, u16> {
    match ordinal {
        Ordinal::Owned(n) => Ok(n),
        Ordinal::Withdrawn(n) => Err(n),
    }
}

pub(super) enum AllocationStep {
    Known(u16),
    New(u16, u32),
    Reserve,
}

/// A known ordinal is stable even when the private counter is exhausted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        known matches Some(n) ==> out == Some(AllocationStep::Known(n)),
        known is None && shared ==> out == Some(AllocationStep::Reserve),
        known is None && !shared ==> (out is Some <==> next <= u16::MAX),
        known is None && !shared && next <= u16::MAX ==>
            out == Some(AllocationStep::New(next as u16, (next + 1) as u32)),
))]
pub(super) fn allocate(known: Option<u16>, shared: bool, next: u32) -> Option<AllocationStep> {
    match known {
        Some(n) => Some(AllocationStep::Known(n)),
        None if shared => Some(AllocationStep::Reserve),
        None => match allot(next) {
            Some((n, after)) => Some(AllocationStep::New(n, after)),
            None => None,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> given == Some(Ordinal::Owned(original)),
))]
pub(super) fn owns(given: Option<Ordinal>, original: u16) -> bool {
    match given {
        Some(Ordinal::Owned(n)) => n == original,
        Some(Ordinal::Withdrawn(_)) | None => false,
    }
}

pub(super) enum AdoptionError { Foreign, Untagged, Conflict }

/// Foreign lineage takes precedence over a missing assignment, which precedes an ordinal conflict.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(AdoptionError::Foreign) <==> stored is Foreign,
        out == Err(AdoptionError::Untagged) <==> !(stored is Foreign) && given is None,
        out == Err(AdoptionError::Conflict) <==> stored is Conflict && given is Some,
        out is Ok <==> given is Some && (stored is Own || stored is Beaten),
        out matches Ok(slot) ==> given == Some(slot),
))]
pub(super) fn adoption<T>(stored: Stored, given: Option<T>) -> Result<T, AdoptionError> {
    match (stored, given) {
        (Stored::Foreign, _) => Err(AdoptionError::Foreign),
        (_, None) => Err(AdoptionError::Untagged),
        (Stored::Conflict, Some(_)) => Err(AdoptionError::Conflict),
        (_, Some(slot)) => Ok(slot),
    }
}
