//! What a turn on a database does about the writer that this node holds, and what a wake leaves on record.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a wake notes about the opens of its database.
pub(super) enum Note {
    /// A writer is here, which ends a series of refusals.
    Opened,
    Refused,
    /// The request goes elsewhere, which opens nothing and refuses nothing.
    Nothing,
}

/// Whether a wake drops a writer that storage withdrew. Only one of `ordinary` demand that no handoff began keeps it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> ordinary && !handed))]
pub(super) fn drops_withdrawn(ordinary: bool, handed: bool) -> bool {
    !ordinary || handed
}

/// Whether the parked head that a refresh was asked for still stands. `parked_at` is the version of a head that is parked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> parked_at == Some(expected)))]
pub(super) fn is_parked_at(parked_at: Option<u64>, expected: u64) -> bool {
    match parked_at {
        Some(at) => at == expected,
        None => false,
    }
}

/// Whether the seat that a callback names is still held. `same` says so of the seat that is held, if any.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(true)))]
pub(super) fn still_holds(same: Option<bool>) -> bool {
    match same { Some(same) => same, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refused <==> refused,
    out is Opened <==> !refused && writing,
))]
pub(super) fn note_of(refused: bool, writing: bool) -> Note {
    if refused {
        Note::Refused
    } else if writing {
        Note::Opened
    } else {
        Note::Nothing
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match located {
        Some((version, parked)) => out == if parked { Some(version) } else { None },
        None => out is None,
    },
))]
pub(super) fn refresh_target(located: Option<(u64, bool)>) -> Option<u64> {
    match located {
        Some((version, true)) => Some(version),
        Some((_, false)) | None => None,
    }
}
