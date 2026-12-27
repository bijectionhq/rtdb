//! What the writes and the disclosures of a recorded decision show by themselves.
//!
//! `verification/verus/w32_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whose page a record is.
pub(super) enum Page {
    /// It is no page, but the operations of a submission.
    None,
    Sweep,
    Reclaim,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A table of the system names its own changes, and any other one those that an operation asks for.
pub(super) open spec fn delete_ground(system: bool, attachment: bool, asked: bool) -> bool {
    if system { attachment } else { asked }
}

}

/// Which page a record holds. `sweeps` and `reclaims` tell what it names, and a sweep comes first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Sweep <==> sweeps,
        out is Reclaim <==> !sweeps && reclaims,
))]
pub(super) fn page_of(sweeps: bool, reclaims: bool) -> Page {
    if sweeps {
        Page::Sweep
    } else if reclaims {
        Page::Reclaim
    } else {
        Page::None
    }
}

/// Whether an expiry fold has its ground: it counts some event, and the frame explains `all` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (events > 0 && all)))]
pub(super) fn fold_explained(events: usize, all: bool) -> bool {
    events != 0 && all
}

/// Whether a delete over all time is named. `asked`: an operation asks for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == delete_ground(system, attachment, asked)))]
pub(super) fn names_delete(system: bool, attachment: bool, asked: bool) -> bool {
    if system { attachment } else { asked }
}

/// Whether a disclosure says of a full bound only what its submission can show: its room, and operations and adds that exist.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!room || !mutations || !adds)))]
pub(super) fn discloses(room: bool, mutations: bool, adds: bool) -> bool {
    room && mutations && adds
}
