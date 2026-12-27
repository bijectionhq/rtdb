//! When the root behind a cut counts as read back, and which checkpoints that covers.
//!
//! `verification/verus/w39_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What reading the root of a cut showed.
pub(super) enum ReadBack {
    Missing,
    /// An object is there, and it is another root or stands at another cut.
    Other,
    Proven,
}

/// `found` says that an object is there, and `same` that it is the root of the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Missing <==> !found,
    out is Proven <==> found && same,
))]
pub(super) fn judged(found: bool, same: bool) -> ReadBack {
    if !found {
        ReadBack::Missing
    } else if same {
        ReadBack::Proven
    } else {
        ReadBack::Other
    }
}

/// Whether a proof covers a checkpoint: it is of the same database and at the same cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_log && same_cut))]
pub(super) fn covers(same_log: bool, same_cut: bool) -> bool {
    same_log && same_cut
}

/// The checkpoint where it may be handed on, and nothing otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    may ==> out == Some(checkpoint),
    !may ==> out is None,
))]
pub(super) fn handed_on<C>(may: bool, checkpoint: C) -> Option<C> {
    if may { Some(checkpoint) } else { None }
}
