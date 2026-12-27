//! What a replay does with the host bytes of an installed step, and when a writer has to be opened again.
//!
//! `verification/verus/w46_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a replay does with the host bytes of one installed step.
pub(super) enum Replayed {
    /// The projection takes them.
    Applied,
    /// There are none, and the projection stays as it is.
    Kept,
    /// The step carries no contribution and has bytes all the same.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn replay_of(contributes: bool, empty: bool) -> Replayed {
    if contributes { Replayed::Applied } else if empty { Replayed::Kept } else { Replayed::Refused }
}

pub(super) open spec fn has_to_reopen(uncertain: bool, stopped: bool) -> bool { uncertain || stopped }

}

/// A step that `contributes` is applied even where its bytes are empty. Clock and retention work has no bytes to apply.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == replay_of(contributes, empty)))]
pub(super) fn replayed(contributes: bool, empty: bool) -> Replayed {
    match (contributes, empty) {
        (true, _) => Replayed::Applied,
        (false, true) => Replayed::Kept,
        (false, false) => Replayed::Refused,
    }
}

/// Whether the writer is opened again before its next turn: for a publication that is `uncertain`, or because it stopped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> has_to_reopen(uncertain, stopped)))]
pub(super) fn reopens(uncertain: bool, stopped: bool) -> bool {
    uncertain || stopped
}
