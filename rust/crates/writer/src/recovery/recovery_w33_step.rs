//! What a refused read says of a segment that a recovery asks the keepers for.
//!
//! `verification/verus/w33_c05_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unheld {
    /// The keepers know nothing of the segment.
    Forgotten,
    /// They know that it ended, and no longer hold what it was.
    Lapsed,
    /// The read failed, which says nothing of the segment.
    Failed,
}

/// What a refusal says: `absent` that the segment is unknown, `punctured` and `lapsed` that it ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Forgotten <==> absent,
        out is Lapsed <==> !absent && (punctured || lapsed),
))]
pub(super) fn unheld(absent: bool, punctured: bool, lapsed: bool) -> Unheld {
    if absent {
        Unheld::Forgotten
    } else if punctured || lapsed {
        Unheld::Lapsed
    } else {
        Unheld::Failed
    }
}
