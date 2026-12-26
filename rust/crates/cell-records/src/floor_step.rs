//! Which evidence shows that a log without a restorable floor began empty.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the genesis of a log is read when neither its birth nor its kept frames show it.
pub(crate) enum FirstSegment {
    /// The head's checkpoint is of the first segment.
    Checkpoint,
    /// The segment that holds the first position is looked up.
    LookedUp,
    /// Nothing shows it.
    Unavailable,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn first(same_database: bool, base: u64) -> bool { same_database && base == 1 }

pub open spec fn empty_image(through: u64, empty_basis: bool) -> bool { through == 0 && empty_basis }
}

/// Whether a cold image is of a log that never held a record and inherited none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == empty_image(through, empty_basis)))]
pub(crate) fn is_empty_image(through: u64, empty_basis: bool) -> bool {
    through == 0 && empty_basis
}

/// Whether a segment is the first one of the database's own log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first(same_database, base)))]
pub(crate) fn is_first_segment(same_database: bool, base: u64) -> bool {
    same_database && base == 1
}

/// `checkpoint_first` is `None` for a head without a checkpoint. Only a cold head has its first segment looked up: a hot one
/// has already been followed to its start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Checkpoint <==> checkpoint_first == Some(true),
    out is LookedUp <==> (checkpoint_first != Some(true) && is_cold),
    out is Unavailable <==> (checkpoint_first != Some(true) && !is_cold),
))]
pub(crate) fn first_segment(checkpoint_first: Option<bool>, is_cold: bool) -> FirstSegment {
    match checkpoint_first {
        Some(true) => FirstSegment::Checkpoint,
        Some(false) | None => if is_cold { FirstSegment::LookedUp } else { FirstSegment::Unavailable },
    }
}
