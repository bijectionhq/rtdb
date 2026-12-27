//! Where the successor of a declared loss starts, seen from the lost database.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `own` says whether the history is that of the lost database, and is `None` for an empty history.
pub open spec fn of_lost(own: Option<bool>) -> bool { own != Some(false) }

pub open spec fn kept(own: bool, position: u64) -> u64 {
    if own { position } else { 0 }
}
}

/// The last position of the lost log that the successor keeps. The history of another database is all before the first one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kept(own, position)))]
pub(crate) fn kept_position(own: bool, position: u64) -> u64 {
    if own { position } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == of_lost(own)))]
pub(crate) fn is_of_lost(own: Option<bool>) -> bool {
    match own {
        Some(same) => same,
        None => true,
    }
}

/// A successor starts on an older database only where no root of the lost one survives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (rooted ==> own_history)))]
pub(crate) fn may_start(own_history: bool, rooted: bool) -> bool {
    own_history || !rooted
}
