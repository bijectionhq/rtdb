//! Whether a page of a feed or an archive may be read under the named hold that the reader asked for.
//!
//! History below the start of a hold and below the retained floor can be gone, so a page there would miss events without
//! saying so. An enrollment under the same name that is not the one the reader began with can have let history go in between.
//!
//! `verification/verus/feed_hold` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Held {
    Live,
    /// No hold of the name stands, or not the one that the reader began with.
    Lapsed,
    /// The cursor lies before `floor`.
    Before { floor: u64 },
}

/// `from` is the start of the hold that stands now, and `same` whether it is the one that the reader began with. A cursor below
/// the retained `floor` is told that floor first, because no new hold could reach it either.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Live == (floor <= after && same && (from matches Some(start) && start <= after)),
        out matches Held::Before { floor: told } ==> after < told && (told == floor || from == Some(told)),
        after < floor ==> out == (Held::Before { floor }),
        floor <= after && from is None ==> out is Lapsed,
))]
pub(crate) fn held(after: u64, floor: u64, from: Option<u64>, same: bool) -> Held {
    if after < floor {
        return Held::Before { floor };
    }
    match from {
        None => Held::Lapsed,
        Some(start) => {
            if after < start {
                Held::Before { floor: start }
            } else if same {
                Held::Live
            } else {
                Held::Lapsed
            }
        }
    }
}
