//! Whether a page of a feed or an archive may be read under the named hold that the reader asked for.
//!
//! History below the start of a hold and below the retained floor can be gone, so a page there would miss events without
//! saying so. An enrollment under the same name that is not the one the reader began with can have let history go in between.
//!
//! `verification/verus/feed_hold` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A hold that ends at `expires` still stands for a judge that takes it to be `seen`.
pub open spec fn stands(expires: int, seen: int) -> bool { seen < expires }

/// The true time lies in the interval that the witness gives.
pub open spec fn within(now: int, earliest: i64, latest: i64) -> bool { earliest <= now <= latest }

}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Held {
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
pub fn held(after: u64, floor: u64, from: Option<u64>, same: bool) -> Held {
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

/// The time at which a hold is judged, out of the interval that a keeper witness gives for now.
///
/// The earlier end is the safe one for the reader: its history stays until the expiry has truly passed. The other side pays
/// for that. An erase that waits for the hold can wait longer than the expiry by the width of the interval, never more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires earliest <= latest,
    ensures
        forall|now: int, expires: int| #[trigger] within(now, earliest, latest) && now < expires ==> #[trigger] stands(expires, out as int),
        forall|now: int, expires: int| #[trigger] within(now, earliest, latest) && expires + (latest - earliest) <= now ==> !#[trigger] stands(expires, out as int),
))]
pub fn hold_judged_at(earliest: i64, latest: i64) -> i64 {
    let _ = latest;
    earliest
}
