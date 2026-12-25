//! What one database's log and stored state still owe to the receipt of an erase.
//!
//! Several erase jobs can owe the same log. It is settled only once each of them is, so the facts of two jobs are joined to
//! what both of them show. A fact without a recorded time is owed.
//!
//! Verus area `member_log`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is proven of one member's log and stored state. No fact here is evidence for another.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Facts {
    /// Whether the log shows the punctures of the erase.
    pub(super) logged: bool,
    /// When the frames were proved destroyed, `None` while owed or where no time was recorded.
    pub(super) frames_destroyed: Option<i64>,
    /// When the images were proved retired, `None` while owed or where no time was recorded.
    pub(super) images_retired: Option<i64>,
}

/// Why a log holds the receipt open. `H` is what a review found in the way.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Open<H> {
    /// The frames are destroyed, and the log does not show the punctures yet.
    Unlogged,
    Found { since: i64, held: H },
    Unreviewed,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn paid(facts: Facts) -> bool {
    facts.logged && facts.frames_destroyed is Some && facts.images_retired is Some
}

/// Both happened, and the later one at `out`.
pub(crate) open spec fn both_by(left: Option<i64>, right: Option<i64>, out: Option<i64>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => out matches Some(at) && at >= left && at >= right && (at == left || at == right),
        _ => out is None,
    }
}

}

/// Whether the log and the stored state owe nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == paid(facts)))]
pub(super) fn settled(facts: Facts) -> bool {
    match (facts.frames_destroyed, facts.images_retired) {
        (Some(_), Some(_)) => facts.logged,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures both_by(left, right, out)))]
fn later(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(if left < right { right } else { left }),
        _ => None,
    }
}

/// What two jobs together show of the same log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        paid(out) == (paid(left) && paid(right)),
        out.logged == (left.logged && right.logged),
        both_by(left.frames_destroyed, right.frames_destroyed, out.frames_destroyed),
        both_by(left.images_retired, right.images_retired, out.images_retired),
))]
pub(super) fn joined(left: Facts, right: Facts) -> Facts {
    Facts {
        logged: left.logged && right.logged,
        frames_destroyed: later(left.frames_destroyed, right.frames_destroyed),
        images_retired: later(left.images_retired, right.images_retired),
    }
}

/// Why the log still holds the receipt's Log line, or `None` once it does not. `found` is what the last review found.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> facts.logged && facts.frames_destroyed is Some,
        out is Some && facts.frames_destroyed is Some ==> out == Some(Open::<H>::Unlogged),
        facts.frames_destroyed is None ==> out == Some(match found {
            Some((since, held)) => Open::Found { since, held },
            None => Open::Unreviewed,
        }),
))]
pub(super) fn holds<H>(facts: Facts, found: Option<(i64, H)>) -> Option<Open<H>> {
    match facts.frames_destroyed {
        Some(_) => if facts.logged { None } else { Some(Open::Unlogged) },
        None => match found {
            Some((since, held)) => Some(Open::Found { since, held }),
            None => Some(Open::Unreviewed),
        },
    }
}
