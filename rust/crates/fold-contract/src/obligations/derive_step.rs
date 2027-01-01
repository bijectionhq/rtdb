//! Which duties a committed state owes, and the time of a duty that is owed twice.
//!
//! `verification/verus/w33_c04_steps` mounts this file and `rust/crates/fold-contract` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Terminal disposition for [`derive`](super::derive) (T11a).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndDisposition {
    /// Permanently dropped: yields only disposal.
    Dropped,
    /// Moved to another pool: yields the empty set in the pool left; destination derives all.
    Moved,
}

/// Database disposition input to pure [`derive`](super::derive) (T11a).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Serving,
    Parked,
    Ended(EndDisposition),
}

/// The groups of duties that a disposition leaves with the pool.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Owes {
    /// Erases, collection, pins and receipts of a database that lives.
    pub(super) upkeep: bool,
    /// The wake for an expiring row, which a serving database needs from nobody.
    pub(super) row_expiry: bool,
    pub(super) disposal: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Of two times of one duty, the one that fires first.
pub open spec fn first_of(held: Option<i64>, due: i64) -> i64 {
    match held { Some(at) => if at <= due { at } else { due }, None => due }
}

}

/// Which duties a disposition leaves with the pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.upkeep <==> (disposition is Serving || disposition is Parked),
    out.row_expiry <==> disposition is Parked,
    out.disposal <==> disposition == Disposition::Ended(EndDisposition::Dropped),
))]
pub(super) fn owes(disposition: Disposition) -> Owes {
    match disposition {
        Disposition::Serving => Owes { upkeep: true, row_expiry: false, disposal: false },
        Disposition::Parked => Owes { upkeep: true, row_expiry: true, disposal: false },
        Disposition::Ended(EndDisposition::Dropped) => Owes { upkeep: false, row_expiry: false, disposal: true },
        Disposition::Ended(EndDisposition::Moved) => Owes { upkeep: false, row_expiry: false, disposal: false },
    }
}

/// The recorded duty, where the disposition leaves its group with the pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    owes ==> out == due,
    !owes ==> out is None,
))]
pub(super) fn kept<T>(owes: bool, due: Option<T>) -> Option<T> {
    if owes { due } else { None }
}

/// The duty, where the state owes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    open ==> out == Some(due),
    !open ==> out is None,
))]
pub(super) fn owed<T>(open: bool, due: T) -> Option<T> {
    if open { Some(due) } else { None }
}

/// The time of a duty that was found again at `due`. It is never put off.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_of(held, due)))]
pub(super) fn sooner(held: Option<i64>, due: i64) -> i64 {
    match held {
        Some(at) => if at <= due { at } else { due },
        None => due,
    }
}
