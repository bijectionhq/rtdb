//! What becomes of the maintenance that a due asks for: whether a pass begins, and what its end means for the due.
//!
//! One pass of a kind runs for a database at a time, and a due goes only on a whole pass that left nothing. The Verus area
//! `asked_pass` proves these steps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the node remembers of the last pass of one kind for a database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Last {
    Running,
    /// It failed, and nobody was told. `same` says that it did the work that is asked for now.
    Failed { same: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Begins {
    Pass,
    /// The one that runs goes on, and no second one begins.
    Waits,
    /// The asker hears the failure instead.
    Tells,
}

/// What a pass leaves for its due.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Left {
    Nothing,
    More,
    /// Nothing before this time.
    Until(i64),
    /// The pass goes on, and nothing is known of its end.
    GoesOn,
}

/// What the keepers' time says of the next receipt that ends.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum NextEnd {
    /// No receipt ends.
    Never,
    /// It ends then, and the keepers are not there yet.
    Ahead(i64),
    /// It has ended, or the keepers are too close to it to say.
    Reached,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fires {
    Done,
    NotYet,
    Later(i64),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn least(a: int, b: int) -> int { if a < b { a } else { b } }

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Waits <==> last == Some(Last::Running),
        out is Tells <==> last == Some(Last::Failed { same: true }),
))]
pub(super) fn begins(last: Option<Last>) -> Begins {
    match last {
        Some(Last::Running) => Begins::Waits,
        Some(Last::Failed { same: true }) => Begins::Tells,
        Some(Last::Failed { same: false }) | None => Begins::Pass,
    }
}

/// What a pass left over the receipts. `more` says that a job is still owed or a file still waits to be rewritten.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> !more && next is Never,
        out matches Left::Until(at) ==> !more && next == NextEnd::Ahead(at),
        !more && next is Ahead ==> out is Until,
        !(out is GoesOn),
))]
pub(super) fn left_after(more: bool, next: NextEnd) -> Left {
    match (more, next) {
        (true, _) | (false, NextEnd::Reached) => Left::More,
        (false, NextEnd::Ahead(at)) => Left::Until(at),
        (false, NextEnd::Never) => Left::Nothing,
    }
}

/// What a pass left that its limits may have stopped: then nothing that it says of the rest counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stopped ==> out is More || out is GoesOn,
        !stopped || left is GoesOn ==> out == left,
        stopped && !(left is GoesOn) ==> out is More,
))]
pub(super) fn left_when(left: Left, stopped: bool) -> Left {
    match (left, stopped) {
        (Left::Nothing | Left::Until(_), true) => Left::More,
        (left, _) => left,
    }
}

/// What the due does. `once` says that it stands for one act at one time, so a try before that time is no progress. The
/// others come back after `pause` at the earliest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Done <==> left is Nothing,
        left is GoesOn ==> out is NotYet,
        left is More ==> (out is NotYet <==> once),
        left is Until ==> out is Later,
        out matches Fires::Later(at) ==> at >= least(now + pause, i64::MAX as int),
        out matches Fires::Later(at) ==> (left matches Left::Until(ends) ==> at >= ends
            && (at == ends || at == least(now + pause, i64::MAX as int))),
))]
pub(super) fn fires(left: Left, once: bool, now: i64, pause: u32) -> Fires {
    let soonest = if now > i64::MAX - pause as i64 { i64::MAX } else { now + pause as i64 };
    match left {
        Left::Nothing => Fires::Done,
        Left::GoesOn => Fires::NotYet,
        Left::More => if once { Fires::NotYet } else { Fires::Later(soonest) },
        Left::Until(at) => Fires::Later(if at > soonest { at } else { soonest }),
    }
}

/// A turn retained elsewhere leaves the due running. Other failures reach the asker.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        kept ==> out == Ok::<Left, E>(Left::GoesOn),
        !kept ==> out == Err::<Left, E>(error),
))]
pub(super) fn failed_pass<E>(error: E, kept: bool) -> Result<Left, E> {
    if kept { Ok(Left::GoesOn) } else { Err(error) }
}
