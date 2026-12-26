//! What the writer's desk does after a page of upkeep, and how long an offer, a delay and a seat stand.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What follows one page of upkeep.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Swept {
    /// The page appended, so a flush cut begins.
    Cut,
    Rest,
    /// The page failed, and is put off.
    Retry,
}

/// Which status a reader of a writer is told.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    /// The one that the actor published last.
    Published,
    /// That no writer holds the seat, after an end that was asked for.
    Vacated,
    /// The same, with a failure: a panic ended the actor.
    Failed,
}

/// The most batches that a writer has in flight at one time.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const DEEPEST: usize = 4;

#[cfg(verus_keep_ghost)]
verus! {

/// The batches in flight for a log that takes `asked` of them: one at least, and no more than the writer keeps.
pub(super) open spec fn depth(asked: int) -> int {
    if asked < 1 { 1 } else if asked > 4 { 4 } else { asked }
}

}

/// What follows a page. `appended` is its answer, or `None` where it failed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Cut <==> appended == Some(true),
    out is Retry <==> appended is None,
))]
pub(super) fn swept(appended: Option<bool>) -> Swept {
    match appended {
        Some(appended) => if appended { Swept::Cut } else { Swept::Rest },
        None => Swept::Retry,
    }
}

/// Whether a duty is due at once. One without a delay is not planned at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nanos == Some(0u128)))]
pub(super) fn is_due(nanos: Option<u128>) -> bool {
    match nanos {
        Some(nanos) => nanos == 0,
        None => false,
    }
}

/// What a reader is told. `gone` says that the actor is gone, and `ended` that it was asked to end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Published <==> !gone,
    out is Failed <==> gone && !ended,
))]
pub(super) fn told(gone: bool, ended: bool) -> Told {
    if !gone {
        Told::Published
    } else if ended {
        Told::Vacated
    } else {
        Told::Failed
    }
}

/// Whether a publication may be offered once more. After one whole lease its uploads can be gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> lease <= waited))]
pub(super) fn offers_again(waited: u128, lease: u128) -> bool {
    waited < lease
}

/// How many batches the writer has in flight, by what its log takes. Without a seated log it is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    1 <= out <= 4,
    asked matches Some(asked) ==> out == depth(asked as int),
    asked is None ==> out == 1,
))]
pub(super) fn batches_in_flight(asked: Option<usize>) -> usize {
    match asked {
        Some(asked) => if asked < 1 { 1 } else if asked > DEEPEST { DEEPEST } else { asked },
        None => 1,
    }
}
