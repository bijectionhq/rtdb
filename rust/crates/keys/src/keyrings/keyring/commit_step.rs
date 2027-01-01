//! What a keyring's compare-and-swap loop does next, and when it may answer that nothing was written.
//!
//! A send without an answer may stand at the primary. From then on the loop never answers that the change was refused: it
//! either finds the change written or answers that its fate is unknown (`base_step`). Only a read of the exact bytes settles
//! such a send, and a change that has no bytes of its own cannot be found by one (`unanswered`).
//!
//! `rtdb_blob::mutation::MutationSends` keeps the doubt. The Verus area `keyring_commit` checks the decisions against
//! the linked rules of `RTDB.Erase.PageSuccessors`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the loop does with the base that it just read.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: keyring_edit
pub(super) enum BaseStep {
    /// Apply the change to the base and send it.
    Send,
    /// Nothing was written, and the base closed the generation of this swap.
    Closed,
    /// Nothing was written in any of the attempts.
    Exhausted,
    /// An earlier send may stand.
    Unsettled,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: keyring_edit = RTDB.Erase.PageSuccessors.baseDecision
pub(super) open spec fn base_decision(closed: bool, spent: bool, in_doubt: bool) -> BaseStep {
    if !closed && !spent { BaseStep::Send }
    else if in_doubt { BaseStep::Unsettled }
    else if closed { BaseStep::Closed }
    else { BaseStep::Exhausted }
}

// lean-link: keyring_edit = RTDB.Erase.PageSuccessors.swapClosed
pub(super) open spec fn swap_closed_spec(generation: Option<u64>, floor: u64) -> bool {
    match generation { None => false, Some(value) => value <= floor }
}

// lean-link: keyring_edit = RTDB.Erase.PageSuccessors.mayReadBack
pub(super) open spec fn read_back_spec(writes: bool, swap: bool) -> bool {
    swap || writes
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == swap_closed_spec(generation, floor),
))]
pub(super) fn swap_closed(generation: Option<u64>, floor: u64) -> bool {
    match generation {
        Some(generation) => floor >= generation,
        None => false,
    }
}

/// The last lost comparison still supplies a base to inspect, but there is no further send to delay.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (attempt + 1 < limit)))]
// lean-link: keyring_edit = RTDB.Erase.PageSuccessors.waitBeforeRetry
pub(super) fn wait_before_retry(attempt: u32, limit: u32) -> bool {
    attempt < limit && attempt + 1 < limit
}

/// The step on a base. `closed` says that it closed the generation of this swap,
/// `spent` that no attempt is left, and `in_doubt` that an earlier send had no answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == base_decision(closed, spent, in_doubt),
        out is Send <==> !closed && !spent,
        out is Unsettled <==> in_doubt && (closed || spent),
        out is Closed <==> closed && !in_doubt,
        out is Exhausted ==> spent,
))]
pub(super) fn base_step(closed: bool, spent: bool, in_doubt: bool) -> BaseStep {
    if !closed && !spent {
        BaseStep::Send
    } else if in_doubt {
        BaseStep::Unsettled
    } else if closed {
        BaseStep::Closed
    } else {
        BaseStep::Exhausted
    }
}

/// What the loop does when a send had no answer.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unanswered {
    /// The bytes of the change tell whether it landed.
    ReadBack,
    Unsettled,
}

/// `writes` says that the change made new bytes, and `swap` that it is an erase's swap, whose base the generation fixes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unsettled <==> !writes && !swap,
        out is ReadBack <==> read_back_spec(writes, swap),
))]
pub(super) fn unanswered(writes: bool, swap: bool) -> Unanswered {
    if writes || swap { Unanswered::ReadBack } else { Unanswered::Unsettled }
}

/// A missing proof of deletion must keep a named object unread.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        shown matches Some(value) ==> out == value,
        shown is None ==> out == unread,
))]
pub(super) fn evidence<T>(shown: Option<T>, unread: T) -> T {
    match shown {
        Some(value) => value,
        None => unread,
    }
}

/// A failed open rules out a keyring only after both regions confirm family retirement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        gone ==> out == Ok(None),
        !gone ==> out == Err(error),
))]
pub(super) fn family_failure<T, E>(gone: bool, error: E) -> Result<Option<T>, E> {
    if gone { Ok(None) } else { Err(error) }
}

/// Stop immediately on a covering floor. Otherwise only a remaining comparison permits another send.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(super) enum FloorStep { Closed, Retry, Busy }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Closed <==> through <= floor,
        out is Retry <==> floor < through && attempt + 1 < limit,
        out is Busy <==> floor < through && attempt + 1 >= limit,
))]
pub(super) fn floor_step(through: u64, floor: u64, attempt: u32, limit: u32) -> FloorStep {
    if swap_closed(Some(through), floor) { FloorStep::Closed }
    else if wait_before_retry(attempt, limit) { FloorStep::Retry }
    else { FloorStep::Busy }
}
