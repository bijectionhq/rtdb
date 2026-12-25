//! What a keyring's compare-and-swap loop does next, and when it may answer that nothing was written.
//!
//! A send without an answer may stand at the primary. From then on the loop never answers that the change was refused: it
//! either finds the change written or answers that its fate is unknown (`base_step`). Only a read of the exact bytes settles
//! such a send, and a change that has no bytes of its own cannot be found by one (`unanswered`).
//!
//! `logkeeper_proto::MutationSends` keeps the doubt. The Verus area `keyring_commit` proves this file. It has no Lean
//! counterpart.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the loop does with the base that it just read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BaseStep {
    /// Apply the change to the base and send it.
    Send,
    /// Nothing was written, and the keyring is being retired.
    Retiring,
    /// Nothing was written, and the base closed the generation of this swap.
    Closed,
    /// Nothing was written in any of the attempts.
    Exhausted,
    /// An earlier send may stand.
    Unsettled,
}

/// The step on a base. `retiring` says that it is the retirement fence, `closed` that it closed the generation of this swap,
/// `spent` that no attempt is left, and `in_doubt` that an earlier send had no answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Send <==> !retiring && !closed && !spent,
        out is Unsettled <==> in_doubt && (retiring || closed || spent),
        out is Closed ==> closed,
        out is Retiring <==> retiring && !in_doubt,
        out is Exhausted ==> spent,
))]
pub(super) fn base_step(retiring: bool, closed: bool, spent: bool, in_doubt: bool) -> BaseStep {
    if !retiring && !closed && !spent {
        BaseStep::Send
    } else if in_doubt {
        BaseStep::Unsettled
    } else if retiring {
        BaseStep::Retiring
    } else if closed {
        BaseStep::Closed
    } else {
        BaseStep::Exhausted
    }
}

/// What the loop does when a send had no answer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unanswered {
    /// The bytes of the change tell whether it landed.
    ReadBack,
    Unsettled,
}

/// `writes` says that the change made new bytes, and `swap` that it is an erase's swap, whose base the generation fixes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Unsettled <==> !writes && !swap))]
pub(super) fn unanswered(writes: bool, swap: bool) -> Unanswered {
    if writes || swap { Unanswered::ReadBack } else { Unanswered::Unsettled }
}
