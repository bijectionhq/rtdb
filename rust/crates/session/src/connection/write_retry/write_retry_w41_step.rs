//! When a client's key is in doubt before it was asked for, and what follows a receipt that the writer answered.
//!
//! `verification/verus/w41_c04_steps` mounts this file, and `rust/crates/session` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a write does with the receipt that its send was answered with.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AfterReceipt {
    /// The receipt is the answer of the write.
    Answers,
    /// A claim conflict on what the client read: only the client can tell whether its write still holds.
    Refuses,
    /// A claim conflict on what no client read.
    ResolvesAgain,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn follows(conflicted: bool, unread: bool) -> AfterReceipt {
    if !conflicted {
        AfterReceipt::Answers
    } else if unread {
        AfterReceipt::ResolvesAgain
    } else {
        AfterReceipt::Refuses
    }
}

/// An earlier call can have used a key that a client gave, until its status was asked for once.
pub(super) open spec fn doubted(resumable: bool, asked: bool) -> bool { resumable && !asked }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == doubted(resumable, asked)))]
pub(super) fn in_doubt_unasked(resumable: bool, asked: bool) -> bool {
    resumable && !asked
}

/// `conflicted` says that the receipt is of an unrecorded claim conflict, and `unread` that the write may be resolved again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == follows(conflicted, unread)))]
pub(super) fn after_receipt(conflicted: bool, unread: bool) -> AfterReceipt {
    match (conflicted, unread) {
        (false, _) => AfterReceipt::Answers,
        (true, true) => AfterReceipt::ResolvesAgain,
        (true, false) => AfterReceipt::Refuses,
    }
}
