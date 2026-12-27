//! Which refusals of the log end a writer, and what a settlement that was refused leaves the writer to do.
//!
//! `verification/verus/w36_c06_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A refusal of the log, as far as it bears on the right to write.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LogRefusal {
    /// Another writer took the place of this one.
    Superseded,
    /// The rights of the writer are gone, at the log or at its storage.
    Unauthorized,
    /// The database ended.
    Ended,
    /// It says nothing against the writer.
    Other,
}

/// What a refused settlement leaves the writer to do.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum AfterSettlement {
    /// No later pass can settle the append, so the next owner resolves it by receipt.
    Withdraw,
    /// The writer served until now and begins a recovery.
    Recover,
    /// The recovery that runs asks again.
    GoOn,
}

/// Whether the writer may write no more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> refusal is Other,
))]
pub(crate) fn ends_writer(refusal: LogRefusal) -> bool {
    match refusal {
        LogRefusal::Superseded | LogRefusal::Unauthorized | LogRefusal::Ended => true,
        LogRefusal::Other => false,
    }
}

/// A refusal that stops the writer does so also while it recovers. A recovery that runs is not begun again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Withdraw <==> stops,
    out is Recover <==> !stops && !recovering,
))]
pub(crate) fn after_settlement(stops: bool, recovering: bool) -> AfterSettlement {
    if stops {
        AfterSettlement::Withdraw
    } else if recovering {
        AfterSettlement::GoOn
    } else {
        AfterSettlement::Recover
    }
}
