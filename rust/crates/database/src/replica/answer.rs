//! Whether a followed replica may answer a read, once the wait for its cut is over.
//!
//! A read names the least cut it must see: the position it asked for, the one the writer certified for it, or the one a
//! round of the log answered for it. The replica answers from its published head at or above that cut, while the claim on
//! that head stands and no fault is latched. Everything else is a refusal, never an older answer.
//!
//! `verification/verus/replica_publication` mounts this file; the link area `replica_publication` proves `answers` equal
//! to that of Lean `RTDB.Read.ReadNode`, which follows it to what a caller sees.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Answer {
    /// The published head.
    Head,
    /// The replica latched a fault, which it keeps.
    Faulted,
    /// No claim on the published head stands now.
    Unclaimed,
    /// The published head is below the cut, or nothing is loaded.
    Behind,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: replica_publication = RTDB.Read.ReadNode.answers
pub open spec fn answers(loaded: bool, faulted: bool, lapsed: bool, applied: u64, required: u64) -> bool {
    loaded && !faulted && !lapsed && required <= applied
}

}

/// `applied` is the position of the published head and `required` the least cut the read must see.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Head <==> answers(loaded, faulted, lapsed, applied, required),
        out is Faulted <==> faulted,
        out is Unclaimed <==> !faulted && lapsed,
))]
pub(super) fn answer(loaded: bool, faulted: bool, lapsed: bool, applied: u64, required: u64) -> Answer {
    if faulted {
        Answer::Faulted
    } else if lapsed {
        Answer::Unclaimed
    } else if loaded && required <= applied {
        Answer::Head
    } else {
        Answer::Behind
    }
}
