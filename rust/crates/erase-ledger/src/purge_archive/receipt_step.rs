//! What the proposer of a purge receipt writes over the record that it was shown. `P` is the receipt itself.
//!
//! A published receipt is final: no step here writes over one. [`PurgeArchive::publish`](super::PurgeArchive::publish) makes it.
//! Verus area `purge_proposal`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A proposal reserves the first complete observation but does not close admission.
/// Only the publisher after a durable arm, or the invitation itself, makes it visible.
#[cfg_attr(not(verus_keep_ghost), derive(serde::Serialize, serde::Deserialize))]
pub(super) enum Receipt<P> {
    Prepared(P),
    // Only reviewed nonmembers remain in evidence.databases on disk.
    PublishedDelta(P),
    /// The proposal that stood here was older than a write or a failed audit of its erase. The next proposal replaces it.
    Withdrawn,
}

/// The receipt that stands was published, so it is not taken back.
pub(super) struct Published;

/// Proposes `receipt` where none stands. The first proposal wins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) && !(held is Withdrawn),
    Ruling::Write(next) => {
        &&& held matches Some(held) ==> held is Withdrawn
        &&& next matches Receipt::Prepared(proposed) && cloned::<P>(*receipt, proposed)
    },
    Ruling::Refuse(_) => false,
}))]
pub(super) fn preparing<P: Clone>(held: Option<&Receipt<P>>, receipt: &P) -> Ruling<Receipt<P>, Published> {
    match held {
        None | Some(Receipt::Withdrawn) => Ruling::Write(Receipt::Prepared(receipt.clone())),
        Some(Receipt::Prepared(_) | Receipt::PublishedDelta(_)) => Ruling::Keep,
    }
}

/// Takes back a proposal that is not published.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) ==> held is Withdrawn,
    Ruling::Write(next) => next is Withdrawn && (held matches Some(held) && held is Prepared),
    Ruling::Refuse(_) => held matches Some(held) && held is PublishedDelta,
}))]
pub(super) fn withdrawing<P>(held: Option<&Receipt<P>>) -> Ruling<Receipt<P>, Published> {
    match held {
        None | Some(Receipt::Withdrawn) => Ruling::Keep,
        Some(Receipt::Prepared(_)) => Ruling::Write(Receipt::Withdrawn),
        Some(Receipt::PublishedDelta(_)) => Ruling::Refuse(Published),
    }
}
