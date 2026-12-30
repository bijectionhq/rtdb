//! The same failure carries the evidence used for a retry and the reason reported to the client.
//! The database supplies the concrete log and storage types.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a submission could not deliver a live reply.
/// Keep the retry identity even when this particular attempt did not publish anything.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Debug)]
pub(crate) enum SubmitError<R, C, L, T, E, A> {
    /// The submission names the table that only [`crate::Standalone::install_page`] writes.
    Reserved,
    /// The checkpoint image would grow above its limit, or the decision is larger than one append.
    /// Nothing was decided, and the database goes on.
    /// A submission that only removes is still admitted.
    TooLarge,
    /// Rejected during pre-append preparation before touching the decision log.
    /// Nothing was appended or decided; the original structured anomaly is preserved.
    Rejected(A),
    /// The decision log definitively refused the append.
    Refused(R),
    /// Nobody knows whether the decision is durable.
    /// Each retry opens the database again first.
    /// [`crate::Standalone::settle`] asks about the claim.
    Unknown(C),
    /// The database ended by declared loss.
    /// Coverage alone cannot settle this submission.
    DeclaredLoss(L),
    /// A fresh barrier, if present, succeeded.
    /// A retry or a stationary answer may have needed no new barrier.
    /// No logical reply is released.
    Withheld {
        held: Option<T>,
        delivery: E,
        /// A separate failure of the physical work after a decided erase.
        interrupted: Option<E>,
    },
    /// Includes errors before admission.
    /// This alone cannot settle a retry.
    Storage(E),
}

#[cfg(verus_keep_ghost)]
verus! {

/// Only these failures establish that the attempt decided nothing.
pub(crate) open spec fn undecided_attempt<R, C, L, T, E, A>(error: SubmitError<R, C, L, T, E, A>) -> bool {
    error is Reserved || error is TooLarge || error is Rejected || error is Refused
}

}
