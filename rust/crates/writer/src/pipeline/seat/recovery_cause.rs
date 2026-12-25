//! Why a writer recovers.

#![allow(unexpected_cfgs)]

/// Why a failed write entered recovery: segment expiry keeps its definite refusal until rolled by
/// the caller or cell, whereas any other failure rolls an unfenced forced-reseal capability in place. A deadline reservation
/// that no sent group backs, or may come to land, always rolls: the roll's head write settles it and refuses a late one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RecoveryCause {
    Expired,
    Reservation,
    Other,
}
