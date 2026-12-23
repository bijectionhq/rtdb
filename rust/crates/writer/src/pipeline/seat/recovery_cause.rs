//! Why a writer recovers.

#![allow(unexpected_cfgs)]

/// Why a failed write entered recovery: segment expiry keeps its definite refusal until rolled by
/// the caller or cell, whereas any other failure rolls an unfenced forced-reseal capability in place. A deadline reservation
/// that no sent group backs, or may come to land, always rolls: the roll's head write settles it and refuses a late one.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum RecoveryCause {
    Expired,
    Reservation,
    Other,
}
