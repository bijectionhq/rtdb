//! The read that a session holds: of the log, or of its open transaction. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use std::sync::Arc;

use super::{ClaimReads, LogQueryCapture, TransactionCapture};

pub enum QueryCapture<A> {
    Log(Arc<LogQueryCapture<A>>),
    Transaction(Arc<TransactionCapture<A>>),
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<A> QueryCapture<A> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (*self is Log)))]
    pub fn is_log(&self) -> bool { matches!(self, Self::Log(_)) }

    /// The claim recorder of an open read-write transaction's reads.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures match *self {
        QueryCapture::Log(_) => out is None,
        QueryCapture::Transaction(tx) => out == Some(&tx.claim_reads),
    }))]
    pub fn claim_reads(&self) -> Option<&Arc<ClaimReads>> {
        match self {
            Self::Log(_) => None,
            Self::Transaction(tx) => Some(&tx.claim_reads),
        }
    }
}
