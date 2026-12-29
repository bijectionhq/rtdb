//! An original decision and its request-local observations.

#![allow(unexpected_cfgs)]

use {rtdb_storage_encoding::coord::{Cut as Basis, TimedCut as Cut}, rtdb_value::timestamp::Timestamp, rtdb_domain::retry_identity::RetryIdentity};
use rtdb_submit::submit::Evidence;
use crate::transaction_api::settlement::Outcome;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(bound(serialize = "R: serde::Serialize", deserialize = "R: serde::Deserialize<'de>")))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Receipt<R = rtdb_submit::submit::Refusal, G = rtdb_submit::submit::Guard> {
    pub key: RetryIdentity,
    pub basis: Basis,
    pub system_time: Timestamp,
    pub outcome: Outcome,
    pub replayed: bool,
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default))]
    pub erasure: Option<Timestamp>,
    /// An adapter submission's outcome beyond its cut; its record restores it from the submit frame it carries.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default, skip_serializing_if = "Option::is_none"))]
    pub adapter: Option<rtdb_submit::submit::Evidence<R>>,
    /// Request-local evidence of the common guard that refused an adapter submission.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    pub reservation_guard: Option<G>,
    /// What the frame header commits to beside the typed outcome.
    /// The entry stores the binding in its owner section and the receipt row stores it in the decision column.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    pub decision: Option<rtdb_submit::submit::decision::Binding>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl<R, G> Receipt<R, G> {
    pub open spec fn request_local(&self) -> bool {
        ||| self.replayed
        ||| self.reservation_guard is Some
        ||| self.adapter matches Some(Evidence::Validated { .. })
        ||| self.adapter matches Some(Evidence::Unrecorded(_))
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, G> Receipt<R, G> {
    /// Return the original decision as this lookup's response.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (Receipt { replayed: true, ..self }),
        out.request_local(),
    ))]
    pub fn into_replay(mut self) -> Self {
        self.replayed = true;
        self
    }

    /// Does this answer carry request-only information? A negative answer
    /// still needs the staged transaction and its exact recorded evidence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.request_local()))]
    pub fn is_request_local(&self) -> bool {
        let transient = matches!(&self.adapter, Some(Evidence::Validated { .. } | Evidence::Unrecorded(_)));
        crate::transaction_api::settlement::request_only(self.replayed, &self.reservation_guard, transient)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.basis == self.basis, out.system_time == self.system_time,
    ))]
    pub fn timed_cut(&self) -> Cut {
        Cut { basis: self.basis, system_time: self.system_time }
    }

    /// Whether this receipt can be an original at the named cut.
    /// The caller still compares the recorded request.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (!self.request_local() && self.basis.database.0 == database
            && self.basis.version.0 == position),
    ))]
    pub fn original_at(&self, database: [u8; 16], position: u64) -> bool {
        !self.is_request_local() && self.basis.is_at(database, position)
    }
}

/// Selects whether anchored receipt lookup also compares the retained request.
#[derive(Clone, Copy)]
pub enum ReceiptMatch {
    Key,
    AdapterFingerprint([u8; 32]),
    /// The request of a keyed native write or session commit (`GuardedWrite::recorded_fingerprint`).
    WriteFingerprint([u8; 32]),
}
