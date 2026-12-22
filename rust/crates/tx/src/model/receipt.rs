//! An original decision and its request-local observations.

#![allow(unexpected_cfgs)]

use rtdb_value::{
    coord::{Cut as Basis, TimedCut as Cut},
    retry_identity::RetryIdentity,
    timestamp::Timestamp,
};
use crate::transaction_api::settlement::Outcome;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
pub struct Receipt {
    pub key: RetryIdentity,
    pub basis: Basis,
    pub system_time: Timestamp,
    pub outcome: Outcome,
    pub replayed: bool,
    #[cfg_attr(not(verus_keep_ghost), serde(default))]
    pub erasure: Option<Timestamp>,
    /// An adapter submission's outcome beyond its cut; its record restores it from the submit frame it carries.
    #[cfg_attr(not(verus_keep_ghost), serde(default, skip_serializing_if = "Option::is_none"))]
    pub adapter: Option<rtdb_typed::submit::Evidence>,
    /// Request-local evidence of the common guard that refused an adapter submission.
    #[cfg_attr(not(verus_keep_ghost), serde(skip))]
    pub reservation_guard: Option<rtdb_typed::submit::Guard>,
    /// An opaque critical extension carried by the receipt and its retained copies.
    #[cfg_attr(not(verus_keep_ghost), serde(skip))]
    pub extension: Option<Vec<u8>>,
    /// The deadlines ended by this ordinary or internal transaction's removal effects.
    #[cfg_attr(not(verus_keep_ghost), serde(default))]
    pub cancelled_deadlines: Vec<rtdb_typed::submit::CancelledDeadline>,
    /// The admission evidence the writer committed with this decision's application events, released with the receipt
    /// of the write that committed them. Its record carries it in the entry's owner section, not in the receipt row.
    #[cfg_attr(not(verus_keep_ghost), serde(skip))]
    pub admission: Option<rtdb_format::event::EventAdmission>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Receipt {
    pub open spec fn request_local(&self) -> bool {
        use rtdb_typed::submit::Evidence;
        ||| self.replayed
        ||| self.reservation_guard is Some
        ||| self.adapter matches Some(Evidence::Validated { .. })
        ||| self.adapter matches Some(Evidence::Unrecorded(_))
    }
}
}

impl Receipt {
    /// Return the original decision as this lookup's response.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (Receipt { replayed: true, ..self }),
        out.request_local(),
    ))]
    pub(crate) fn into_replay(mut self) -> Self {
        self.replayed = true;
        self
    }

    /// Does this answer carry request-only information? A negative answer
    /// still needs the staged transaction and its exact recorded evidence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.request_local()))]
    pub fn is_request_local(&self) -> bool {
        use rtdb_typed::submit::Evidence;
        let transient = matches!(&self.adapter, Some(Evidence::Validated { .. } | Evidence::Unrecorded(_)));
        crate::transaction_api::settlement::request_only(self.replayed, &self.reservation_guard, transient)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.basis == self.basis, out.system_time == self.system_time,
    ))]
    pub(crate) fn timed_cut(&self) -> Cut {
        Cut { basis: self.basis, system_time: self.system_time }
    }

    /// Whether this receipt can be an original at the named cut.
    /// The caller still compares the recorded request and its admission.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (!self.request_local() && self.basis.database.0 == database
            && self.basis.version.0 == position),
    ))]
    pub fn original_at(&self, database: [u8; 16], position: u64) -> bool {
        !self.is_request_local() && self.basis.is_at(database, position)
    }
}
