//! An original decision and its request-local observations.

#![allow(unexpected_cfgs)]

use rtdb_value::{
    coord::{Cut as Basis, TimedCut as Cut},
    error::Anomaly,
    retry_identity::RetryIdentity,
    timestamp::Timestamp,
};
use rtdb_typed::submit::{Evidence, Refusal};
use crate::transaction_api::settlement::Outcome;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Receipt {
    pub key: RetryIdentity,
    pub basis: Basis,
    pub system_time: Timestamp,
    pub outcome: Outcome,
    pub replayed: bool,
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default))]
    pub erasure: Option<Timestamp>,
    /// An adapter submission's outcome beyond its cut; its record restores it from the submit frame it carries.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default, skip_serializing_if = "Option::is_none"))]
    pub adapter: Option<rtdb_typed::submit::Evidence>,
    /// Request-local evidence of the common guard that refused an adapter submission.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    pub reservation_guard: Option<rtdb_typed::submit::Guard>,
    /// The deadlines ended by this ordinary or internal transaction's removal effects.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default))]
    pub cancelled_deadlines: Vec<rtdb_typed::submit::CancelledDeadline>,
    /// The admission evidence the writer committed with this decision's application events, released with the receipt
    /// of the write that committed them. Its record carries it in the entry's owner section; its receipt row holds the
    /// same bytes in the row's admission column, so a receipt read from the durable summary carries it.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    pub admission: Option<rtdb_format::event::EventAdmission>,
    /// What the commitment in the decision's frame header binds besides the outcome, for a typed decision. Its record
    /// carries it in the entry's owner section and its receipt row in the row's decision column, as they carry the admission.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    pub decision: Option<rtdb_typed::submit::decision::Binding>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Receipt {
    pub open spec fn request_local(&self) -> bool {
        ||| self.replayed
        ||| self.reservation_guard is Some
        ||| self.adapter matches Some(Evidence::Validated { .. })
        ||| self.adapter matches Some(Evidence::Unrecorded(_))
    }

    pub open spec fn missing_refusal(&self) -> Option<Anomaly> {
        match (self.adapter, self.outcome) {
            (None, Outcome::Refused { error }) => Some(error),
            _ => None,
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Receipt {
    /// Only a refusal without a recorded adapter result can supply
    /// derived evidence. Inspecting its kind needs no allocation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.missing_refusal() { Some(e) => Some(&e), None => None },
    ))]
    pub(crate) fn frameless_refusal(&self) -> Option<&Anomaly> {
        match (&self.adapter, &self.outcome) {
            (None, Outcome::Refused { error }) => Some(error),
            _ => None,
        }
    }

    /// Derive only missing refusal evidence at the answer boundary.
    /// A projected answer has the same eligibility for every original cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.missing_refusal() matches Some(e) ==> call_requires(project, (&e,)),
        ensures
            out == (Self { adapter: out.adapter, ..self }),
            out.request_local() == self.request_local(),
            self.missing_refusal() is None ==> out == self,
            self.missing_refusal() matches Some(e) ==>
                exists|r: Option<Refusal>| #[trigger] call_ensures(project, (&e,), r)
                    && out.adapter == match r { Some(f) => Some(Evidence::Refused(f)), None => None },
    ))]
    pub(crate) fn project_answer<F: Fn(&Anomaly) -> Option<Refusal>>(mut self, project: F) -> Self {
        if let Some(error) = self.frameless_refusal() {
            if let Some(refusal) = project(error) {
                self.adapter = Some(Evidence::Refused(refusal));
            }
        }
        self
    }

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
