//! A guarded write with what the writer binds to its typed submission.
//!
//! Each binding changes one part of the submission and leaves every other as it was. A request without a typed submission
//! takes none: it stays the request that was admitted, or it is refused where the writer relies on the binding.
//!
//! `verification/verus/guarded_write` mounts this file.

#![allow(unexpected_cfgs)]

use std::sync::Arc;

use {rtdb_domain::{admission::client_tag::ClientAdmissionTag, scope::DecisionScope, retry_identity::RetryIdentity}, rtdb_value::{error::Result, id::Place, timestamp::Timestamp}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::model::{AnswerFloor, BindingRetirement, FenceAdmission, FenceGate, Guard, OpenedWitness, Window, effects::Effects};
use rtdb_tx_contract::premises::FencePremises;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Span {
    Requested,
    Admitted(u64),
}

/// An `rtdb.data.v1` typed-table submission carried as its own typed arm on [`GuardedWrite`],
/// separate from ordinary row/catalog operations.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct AdapterSubmission {
    pub principal: [u8; 32],
    pub(crate) span: Option<Span>,
    pub submit: rtdb_typed_model::submit::Submit,
    pub(crate) custody_edep: Option<u64>,
    /// What the commitment this submission's recorded decision signs binds besides the outcome. The writer draws its salt and
    /// the request digest covers the wire request, so the canonical bytes and every comparison of two requests leave it out.
    pub(crate) decision: Option<rtdb_typed_model::submit::decision::Binding>,
    /// Request-local authority for generation key wrapping at the ordered moment.
    pub(crate) generation_lease: Option<rtdb_typed_model::generation_floor::GenerationLease>,
    pub(crate) fences: FencePremises,
    /// Ordered enrollment evidence supplied by an owner of a placed database.
    pub(crate) fence_gate: Option<FenceGate>,
    pub(crate) fence_admission: Option<FenceAdmission>,
    pub(crate) fence_read_count: Option<u64>,
    /// The authenticated stable actor whose lineage `submit.fence_lineage` names, present exactly with that name.
    /// It travels in the canonical request beside the name, never in the submitted message.
    pub(crate) fence_actor: Option<rtdb_typed_model::fence::FenceActor>,
    pub(crate) work: Option<rtdb_typed_engine::submit::SubmitWork>,
    pub(crate) append: rtdb_tx_contract::adapter::AppendMark,
    /// The exact ordered parts of a publication, when it is this submission's source.
    pub(crate) publication_manifest: Option<[u8; 32]>,
    /// The caller's exact terminal operation, comparable after the staged bytes are released.
    pub(crate) publication_intent: Option<[u8; 32]>,
    /// Ordered storage transition prepared by the writer for publication. Its acknowledged value is transaction metadata.
    pub(crate) publication_settlement: Option<rtdb_fold_persisted::history::StagingRootEdit>,
    /// Earliest authenticated deadline of the staged legs, separate from the caller's history window.
    pub(crate) publication_live_until: Option<Timestamp>,
    /// Validated prefixes opened from the manifest's authenticated staged-part leaves.
    pub(crate) staged_unchanged: std::collections::BTreeMap<(rtdb_typed_model::filter::Predicate, u64), (u64, [u8; 32])>,
    pub(crate) staged_absent: std::collections::BTreeMap<rtdb_typed_model::filter::Predicate, (u64, [u8; 32])>,
    /// Request-local authority, excluded from its canonical bytes.
    pub(crate) visibility: DecisionScope,
    /// Opened by the writer's token key port. Canonical request bytes contain
    /// the received seals and exclude this request-local evidence.
    pub(crate) witnesses: std::collections::BTreeMap<Vec<u8>, Result<OpenedWitness>>,
    pub(crate) answers: std::collections::BTreeMap<(Vec<u8>, [u8; 32]), Result<rtdb_typed_engine::recorded_answer::RecordedAnswer>>,
    pub(crate) answer_floor: AnswerFloor,
    /// The caller's optional attempt and standing at the ordering authority.
    /// This request-local admission is outside the canonical transaction bytes. The default denotes a public writer.
    pub(crate) turn: rtdb_typed_model::reservation::Turn,
    /// Monotone lifecycle evidence observed by the writer, excluded from canonical request bytes.
    pub(crate) closed_ancestors: bool,
    /// The configured and durable policy extrema read by the deciding database, outside canonical request bytes.
    pub(crate) binding_retirement: Option<BindingRetirement>,
    pub(crate) binding_adoption: Option<Arc<rtdb_typed_model::erase::binding::AdoptionEvidence>>,
    /// A complete family hold cut, prepared by the ordered writer and excluded from canonical bytes.
    pub(crate) hold_family: Option<Arc<[rtdb_typed_model::submit::FamilyHoldVersion]>>,
    /// The closed units that this write looked up, kept over all of its rounds. The canonical bytes leave them out.
    pub(crate) looked_up: Option<Arc<rtdb_erase_ledger::looked_up::OwnAnswers>>,
    /// The held copies that go ahead of this erase, `None` where its own record writes them all.
    pub(crate) held_copies: Option<HeldCopiesAhead>,
}

/// The held copies that lie ahead of the record of their erase.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeldCopiesAhead {
    /// None is written yet. The writer judges the closing record as if they stood, to learn whether it would be refused and
    /// what it adds to the ledger. That judgement is never appended.
    Planned,
    /// They stand, each with the unit that has this digest, and the record of the erase keeps them.
    Written([u8; 32]),
}

/// The kernel's guarded write (pass E): guards judged at the order point, then the `then` [`Effects`] when they hold
/// and the `otherwise` [`Effects`] when they do not, under the request's key, window and requirements.
/// Its canonical bytes are the tx outcome family's `rtdb.tx.GuardedWrite` message, key first.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct GuardedWrite {
    pub key: RetryIdentity,
    /// Its canonical bytes carry these ascending and distinct.
    pub require: Vec<String>,
    pub window: Window,
    pub guards: Vec<Guard>,
    /// What the write applies when every guard holds.
    pub then: Effects,
    /// What the write applies when a guard fails.
    pub otherwise: Effects,
    pub requires: Vec<Guard>,
    pub adapter: Option<AdapterSubmission>,
    /// The fingerprint a session write is decided under, which its canonical bytes leave out.
    pub request_digest: Option<[u8; 32]>,
    /// What admitting it reserved, which its canonical bytes leave out.
    pub request_memory: Option<Arc<rtdb_budget::memory::MemoryReservation>>,
    /// A client-owned payload that enters the canonical intent and itself grants no authority.
    pub client_admission_tag: Option<ClientAdmission>,
    /// The admitting Permit's provenance with this request's client tag, as the writer commits it with each application
    /// event ([`Self::with_permit_provenance`]). The canonical bytes leave it out: a retry never regenerates it.
    pub write_admission: Option<rtdb_schema_vocab::event::EventAdmission>,
    /// The place the request's receipt is anchored at (SHARD-v1 §11 F8), `Home` unless it names one. Its canonical
    /// encoding carries an anchor place ahead of the payload, so a home request keeps its bytes.
    pub anchor: Place,
}

/// A write lacks what a binding needs, such as its typed submission, so nothing is bound and the write is refused.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Untyped;

/// A live client payload, or the commitment available from historical canonical bytes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ClientAdmission {
    Payload(ClientAdmissionTag),
    Commitment([u8; 32]),
}

#[cfg(verus_keep_ghost)]
verus! {

impl AdapterSubmission {
    /// What its caller submitted.
    pub closed spec fn asked(self) -> rtdb_typed_model::submit::Submit { self.submit }

    /// The principal that submitted it.
    pub closed spec fn owner(self) -> [u8; 32] { self.principal }

    pub closed spec fn deciding(self, decision: Option<rtdb_typed_model::submit::decision::Binding>) -> Self { Self { decision, ..self } }

    pub closed spec fn leasing(self, lease: Option<rtdb_typed_model::generation_floor::GenerationLease>) -> Self {
        Self { generation_lease: lease, ..self }
    }

    pub closed spec fn spanning(self, span: bool) -> Self {
        Self { span: if span { Some(Span::Requested) } else { None }, ..self }
    }

    pub closed spec fn retiring(self, retirement: Option<BindingRetirement>) -> Self {
        Self { binding_retirement: retirement, ..self }
    }

    /// Every ancestor of the database has ended or is disposed of.
    pub closed spec fn orphaned(self) -> Self { Self { closed_ancestors: true, ..self } }

    pub closed spec fn worked(self, work: Option<rtdb_typed_engine::submit::SubmitWork>) -> Self { Self { work, ..self } }

    pub closed spec fn marked(self, append: rtdb_tx_contract::adapter::AppendMark) -> Self { Self { append, ..self } }

    pub closed spec fn covered(self, cover: Option<u64>) -> Self { Self { custody_edep: cover, ..self } }

    pub closed spec fn fenced(self, fences: FencePremises) -> Self { Self { fences, ..self } }

    pub closed spec fn gated(self, gate: FenceGate) -> Self { Self { fence_gate: Some(gate), ..self } }

    pub closed spec fn enrolled(self, admission: FenceAdmission) -> Self { Self { fence_admission: Some(admission), ..self } }

    pub closed spec fn counted(self, count: u64) -> Self { Self { fence_read_count: Some(count), ..self } }

    pub closed spec fn settling(self, edit: rtdb_fold_persisted::history::StagingRootEdit) -> Self {
        Self { publication_settlement: Some(edit), ..self }
    }

    /// Whether the submission publishes staged parts.
    pub closed spec fn publishes(self) -> bool { self.publication_manifest is Some }

    pub closed spec fn staged_until(self, live_until: Option<Timestamp>) -> Self { Self { publication_live_until: live_until, ..self } }

    pub closed spec fn answered(self, own: Arc<rtdb_erase_ledger::looked_up::OwnAnswers>) -> Self { Self { looked_up: Some(own), ..self } }

    pub closed spec fn adopting(self, evidence: Arc<rtdb_typed_model::erase::binding::AdoptionEvidence>) -> Self {
        Self { binding_adoption: Some(evidence), ..self }
    }

    pub closed spec fn turned(self, turn: rtdb_typed_model::reservation::Turn) -> Self { Self { turn, ..self } }

    pub closed spec fn leased(self) -> bool { self.generation_lease is Some }

    pub closed spec fn premises(self) -> FencePremises { self.fences }

    pub closed spec fn live_until(self) -> Option<Timestamp> { self.publication_live_until }

    pub closed spec fn cover(self) -> Option<u64> { self.custody_edep }

    /// The unit of the copies that are written already.
    pub closed spec fn copied(self) -> Option<[u8; 32]> {
        match self.held_copies { Some(HeldCopiesAhead::Written(unit)) => Some(unit), _ => None }
    }

    pub closed spec fn plans(self) -> bool { self.held_copies == Some(HeldCopiesAhead::Planned) }
}

impl GuardedWrite {
    /// This request with `adapter` as its typed submission, and every other part as it is.
    pub open spec fn submitting(self, adapter: Option<AdapterSubmission>) -> Self { GuardedWrite { adapter, ..self } }
}

}

/// What the writer commits as the evidence of an admitted write: the provenance of the Permit that admitted it, with the tag
/// that its client sent. A tag is refused without a provenance, and so is a tag of which only the commitment is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> (sent is None || sent->0 is Payload && provenance is Some),
    out matches Ok(Some((given, tag))) ==> provenance == Some(given)
        && match tag { Some(tag) => sent == Some(ClientAdmission::Payload(tag)), None => sent is None },
    out matches Ok(None) ==> provenance is None,
))]
pub(super) fn evidence<P>(provenance: Option<P>, sent: Option<ClientAdmission>)
    -> std::result::Result<Option<(P, Option<ClientAdmissionTag>)>, Untyped>
{
    match (provenance, sent) {
        (Some(provenance), None) => Ok(Some((provenance, None))),
        (Some(provenance), Some(ClientAdmission::Payload(tag))) => Ok(Some((provenance, Some(tag)))),
        (None, None) => Ok(None),
        (_, Some(_)) => Err(Untyped),
    }
}

#[allow(clippy::manual_map)] // The contracts need the explicit match.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl GuardedWrite {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (GuardedWrite {
            client_admission_tag: match tag { Some(tag) => Some(ClientAdmission::Payload(tag)), None => None }, ..self
        }),
    ))]
    pub fn with_client_admission_tag(mut self, tag: Option<ClientAdmissionTag>) -> Self {
        self.client_admission_tag = match tag {
            Some(tag) => Some(ClientAdmission::Payload(tag)),
            None => None,
        };
        self
    }

    /// Binds the commitment of this submission's recorded decision ([`AdapterSubmission::decision`]).
    /// A caller that names no wire request gets no commitment, so its decision answers without evidence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.deciding(decision)), None => None }),
    ))]
    pub fn with_decision(mut self, decision: Option<rtdb_typed_model::submit::decision::Binding>) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { decision, ..held }),
            None => None,
        };
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.leasing(lease)), None => None }),
    ))]
    pub fn with_generation_lease(mut self, lease: Option<rtdb_typed_model::generation_floor::GenerationLease>) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { generation_lease: lease, ..held }),
            None => None,
        };
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.adapter matches Some(held) && held.leased())))]
    pub fn has_generation_lease(&self) -> bool {
        match &self.adapter {
            Some(adapter) => adapter.generation_lease.is_some(),
            None => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match self.adapter { Some(held) => Some(&held.premises()), None => None }))]
    pub fn fence_premises(&self) -> Option<&FencePremises> {
        match &self.adapter {
            Some(adapter) => Some(&adapter.fences),
            None => None,
        }
    }

    /// The principal and submission of an adapter transaction.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some((principal, submit)) ==>
            self.adapter matches Some(held) && *principal == held.owner() && *submit == held.asked(),
        out is None ==> self.adapter is None,
    ))]
    pub fn adapter_submit(&self) -> Option<(&[u8; 32], &rtdb_typed_model::submit::Submit)> {
        match &self.adapter {
            Some(submission) => Some((&submission.principal, &submission.submit)),
            None => None,
        }
    }

    /// Carries the trusted adapter's authorization to request a SPAN turn.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.spanning(span)), None => None }),
    ))]
    pub fn with_span(mut self, span: bool) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { span: if span { Some(Span::Requested) } else { None }, ..held }),
            None => None,
        };
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match self.adapter { Some(held) => held.live_until(), None => None }))]
    pub fn publication_live_until(&self) -> Option<Timestamp> {
        match &self.adapter {
            Some(adapter) => adapter.publication_live_until,
            None => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.retiring(retirement)), None => None }),
    ))]
    pub fn with_binding_retirement(mut self, retirement: Option<BindingRetirement>) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { binding_retirement: retirement, ..held }),
            None => None,
        };
        self
    }

    /// Admit erasure by a fork after the writer observes the end or disposal of every ancestor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.orphaned()), None => None }),
    ))]
    pub fn with_closed_ancestors(mut self) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { closed_ancestors: true, ..held }),
            None => None,
        };
        self
    }

    /// The custody dependency that the request names for what it writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match self.adapter { Some(held) => held.cover(), None => None }))]
    pub fn custody_edep(&self) -> Option<u64> {
        match &self.adapter {
            Some(adapter) => adapter.custody_edep,
            None => None,
        }
    }

    /// The digest of the unit of the copies that stand ahead of this erase.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.adapter { Some(held) => held.copied(), None => None },
    ))]
    pub fn held_copies(&self) -> Option<[u8; 32]> {
        match &self.adapter {
            Some(AdapterSubmission { held_copies: Some(HeldCopiesAhead::Written(unit)), .. }) => Some(*unit),
            _ => None,
        }
    }

    /// Whether this is the judgement of a closing record before its copies are written ([`HeldCopiesAhead::Planned`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.adapter matches Some(held) && held.plans())))]
    pub fn plans_held_copies(&self) -> bool {
        matches!(&self.adapter, Some(AdapterSubmission { held_copies: Some(HeldCopiesAhead::Planned), .. }))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.worked(work)), None => None }),
    ))]
    pub fn with_submit_work(mut self, work: Option<rtdb_typed_engine::submit::SubmitWork>) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { work, ..held }),
            None => None,
        };
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.marked(append)), None => None }),
    ))]
    pub fn with_append_mark(mut self, append: rtdb_tx_contract::adapter::AppendMark) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { append, ..held }),
            None => None,
        };
        self
    }

    /// Records the caller's reservation turn (SHARD-v2 R40): its attempt and standing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.turned(turn)), None => None }),
    ))]
    pub fn with_turn(mut self, turn: rtdb_typed_model::reservation::Turn) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { turn, ..held }),
            None => None,
        };
        self
    }

    /// Binds an admitted structured stamp to a typed decision and its canonical retries.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> self.adapter is Some,
        out matches Ok(bound) ==> bound == self.submitting(Some(self.adapter->0.covered(cover))),
    ))]
    pub fn with_custody_edep(mut self, cover: Option<u64>) -> std::result::Result<Self, Untyped> {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { custody_edep: cover, ..held }),
            None => return Err(Untyped),
        };
        Ok(self)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> self.adapter is Some,
        out matches Ok(bound) ==> bound == self.submitting(Some(self.adapter->0.fenced(fences))),
    ))]
    pub fn with_fence_premises(mut self, fences: FencePremises) -> std::result::Result<Self, Untyped> {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { fences, ..held }),
            None => return Err(Untyped),
        };
        Ok(self)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> self.adapter is Some,
        out matches Ok(bound) ==> bound == self.submitting(Some(self.adapter->0.gated(gate))),
    ))]
    pub fn with_fence_gate(mut self, gate: FenceGate) -> std::result::Result<Self, Untyped> {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { fence_gate: Some(gate), ..held }),
            None => return Err(Untyped),
        };
        Ok(self)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> self.adapter is Some,
        out matches Ok(bound) ==> bound == self.submitting(Some(self.adapter->0.enrolled(admission))),
    ))]
    pub fn with_fence_admission(mut self, admission: FenceAdmission) -> std::result::Result<Self, Untyped> {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { fence_admission: Some(admission), ..held }),
            None => return Err(Untyped),
        };
        Ok(self)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> self.adapter is Some,
        out matches Ok(bound) ==> bound == self.submitting(Some(self.adapter->0.counted(count))),
    ))]
    pub fn with_fence_read_count(mut self, count: u64) -> std::result::Result<Self, Untyped> {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { fence_read_count: Some(count), ..held }),
            None => return Err(Untyped),
        };
        Ok(self)
    }

    /// Binds the earliest deadline of the staged parts to a publication. No other write has staged parts.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> (self.adapter matches Some(held) && held.publishes()),
        out matches Ok(bound) ==> bound == self.submitting(Some(self.adapter->0.staged_until(live_until))),
    ))]
    pub fn with_publication_lease(mut self, live_until: Option<Timestamp>) -> std::result::Result<Self, Untyped> {
        self.adapter = match self.adapter {
            Some(held) => {
                if held.publication_manifest.is_none() { return Err(Untyped); }
                Some(AdapterSubmission { publication_live_until: live_until, ..held })
            }
            None => return Err(Untyped),
        };
        Ok(self)
    }

    /// Binds to a publication the edit that releases its staged parts. The staging root holds `held` bytes before it and `next`
    /// after it. A publication always releases some, so an edit after which the root holds as many is refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> (self.adapter matches Some(write) && write.publishes()) && next < held,
        out matches Ok(bound) ==> bound == self.submitting(Some(self.adapter->0.settling(edit))),
    ))]
    pub(super) fn releasing(mut self, edit: rtdb_fold_persisted::history::StagingRootEdit, next: u64, held: u64) -> std::result::Result<Self, Untyped> {
        self.adapter = match self.adapter {
            Some(write) => {
                if write.publication_manifest.is_none() || next >= held { return Err(Untyped); }
                Some(AdapterSubmission { publication_settlement: Some(edit), ..write })
            }
            None => return Err(Untyped),
        };
        Ok(self)
    }

    /// The answers in `own` stay with this write until it is decided. Every round of it brings the same ones.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.answered(own)), None => None }),
    ))]
    pub fn with_looked_up(mut self, own: Arc<rtdb_erase_ledger::looked_up::OwnAnswers>) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { looked_up: Some(own), ..held }),
            None => None,
        };
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.adopting(evidence)), None => None }),
    ))]
    pub fn with_binding_adoption(mut self, evidence: Arc<rtdb_typed_model::erase::binding::AdoptionEvidence>) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { binding_adoption: Some(evidence), ..held }),
            None => None,
        };
        self
    }

    /// Whether the request only validates: no adapter submission and no effects in either branch.
    /// It answers at the acquired basis and publishes no record.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.adapter is None && self.then.applies_nothing() && self.otherwise.applies_nothing()),
    ))]
    pub fn validates_only(&self) -> bool {
        self.adapter.is_none() && self.otherwise.is_empty() && self.then.is_empty()
    }
}
