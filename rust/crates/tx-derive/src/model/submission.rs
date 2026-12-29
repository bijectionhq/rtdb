//! A guarded write with what the writer binds to its typed submission.
//!
//! Each binding changes one part of the submission and leaves every other as it was. A request without a typed submission
//! takes none: it stays the request that was admitted, or it is refused where the writer relies on the binding.
//!
//! `verification/verus/guarded_write` mounts this file.

#![allow(unexpected_cfgs)]

use std::sync::Arc;

use {rtdb_domain::{scope::DecisionScope, retry_identity::RetryIdentity}, rtdb_storage_encoding::id::Place, rtdb_value::{error::Result, timestamp::Timestamp}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::model::{AnswerFloor, Declaration, Guard, OpenedWitness, PlacedEntity, Row, Window, effects::Effects};
use rtdb_submit::submit::DatabaseIncarnation;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Span {
    Requested,
    Admitted(u64),
}

/// Work and Replay are supplied by the judge and excluded from the canonical request.
/// An `rtdb.v1.tables` typed-table submission carried as its own typed arm on [`GuardedWrite`],
/// separate from ordinary row/catalog operations.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct AdapterSubmission<
    Work,
    Replay,
    S = rtdb_submit::submit::Submit,
    A = rtdb_tx_contract::adapter::AppendMark,
    E = rtdb_fold_persisted::history::StagingRootEdit,
    Pred = rtdb_read::filter::Predicate,
    W = OpenedWitness,
    F = AnswerFloor,
    T = rtdb_tx_contract::reservation::Turn,
    O = rtdb_erase_ledger::looked_up::OwnAnswers,
> {
    pub principal: [u8; 32],
    pub span: Option<Span>,
    pub submit: S,
    /// What the commitment this submission's recorded decision signs binds besides the outcome. The writer draws its salt and
    /// the request digest covers the wire request, so the canonical bytes and every comparison of two requests leave it out.
    pub decision: Option<rtdb_submit::submit::decision::Binding>,
    pub expected_incarnation: Option<DatabaseIncarnation>,
    pub counter_actor: Option<rtdb_bounds::owner_counter::CounterActor>,
    pub work: Option<Work>,
    pub(crate) append: A,
    /// The exact ordered parts of a publication, when it is this submission's source.
    pub publication_manifest: Option<[u8; 32]>,
    /// The caller's exact terminal operation, comparable after the staged bytes are released.
    pub publication_intent: Option<[u8; 32]>,
    /// Ordered storage transition prepared by the writer for publication. Its acknowledged value is transaction metadata.
    pub publication_settlement: Option<E>,
    /// Earliest authenticated deadline of the staged legs, separate from the caller's history window.
    pub publication_live_until: Option<Timestamp>,
    /// Validated prefixes opened from the manifest's authenticated staged-part leaves.
    pub staged_unchanged: std::collections::BTreeMap<(Pred, u64), (u64, [u8; 32])>,
    pub staged_absent: std::collections::BTreeMap<Pred, (u64, [u8; 32])>,
    /// Request-local authority, excluded from its canonical bytes.
    pub visibility: DecisionScope,
    /// Opened by the writer's token key port. Canonical request bytes contain
    /// the received seals and exclude this request-local evidence.
    pub witnesses: std::collections::BTreeMap<Vec<u8>, Result<W>>,
    pub answers: std::collections::BTreeMap<(Vec<u8>, [u8; 32]), Result<Replay>>,
    pub answer_floor: F,
    /// The caller's optional attempt and standing at the ordering authority.
    /// This request-local admission is outside the canonical transaction bytes. The default denotes a public writer.
    pub turn: T,
    /// Monotone lifecycle evidence observed by the writer, excluded from canonical request bytes.
    pub closed_ancestors: bool,
    /// The configured and durable policy extrema read by the deciding database, outside canonical request bytes.
    /// The closed units that this write looked up, kept over all of its rounds. The canonical bytes leave them out.
    pub(crate) looked_up: Option<Arc<O>>,
}

/// The kernel's guarded write (pass E): guards judged at the order point, then the `then` [`Effects`] when they hold
/// and the `otherwise` [`Effects`] when they do not, under the request's key, window and requirements.
/// Its canonical bytes are the tx outcome family's `rtdb.tx.GuardedWrite` message, key first.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct GuardedWrite<
    Work,
    Replay,
    S = rtdb_submit::submit::Submit,
    A = rtdb_tx_contract::adapter::AppendMark,
    E = rtdb_fold_persisted::history::StagingRootEdit,
    Pred = rtdb_read::filter::Predicate,
    W = OpenedWitness,
    F = AnswerFloor,
    T = rtdb_tx_contract::reservation::Turn,
    O = rtdb_erase_ledger::looked_up::OwnAnswers,
    Win = Window,
    G = Guard,
    R = Row,
    P = PlacedEntity,
    D = Declaration,
    M = rtdb_budget::memory::MemoryReservation,
> {
    pub key: RetryIdentity,
    /// Its canonical bytes carry these ascending and distinct.
    pub require: Vec<String>,
    pub window: Win,
    pub guards: Vec<G>,
    /// What the write applies when every guard holds.
    pub then: Effects<R, P, D>,
    /// What the write applies when a guard fails.
    pub otherwise: Effects<R, P, D>,
    pub requires: Vec<G>,
    pub adapter: Option<AdapterSubmission<Work, Replay, S, A, E, Pred, W, F, T, O>>,
    /// The fingerprint a session write is decided under, which its canonical bytes leave out.
    pub request_digest: Option<[u8; 32]>,
    /// What admitting it reserved, which its canonical bytes leave out.
    pub request_memory: Option<Arc<M>>,
    /// The place the request's receipt is anchored at (SHARD-v1 §11 F8), `Home` unless it names one. Its canonical
    /// encoding carries an anchor place ahead of the payload, so a home request keeps its bytes.
    pub anchor: Place,
}

/// A write lacks what a binding needs, such as its typed submission, so nothing is bound and the write is refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Untyped;

#[cfg(verus_keep_ghost)]
verus! {

impl<Work, Replay, S, A, E, Pred, W, F, T, O> AdapterSubmission<Work, Replay, S, A, E, Pred, W, F, T, O> {
    /// What its caller submitted.
    pub closed spec fn asked(self) -> S { self.submit }

    /// The principal that submitted it.
    pub closed spec fn owner(self) -> [u8; 32] { self.principal }

    pub closed spec fn deciding(self, decision: Option<rtdb_submit::submit::decision::Binding>) -> Self { Self { decision, ..self } }

    pub closed spec fn spanning(self, span: bool) -> Self {
        Self { span: if span { Some(Span::Requested) } else { None }, ..self }
    }

    /// Every ancestor of the database has ended or is disposed of.
    pub closed spec fn orphaned(self) -> Self { Self { closed_ancestors: true, ..self } }

    pub closed spec fn worked(self, work: Option<Work>) -> Self { Self { work, ..self } }

    pub closed spec fn marked(self, append: A) -> Self { Self { append, ..self } }


    pub closed spec fn expecting(self, expected_incarnation: Option<DatabaseIncarnation>) -> Self { Self { expected_incarnation, ..self } }

    pub closed spec fn settling(self, edit: E) -> Self {
        Self { publication_settlement: Some(edit), ..self }
    }

    /// Whether the submission publishes staged parts.
    pub closed spec fn publishes(self) -> bool { self.publication_manifest is Some }

    pub closed spec fn staged_until(self, live_until: Option<Timestamp>) -> Self { Self { publication_live_until: live_until, ..self } }

    pub closed spec fn answered(self, own: Arc<O>) -> Self { Self { looked_up: Some(own), ..self } }

    pub closed spec fn turned(self, turn: T) -> Self { Self { turn, ..self } }

    pub closed spec fn live_until(self) -> Option<Timestamp> { self.publication_live_until }


}

impl<Work, Replay, S, A, E, Pred, W, F, T, O, Win, G, R, P, D, M> GuardedWrite<Work, Replay, S, A, E, Pred, W, F, T, O, Win, G, R, P, D, M> {
    /// This request with `adapter` as its typed submission, and every other part as it is.
    pub open spec fn submitting(self, adapter: Option<AdapterSubmission<Work, Replay, S, A, E, Pred, W, F, T, O>>) -> Self { GuardedWrite { adapter, ..self } }
}

}
#[allow(clippy::manual_map)] // The contracts need the explicit match.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<Work, Replay, S, A, E, Pred, W, F, T, O, Win, G, R, P, D, M> GuardedWrite<Work, Replay, S, A, E, Pred, W, F, T, O, Win, G, R, P, D, M> {

    /// Binds the commitment of this submission's recorded decision ([`AdapterSubmission::decision`]).
    /// A caller that names no wire request gets no commitment, so its decision answers without evidence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.deciding(decision)), None => None }),
    ))]
    pub fn with_decision(mut self, decision: Option<rtdb_submit::submit::decision::Binding>) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { decision, ..held }),
            None => None,
        };
        self
    }

    /// The principal and submission of an adapter transaction.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some((principal, submit)) ==>
            self.adapter matches Some(held) && *principal == held.owner() && *submit == held.asked(),
        out is None ==> self.adapter is None,
    ))]
    pub fn adapter_submit(&self) -> Option<(&[u8; 32], &S)> {
        match &self.adapter {
            Some(submission) => Some((&submission.principal, &submission.submit)),
            None => None,
        }
    }

    /// Carries the trusted adapter's authorization to request an all-owner turn.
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

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.worked(work)), None => None }),
    ))]
    pub fn with_submit_work(mut self, work: Option<Work>) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { work, ..held }),
            None => None,
        };
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.submitting(match self.adapter { Some(held) => Some(held.marked(append)), None => None }),
    ))]
    pub fn with_append_mark(mut self, append: A) -> Self {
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
    pub fn with_turn(mut self, turn: T) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { turn, ..held }),
            None => None,
        };
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> self.adapter is Some,
        out matches Ok(bound) ==> bound == self.submitting(Some(self.adapter->0.expecting(expected_incarnation))),
    ))]
    pub fn with_expected_incarnation(mut self, expected_incarnation: Option<DatabaseIncarnation>) -> std::result::Result<Self, Untyped> {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { expected_incarnation, ..held }),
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
    pub(super) fn releasing(mut self, edit: E, next: u64, held: u64) -> std::result::Result<Self, Untyped> {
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
    pub fn with_looked_up(mut self, own: Arc<O>) -> Self {
        self.adapter = match self.adapter {
            Some(held) => Some(AdapterSubmission { looked_up: Some(own), ..held }),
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
