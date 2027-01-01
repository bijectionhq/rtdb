//! Independently constructible transaction request, receipt and grant value types.
//!
//! Codecs, publication and adapter framing share these values without depending on the query engine.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{
    meta::{CountRange, GroupedCount, IndexDefinition},
    persisted::ReadKey,
};
use rtdb_domain::claim::evidence::Claim;
use rtdb_read::{
    filter::WitnessSelection,
    summary_witness::SummaryWitness,
};
use {
    rtdb_storage_encoding::coord::{Cut as Basis, TimedCut as Cut, Version as LogVersion},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, logical::{LogicalType, TimeUnit}, ordered::StructFields, value::Value},
    rtdb_domain::scope::ScopeTagColumn,
};

use crate::errors::invalid_record;
use rtdb_domain::scope::DecisionScope;
pub use rtdb_tx_contract::receipt::Receipt;
use rtdb_tx_contract::valid_time::ValidTime;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod effects;
pub use effects::{CatalogEffect, Effects, RowEffect};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission;
pub use submission::{AdapterSubmission, GuardedWrite, Span, Untyped};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod effect_use;
pub use effect_use::{Does, EffectUse};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod model_step;
pub(crate) use model_step::{counter_actor_for, counter_actor_matches};

/// What the speculative head asks the writer driver to do with one request.
#[derive(Debug)]
pub enum Decision {
    /// Reply now: a replayed receipt for an acknowledged key, or a validation answered at the
    /// durable head. Nothing is appended.
    Answer(Receipt),
    /// Non-terminal `not_before` refusal (`witnessed_lo < not_before`): writes nothing and
    /// receipts nothing; the caller retries under the same key after `retry_after`.
    NotYet { retry_after: std::time::Duration },
    /// Append `entry`, a transaction's metadata sections and batch, at `position`, in position order. Reply with the
    /// receipt that acknowledgement releases once `position` is durable.
    Append { position: u64, entry: rtdb_history::Entry },
    /// Prefetch these keys at the decision head and decide again.
    NeedReads(BTreeSet<ReadKey>),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod granted;
pub use granted::GrantedTime;
pub use granted::{AssignedTime, FrameOrder, OrderFields, RecordOrder, Ungranted};

impl From<Ungranted> for Anomaly {
    fn from(refusal: Ungranted) -> Self {
        match refusal {
            Ungranted::Uncovered if model_step::ungranted_is_uncovered(true) => crate::errors::invalid_record(),
            Ungranted::Refused(reason) => crate::system_time::time_refusal(reason),
            Ungranted::Uncovered => crate::errors::invalid_record(),
        }
    }
}

impl From<Untyped> for Anomaly {
    fn from(_: Untyped) -> Self { invalid_record() }
}

/// The version and time one decision takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub position: LogVersion,
    pub time: Option<GrantedTime>,
    /// The lower time bound witnessed by the keepers for this decision.
    pub witnessed_lower: Option<Timestamp>,
    /// The upper time bound witnessed by the keepers for this decision: the ceiling an erase's time must be stamped at
    /// (`rtdb_tx::time_window::erase_stamp`). In memory only; `None` where the decision was not granted at a witness.
    pub witnessed_upper: Option<Timestamp>,
    /// The keeper-witnessed instant used to weight this batch's census deltas.
    pub census_moment: Option<Timestamp>,
}

impl Frame {
    /// The frame of a decision that publishes at its own version.
    pub fn at(position: LogVersion) -> Self {
        Self { position, time: None, census_moment: None, witnessed_lower: None, witnessed_upper: None }
    }

    /// This frame with the time its grant assigned.
    pub fn granted(self, time: GrantedTime) -> Self {
        Self { time: Some(time), ..self }
    }

    /// The time of a decision at `head` that must be granted one.
    pub fn assigned_at(&self, head: rtdb_storage_encoding::coord::TimedCut) -> Result<AssignedTime> {
        let grant = self.time.ok_or_else(crate::errors::invalid_record)?;
        Ok(GrantedTime::at_head(head, Timestamp::MIN, Some(grant))?)
    }

    /// Records the census moment for this batch.
    pub fn with_census_moment(self, census_moment: Timestamp) -> Self {
        Self { census_moment: Some(census_moment), ..self }
    }

    pub fn with_witnessed_lower(self, witnessed_lower: Timestamp) -> Self {
        Self { witnessed_lower: Some(witnessed_lower), ..self }
    }

    /// This frame with the upper bound of the keeper witness it was granted under.
    pub fn with_witnessed_upper(self, witnessed_upper: Timestamp) -> Self {
        Self { witnessed_upper: Some(witnessed_upper), ..self }
    }
}

pub fn order_error(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Window {
    pub not_before: Option<Timestamp>,
    pub before: Option<Timestamp>,
}

/// The lowest cut whose held answers a writer still judges a guard with. The writer and every request that it opened share it,
/// so an answer that was opened before the floor passed its cut is refused too. Otherwise a repeat, whose answer is gone,
/// could be refused while an earlier send of the same request still commits.
///
/// It never falls. A new writer starts at none: it opens each answer against the stored floor, so it refuses what that one
/// passed. It may accept a cut that its predecessor refused before it stored the floor. The predecessor recorded nothing for
/// that refusal, and the answer still stands.
#[derive(Debug, Default)]
pub struct AnswerFloor {
    initial: u64,
    shared: std::sync::OnceLock<Arc<std::sync::atomic::AtomicU64>>,
}

impl Clone for AnswerFloor {
    fn clone(&self) -> Self {
        Self { initial: self.initial, shared: std::sync::OnceLock::from(Arc::clone(self.shared())) }
    }
}

impl AnswerFloor {
    /// A local decision already knows the floor of its one immutable predecessor.
    pub fn at(initial: u64) -> Self { Self { initial, shared: Default::default() } }

    /// The first clone or raise binds every reader to the same monotone counter.
    fn shared(&self) -> &Arc<std::sync::atomic::AtomicU64> {
        self.shared.get_or_init(|| Arc::new(std::sync::atomic::AtomicU64::new(self.initial)))
    }

    pub fn raise(&self, floor: u64) { self.shared().fetch_max(floor, std::sync::atomic::Ordering::AcqRel); }

    /// Whether no guard may be judged any more with an answer of the cut `position`.
    pub fn passed(&self, position: u64) -> bool {
        let floor = self.shared.get().map_or(self.initial, |shared| shared.load(std::sync::atomic::Ordering::Acquire));
        model_step::answer_floor_passed(position, floor)
    }
}

#[cfg(test)]
#[test]
fn a_local_floor_stays_inline_and_the_first_clone_follows_every_raise() {
    let floor = AnswerFloor::at(5);
    assert!(floor.passed(4));
    assert!(!floor.passed(5));
    assert!(floor.shared.get().is_none());
    let opened = floor.clone();
    assert!(Arc::ptr_eq(floor.shared.get().unwrap(), opened.shared.get().unwrap()));
    assert!(opened.passed(4));
    assert!(!opened.passed(5));
    floor.raise(9);
    assert!(opened.passed(8));
    opened.raise(6);
    assert!(floor.passed(8));
    assert!(!opened.passed(9));
    let writer = AnswerFloor::default();
    assert!(!writer.passed(0));
    writer.raise(u64::MAX);
    let later = writer.clone();
    assert!(later.passed(u64::MAX - 1));
    assert!(!later.passed(u64::MAX));
    assert!(!floor.passed(9));
}

pub type OpenedWitness = rtdb_index_witness::witness::WitnessEvidence<WitnessSelection, SummaryWitness>;

impl<Work, Replay, S: std::borrow::Borrow<rtdb_submit::submit::Submit>> GuardedWrite<Work, Replay, S> {
    pub fn with_counter_actor(mut self, actor: Option<rtdb_bounds::owner_counter::CounterActor>) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.counter_actor = counter_actor_for(actor, adapter.submit.borrow().adds_owner_counters());
        }
        self
    }

    /// Whether deciding this request can record an erasure: an erase in the batch, or a typed submission that erases
    /// units. Such a request is decided only at a keeper-witnessed grant, where its time is stamped at the witness
    /// ceiling (`rtdb_tx::time_window::erase_stamp`).
    pub fn uses_erasure(&self) -> bool {
        self.effect_use().erases || self.adapter_submit().is_some_and(|(_, submit)| submit.borrow().erases())
    }

    /// What the effects of both branches do. A typed submission names its own.
    pub fn effect_use(&self) -> EffectUse { self.then.used().and(self.otherwise.used()) }

    pub fn settle_publication(self, edit: rtdb_fold_persisted::history::StagingRootEdit) -> Result<Self> {
        let (next, held) = (edit.next.charged_bytes(), edit.predecessor.charged_bytes());
        Ok(self.releasing(edit, next, held)?)
    }

    /// The closed units that this write looked up.
    pub fn looked_up(&self) -> Option<&Arc<rtdb_erase_ledger::looked_up::OwnAnswers>> { self.adapter.as_ref()?.looked_up.as_ref() }

    /// Marks the exchange that carries this request: an append candidate of its write exists.
    pub fn decide_append(&self) {
        if let Some(adapter) = &self.adapter {
            adapter.append.decide();
        }
    }

    /// The reader scope the request's decision reads under, `None` for a request with no adapter submission.
    pub fn read_scope(&self) -> Option<&rtdb_domain::scope::ScopeFilter> {
        self.adapter.as_ref().map(|adapter| adapter.visibility.read_scope())
    }

    /// The reservation turn the decision is ordered by, `None` for a request without a typed submission.
    pub fn turn(&self) -> Option<&rtdb_tx_contract::reservation::Turn> {
        self.adapter.as_ref().map(|adapter| &adapter.turn)
    }

    /// The ticket held by this submission, when it has a dedicated attempt.
    pub fn ticket(&self) -> Option<&rtdb_tx_contract::reservation::ticket::Ticket> {
        self.turn()?.attempt.as_ref()
    }

    /// Whether authority must accompany this request to a decision that evaluates user-supplied conditions.
    pub fn owner_counter_settlement(&self) -> Option<&rtdb_bounds::owner_counter::Settlement> {
        self.adapter_submit()?.1.borrow().owner_counter_settlement()
    }

    pub fn reads_for_decision(&self) -> bool {
        let adapter_reads = self.adapter.as_ref().is_some_and(adapter_needs_reads);
        let if_absent_put = branch_has_if_absent_put(&self.then, &self.otherwise);
        model_step::write_reads_for_decision(!self.guards.is_empty(), !self.requires.is_empty(), adapter_reads, if_absent_put)
    }

    pub fn claims(&self) -> impl Iterator<Item = &Claim> {
        self.requires.iter().chain(&self.guards).filter_map(|guard| match guard {
            Guard::Unchanged(claim) => Some(claim),
            _ => None,
        })
    }

    /// The horizon its key carries, past which neither this request nor a retry of it is admitted.
    pub fn retry_horizon(&self) -> Option<Timestamp> { self.key.horizon() }

    /// The tables the request's `then` branch declares or writes rows into: those whose level-0 backlog weighs on its
    /// admission.
    pub fn tables(&self) -> BTreeSet<TableRef> {
        self.then.tables().cloned()
            .chain(self.adapter_submit().into_iter().flat_map(|(_, submit)| submit.borrow().tables().into_iter().map(|table| table.table_ref())))
            .collect()
    }

    /// The publication intent retained in a typed Publish receipt.
    pub fn retained_publication_intent(&self) -> Option<[u8; 32]> {
        let adapter = self.adapter.as_ref()?;
        adapter.publication_intent
    }

    /// Judges its key as one no receipt answers ([`rtdb_tx_contract::ledger::admit_key`]).
    pub fn admit_key(
        &self, witnessed_lower: Timestamp, meta: &rtdb_fold_persisted::history::DbHead,
    ) -> std::result::Result<(), rtdb_tx_contract::ledger::SubmitRefusal> {
        rtdb_tx_contract::ledger::admit_key(&self.key, witnessed_lower, meta.effective_retry_floor(), meta.readable_window())
    }
}

#[derive(Clone, Debug)]
pub enum Guard {
    Unchanged(Claim),
    Version {
        table: TableRef,
        id: EntityId,
        valid_at: Option<Timestamp>,
        expect: Version,
    },
    CountAtMost { range: CountRange, when: When },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Version { Absent, Present, Written(Basis) }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When { Before, After }

#[derive(Clone, Debug)]
pub enum Cell { Value(Value), TxTime, TxBasis }

impl Cell {
    pub fn resolve(&self, cut: Cut) -> Value {
        match (model_step::cell_resolution_kind(matches!(self, Self::Value(_)), matches!(self, Self::TxTime)), self) {
            (model_step::CellKind::Literal, Self::Value(value)) => value.clone(),
            (model_step::CellKind::TxTime, _) => Value::instant(cut.system_time.0, TimeUnit::Microsecond, "UTC"),
            _ => Value::Binary(cut.basis.to_bytes().to_vec()),
        }
    }
}

fn adapter_needs_reads<Work, Replay, S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(adapter: &AdapterSubmission<Work, Replay, S>) -> bool {
    let require_unique_op = adapter.submit.borrow().all_ops()
        .any(|op| matches!(op, rtdb_submit::submit::Mutation::RequireUnique(_)));
    require_unique_op
}

fn branch_has_if_absent_put(then: &Effects, otherwise: &Effects) -> bool {
    [then, otherwise].into_iter()
        .flat_map(|branch| &branch.rows)
        .any(|effect| matches!(effect, RowEffect::Put { if_absent: true, .. }))
}

#[derive(Clone, Debug)]
pub struct Row {
    pub id: EntityId,
    pub valid: Option<ValidTime>,
    /// Its canonical bytes carry these in name order.
    pub cells: StructFields<Cell>,
}

impl Effects {
    /// The tables the branch declares or writes rows into, catalog effects' first.
    pub fn tables(&self) -> impl Iterator<Item = &TableRef> {
        self.catalog.iter().map(CatalogEffect::table).chain(self.rows.iter().map(RowEffect::table))
    }
}

#[cfg(test)]
#[test]
fn collecting_no_branches_requires_no_write_or_erase_rights() {
    let effects = std::iter::empty::<Effects>().collect::<Effects>();
    assert!(effects.is_empty());
    assert_eq!(effects.used(), EffectUse { writes: false, erases: false });
}

/// Several branches as one: their catalog effects, then their row effects, each in the order given.
impl FromIterator<Effects> for Effects {
    fn from_iter<I: IntoIterator<Item = Effects>>(branches: I) -> Self {
        branches.into_iter().fold(Self::default(), |mut joined, branch| {
            joined.catalog.extend(branch.catalog);
            joined.rows.extend(branch.rows);
            joined
        })
    }
}

impl From<RowEffect> for Effects {
    fn from(effect: RowEffect) -> Self { Self::rows(vec![effect]) }
}

impl From<CatalogEffect> for Effects {
    fn from(effect: CatalogEffect) -> Self { Self::catalog(vec![effect]) }
}

impl From<Vec<RowEffect>> for Effects {
    fn from(rows: Vec<RowEffect>) -> Self { Self::rows(rows) }
}

impl From<Vec<CatalogEffect>> for Effects {
    fn from(catalog: Vec<CatalogEffect>) -> Self { Self::catalog(catalog) }
}

/// A row of a placed table named by its `_id` and the locality value whose place keys it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PlacedEntity {
    pub id: EntityId,
    pub locality: EntityId,
}

/// One side-index declaration submitted to the writer; the writer stamps the declaring transaction's
/// position as [`rtdb_schema_vocab::index_declaration::IndexDeclaration::generation`] when committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SideIndexDeclaration {
    pub name: String,
    pub kind: rtdb_schema_vocab::index_declaration::KindId,
    pub columns: Vec<String>,
    pub partition_columns: Vec<String>,
    pub spec: Vec<u8>,
}

#[derive(Clone, Debug)]
pub enum Declaration {
    Schema(StructFields<LogicalType>, Vec<String>),
    Index(IndexDefinition),
    SideIndex(SideIndexDeclaration),
    Ttl(Option<u64>),
    Constraint { name: String, range: Option<CountRange> },
    GroupedConstraint { name: String, rule: GroupedCount },
    Drop,
    Visibility(ScopeTagColumn),
    SingleScopePerTx,
    /// Lets the adapter's erase action name the table.
    Erasable,
    /// Declares whether the table admits archive history reads (`Archive`) or only current reads (`Current`).
    History(rtdb_fold_persisted::meta::HistoryAccess),
    /// Removes the table's ordered or side index of that name.
    DropIndex(String),
    /// Fixes the table's placement class (SHARD-v1 §7).
    Place(rtdb_storage_encoding::id::PlacementClass),
}

impl<Work, Replay> GuardedWrite<Work, Replay> {
    /// The transaction an adapter submission by `principal` resolves as, under its principal-scoped receipt key.
    pub fn adapter(principal: [u8; 32], submit: rtdb_submit::submit::Submit) -> Self {
        Self::adapter_admitted(principal, submit, rtdb_domain::scope::DecisionScope::unrestricted())
    }

    pub fn adapter_admitted(
        principal: [u8; 32], submit: rtdb_submit::submit::Submit, visibility: rtdb_domain::scope::DecisionScope,
    ) -> Self {
        Self::typed_request(principal, submit, None, visibility)
    }

    pub(crate) fn typed_request(
        principal: [u8; 32], mut submit: rtdb_submit::submit::Submit,
        publication: Option<([u8; 32], [u8; 32])>, visibility: DecisionScope,
    ) -> Self {
        submit.resolve_literal_unions();
        let (publication_manifest, publication_intent) = publication.unzip();
        Self {
            key: rtdb_submit::submit::receipt_key(&principal, &submit.retry_key),
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            then: Effects::default(),
            otherwise: Effects::default(),
            requires: Vec::new(),
            adapter: Some(AdapterSubmission {
                principal, span: None, submit, decision: None, work: None, append: Default::default(), publication_manifest, publication_intent, publication_settlement: None,
                expected_incarnation: None, counter_actor: None,
                publication_live_until: None,
                staged_unchanged: Default::default(), staged_absent: Default::default(), visibility,
                witnesses: Default::default(), answers: Default::default(), answer_floor: Default::default(),
                turn: Default::default(), closed_ancestors: false, looked_up: None,
            }),
            request_digest: None,
            request_memory: None, anchor: Default::default(),
        }
    }
}

fn resolved_guard(guard: &rtdb_submit::submit::Guard) -> Option<rtdb_submit::submit::Guard> {
    use rtdb_submit::submit::Guard;
    match guard {
        Guard::Unchanged { predicate, since } => Some(Guard::Unchanged { predicate: predicate.literal_union()?, since: *since }),
        Guard::Absent { predicate } => Some(Guard::Absent { predicate: predicate.literal_union()? }),
        Guard::Witnessed { .. } | Guard::Query(_) | Guard::Global { .. } => None,
    }
}

/// Keep the first resolved predicate and construct the submitted guards in their final form.
/// The judge takes a complete Submit, so only a changed guard makes the operation list owned.
fn with_resolved_unions(submit: &rtdb_submit::submit::Submit) -> std::borrow::Cow<'_, rtdb_submit::submit::Submit> {
    use std::borrow::Cow;
    let mut remaining = submit.guards.iter().enumerate();
    let Some((index, first)) = remaining.find_map(|(i, guard)| Some((i, resolved_guard(guard)?))) else {
        return Cow::Borrowed(submit);
    };
    let mut guards = Vec::with_capacity(submit.guards.len());
    guards.extend(submit.guards.iter().take(index).cloned());
    guards.push(first);
    guards.extend(remaining.map(|(_, guard)| resolved_guard(guard).unwrap_or_else(|| guard.clone())));
    Cow::Owned(rtdb_submit::submit::Submit {
        database_id: submit.database_id, retry_key: submit.retry_key.clone(), guards,
        ops: submit.ops.clone(), within: submit.within, blinding: submit.blinding,
    })
}

#[cfg(test)]
#[test]
fn borrowed_submissions_keep_the_original_unless_a_guard_changes_and_preserve_guard_order() {
    use std::borrow::Cow;
    use rtdb_read::filter::{Column, Filter, KeyInputs, KeySource, Predicate, ValidSelect};
    use rtdb_submit::submit::{Guard, HistoryWindow, Mutation, Submit};
    let predicate = Predicate {
        table: rtdb_schema::model::TableName::new("app", "records").unwrap(),
        partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), valid: ValidSelect::At(7),
        filter: Some(Filter::KeyIn {
            union: KeyInputs::new([vec![7], vec![1], vec![7]].map(KeySource::Literal)).unwrap(),
            residual: Some(Box::new(Filter::IsNull(Column::Expires))),
        }),
    };
    let mut restricted = predicate.clone();
    restricted.partition_in.insert(vec![8]);
    let mut submit = Submit {
        database_id: [3; 32], retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap(),
        guards: vec![Guard::Absent { predicate: restricted }, Guard::Witnessed { sealed: vec![5; 256] }],
        ops: vec![Mutation::Delete {
            table: predicate.table.clone(),
            key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, units: BTreeSet::new(),
        }],
        within: Some(HistoryWindow::NotBefore(Timestamp(42))), blinding: None,
    };
    assert!(matches!(with_resolved_unions(&submit), Cow::Borrowed(held) if std::ptr::eq(held, &submit)));
    for index in 0..=submit.guards.len() {
        let mut single = submit.clone();
        single.guards.insert(index, Guard::Absent { predicate: predicate.clone() });
        let Cow::Owned(actual) = with_resolved_unions(&single) else { panic!() };
        single.resolve_literal_unions();
        assert_eq!(actual, single);
    }
    submit.guards.insert(1, Guard::Unchanged { predicate: predicate.clone(), since: 9 });
    submit.guards.push(Guard::Absent { predicate });
    let mut expected = submit.clone();
    expected.resolve_literal_unions();
    let Cow::Owned(actual) = with_resolved_unions(&submit) else { panic!("expected resolved guards") };
    assert_eq!(actual, expected);
    assert!(submit.guards[1].predicate().unwrap().has_membership());
    assert_eq!(actual.guards[1].predicate().unwrap().partition_in, BTreeSet::from([vec![1], vec![7]]));
    assert!(matches!(with_resolved_unions(&actual), Cow::Borrowed(held) if std::ptr::eq(held, &actual)));
}

impl<'a, Work, Replay> GuardedWrite<Work, Replay, std::borrow::Cow<'a, rtdb_submit::submit::Submit>> {
    /// Borrows `submit` without cloning unless a guard contains a literal-union membership that must be resolved.
    pub fn adapter_borrowed(
        principal: [u8; 32], submit: &'a rtdb_submit::submit::Submit, visibility: rtdb_domain::scope::DecisionScope,
    ) -> Self {
        let submit = with_resolved_unions(submit);
        Self {
            key: rtdb_submit::submit::receipt_key(&principal, &submit.retry_key),
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            then: Effects::default(),
            otherwise: Effects::default(),
            requires: Vec::new(),
            adapter: Some(AdapterSubmission {
                principal, span: None, submit, decision: None, work: None, append: Default::default(),
                publication_manifest: None, publication_intent: None, publication_settlement: None,
                expected_incarnation: None, counter_actor: None,
                publication_live_until: None,
                staged_unchanged: Default::default(), staged_absent: Default::default(), visibility,
                witnesses: Default::default(), answers: Default::default(), answer_floor: Default::default(),
                turn: Default::default(), closed_ancestors: false, looked_up: None,
            }),
            request_digest: None,
            request_memory: None, anchor: Default::default(),
        }
    }
}
