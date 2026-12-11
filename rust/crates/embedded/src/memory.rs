//! An in-memory log and section source for the typed data plane.

use rtdb_typed::summary_witness::SummaryWitness;
use std::borrow::Cow;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    ops::Bound::{Excluded, Included},
    sync::{Arc, Mutex},
};

use rtdb_history::fork_filter::{ForkFilter, admit_fork_filter};
use rtdb_history::row_deadline::{RowAddress, Slots};
use rtdb_crypto::row_iid::RowIidKey;
use rtdb_value::hash::Digest;
use rtdb_value::{
    coord::{Cut, DatabaseId, LogCut, LogId, TimedCut, Version},
    error::{Anomaly, BusyKind, IncorrectKind, Kind, Overload},
    labels::{DecisionVisibility, ReaderScope, RowAccess, Visibility},
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};
use sha2::{Digest as _, Sha256};

use rtdb_typed::{
    changes::{CHANGE_WINDOW, ChangeAction, ChangeCursor, ChangeGroup, ChangeLimits, ChangeReceipt, Changes, FeedWindow, ReceiptedChange, RowChange, feed_window, group_limit, prior_images, retain_latest_rows},
    index_projection::{Image, index_targets, maintained_keys},
    erase::ErasedUnits,
    filter::{Predicate, ValidSelect, WitnessSelection},
    interest::{IndexedSelection, PlaceFamilyRows, Selection, WitnessInterest},
    judge::{BatchOutcome, PreparedBatch, Resolution, SubmitJudge},
    model::{Defined, Row, SectionCoverage, TableName, ValidTime, Value, held_table},
    query::{Query, Shape},
    read::{self, AdapterOrigin, ReadResult},
    reservation::{self, AfterConflict, Requirement, Standing},
    submit::{
        ChangeError, Evidence, ExpiryEntry, FamilyHoldVersion, Guard, Head, HeldDeadline, IndexedGuardBasis, IndexedGuardError,
        IndexedGuardSelection, Mutation, Predecessor, Refusal, RetainedReceipt,
        Submit, TableChanges, UnitVersion, Write, SWEEP_PAGE_SIZE,
        reaction::{ReactionRegistry, require_read_scope},
    },
    recorded_answer::{AnswerErasure, AnswerObservation, RecordedAnswer},
};

use rtdb_index::{
    derive::{Asserted, ProjectableImage, derive_event},
    footprint::{Effect, Use},
    kept_total::{KeptGroup, KeptTotalIdentity},
    projection::VersionId,
    read_token::{AnswerHandle, AnswerReadToken, AnswerRecipeToken, DerivedReadToken, TokenPayload, TokenSealer},
    section::{IndexDelta, Section, SectionKey},
    total::clearance::ClearanceIndex,
    witness::{SummaryClock, WitnessEvidence},
};

mod deadlines;
mod place_census;
mod purge;
mod retention;
mod source;

pub use retention::{CursorPin, IndexedSealedChanges};

use rtdb_history::certificate::CutEvidence;

type Result<T, E = Anomaly> = std::result::Result<T, E>;

type CarryEvent = (SectionKey, Vec<u8>, [u8; 32]);

/// A finished read and its authenticated witnesses, in query order.
pub struct MemoryRead {
    pub cut: TimedCut,
    pub result: ReadResult,
    pub witnesses: Vec<Option<Vec<u8>>>,
    pub recorded_answers: Vec<Option<AnswerObservation>>,
    /// The read's cut evidence, which a client judges with the one verifier (`rtdb_history::certificate::judge`, R79 §3.3):
    /// always [`CutEvidence::Embedded`], one stream and no log, so no frame by construction (N = 1).
    pub evidence: CutEvidence,
}

pub struct RegisteredWitness(WitnessInterest);

/// A positioned interest drains its row page through the first invalidating observation before ending.
pub enum WitnessChanges {
    Page(Changes),
    Invalidated(Version),
}

/// One attempt seen by the embedded ordering port.
#[derive(Debug)]
pub enum SubmitOrder {
    Settled(Evidence),
    Conflict { refusal: Refusal, previous: AfterConflict },
    Refused(Refusal),
    ReservationRefused(reservation::Refusal),
    Deferred { until: Timestamp },
}

enum OrderedDecision {
    Settled(Evidence),
    Deferred { until: Timestamp },
}

/// A snapshot of one embedded database's passive plane.
///
/// The caller supplies database identity, time and private token key material.
/// A fork shares the family's monotone erase ledger and takes a copy-on-write snapshot at its birth cut.
pub struct MemoryDatabase {
    id: [u8; 16],
    key: [u8; 32],
    row_iids: Arc<RowIidKey>,
    head: u64,
    retention: retention::Retention,
    state: Arc<State>,
    history: BTreeMap<u64, Entry>,
    receipts: BTreeMap<(Digest, Vec<u8>), RetainedReceipt>,
    reservations: reservation::Book,
    reservation_limits: Option<reservation::Limits>,
    restores: Vec<(u64, u64)>,
    erasures: Arc<Mutex<purge::Family>>,
    masked_armings: BTreeSet<uuid::Uuid>,
    answers: Mutex<BTreeMap<AnswerHandle, HeldAnswer>>,
    member: Option<Arc<purge::MemberHistory>>,
}

struct HeldAnswer {
    body: Vec<u8>,
    erasure: AnswerErasure,
}

#[derive(Clone, Default)]
struct State {
    generation_floors: rtdb_typed::generation_floor::GenerationFloors,
    time: Option<Timestamp>,
    incarnation: u64,
    tables: BTreeMap<TableName, Table>,
    sections: BTreeMap<rtdb_index::section::SectionKey, Section>,
    clearance: ClearanceIndex,
    clearance_erase_epoch: usize,
    deadlines: BTreeMap<RowAddress, Slots>,
    reactions: Arc<ReactionRegistry>,
    expiries: BTreeSet<(i64, TableName, Vec<u8>)>,
    carries: Arc<CarryBook>,
}

/// Payload-free residues and their matching settlement history at one snapshot.
#[derive(Clone, Default)]
struct CarryBook {
    kept_counts: BTreeMap<(SectionKey, Vec<u8>, Timestamp), u64>,
    grouped: BTreeMap<(SectionKey, Vec<u8>, Timestamp), rtdb_index::section::WideSummary>,
    settled: BTreeMap<CarryEvent, Timestamp>,
    reflected_erases: usize,
}

#[derive(Clone)]
struct Table {
    def: Defined,
    visibility: Option<Visibility>,
    generation: u64,
    rows: BTreeMap<Vec<u8>, Vec<Event>>,
    // Candidate rows by unit digest, in the same key order as the durable member index.
    unit_keys: BTreeSet<Vec<u8>>,
}

struct Entry {
    state: Arc<State>,
    delta: IndexDelta,
    expiry_transfers: BTreeSet<(SectionKey, VersionId)>,
    changes: BTreeMap<TableName, TableChanges>,
    feed: Vec<StoredChange>,
}

struct StoredChange {
    change: RowChange,
    visibility: Option<Visibility>,
}

#[derive(Default)]
struct Effects {
    delta: IndexDelta,
    expiry_transfers: BTreeSet<(SectionKey, VersionId)>,
    changes: BTreeMap<TableName, TableChanges>,
    feed: Vec<StoredChange>,
    closed: BTreeSet<UnitDigest>,
    held: u64,
    kept_totals: BTreeSet<KeptTotalIdentity>,
}

#[derive(Clone)]
struct Event {
    version: VersionId,
    at: u64,
    owner: [u8; 16],
    valid: ValidTime,
    row: Option<Row>,
}

fn erasure_fingerprint(erased: &BTreeSet<UnitDigest>) -> Digest {
    erased.iter().fold(Sha256::new(), |digest, unit| digest.chain_update(unit.0)).finalize().into()
}

impl MemoryDatabase {
    pub fn create(id: [u8; 16], token_key: [u8; 32]) -> Self {
        let held = held_table();
        let name = held.table.clone();
        let held_ref = name.table_ref();
        let mut state = State::default();
        state.tables.insert(name, Table {
            def: Defined::fresh(held), visibility: Visibility::builtin(&held_ref).cloned(),
            generation: 0, rows: BTreeMap::new(), unit_keys: BTreeSet::new(),
        });
        // The escrowed bounds' rows (SHARD-v2 R59): the commit judge writes them, readable by no label.
        for def in [rtdb_typed::bound::bounds_table(), rtdb_typed::bound::bound_blocks_table()] {
            state.tables.insert(def.table.clone(), Table {
                def: Defined::fresh(def), visibility: None, generation: 0, rows: BTreeMap::new(), unit_keys: BTreeSet::new(),
            });
        }
        let mut family = purge::Family::default();
        let member = family.join(DatabaseId(id), None).expect("an empty family has no member");
        let row_iids = Arc::new(RowIidKey::derive(&token_key).expect("the embedded lineage IID subkey has a fixed admissible length"));
        Self::born(id, token_key, row_iids, 0, Arc::new(state), Arc::new(Mutex::new(family)), member)
    }

    fn born(
        id: [u8; 16], key: [u8; 32], row_iids: Arc<RowIidKey>, birth: u64, state: Arc<State>,
        erasures: Arc<Mutex<purge::Family>>, member: Arc<purge::MemberHistory>,
    ) -> Self {
        let history = BTreeMap::from([(birth, Entry {
            state: Arc::clone(&state), delta: IndexDelta::new(), expiry_transfers: BTreeSet::new(), changes: BTreeMap::new(), feed: Vec::new(),
        })]);
        member.remember(birth, &state);
        Self {
            id, key, row_iids, head: birth, retention: retention::Retention::at(birth), state, history, erasures,
            receipts: BTreeMap::new(), reservations: reservation::Book::default(), reservation_limits: None,
            restores: Vec::new(), masked_armings: BTreeSet::new(), answers: Mutex::default(), member: Some(member),
        }
    }

    pub fn cut(&self) -> TimedCut { self.timed_cut(self.head, &self.state) }

    fn timed_cut(&self, position: u64, state: &State) -> TimedCut {
        TimedCut { basis: Cut::new(self.id, position), system_time: state.time.unwrap_or(Timestamp::MIN) }
    }

    fn head_at(&self, position: u64, time: Option<Timestamp>) -> Head {
        Head { cut: LogCut { log: LogId::of(DatabaseId(self.id)), through: Version(position) }, time }
    }

    fn require_live(&self) -> Result<()> {
        if self.member.is_none() {
            let kind = Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound);
            return Err(Anomaly::from_code(kind.code(), "The memory database is dropped"));
        }
        Ok(())
    }

    fn retained(&self, position: u64) -> Result<&State> {
        self.require_live()?;
        if position < self.retention.floor {
            use rtdb_value::error::{Code, CUT_RETIRED, NotFoundKind};
            let code = Code::new(CUT_RETIRED, Kind::NotFound(NotFoundKind::CutRetired));
            return Err(Anomaly::from_code(code, "The read cut is below the floor in force")
                .with_context("position", position.into()).with_context("floor", self.retention.floor.into()));
        }
        if let Some(&(cap, marker)) = self.restores.iter().rev().find(|&&(cap, marker)| cap < position && position < marker) {
            return Err(Anomaly::cut_undone(self.id, marker, cap, self.history.get(&cap).and_then(|entry| entry.state.time).map(|time| time.0)));
        }
        self.history.get(&position).map(|entry| entry.state.as_ref()).ok_or_else(|| {
            let kind = Kind::Busy(BusyKind::BasisAhead);
            Anomaly::from_code(kind.code(), "The memory database does not hold this cut")
        })
    }

    /// Create a child at the retained cut, materializing only the selected inheritance before publishing its birth.
    pub fn fork(&self, id: [u8; 16], at: u64, token_key: [u8; 32], inherit: Option<&ForkFilter>) -> Result<Self> {
        self.retained(at)?;
        let mut family = self.erasures.lock().expect("memory erase ledger");
        let retained = &self.history[&at].state;
        let mut state = Arc::clone(retained);
        if state.generation_floors != self.state.generation_floors {
            Arc::make_mut(&mut state).generation_floors = self.state.generation_floors.clone();
        }
        if let Cow::Owned(reflected) = family.reflect(DatabaseId(self.id), retained)? {
            Arc::make_mut(&mut state).carries = Arc::new(reflected);
        }
        let through = state.time.unwrap_or(Timestamp::MIN);
        if state.carries.settled.values().any(|time| *time > through) {
            let state = Arc::make_mut(&mut state);
            Arc::make_mut(&mut state.carries).cap(through);
        }
        if let Some(filter) = inherit {
            admit_fork_filter(filter)?;
            Arc::make_mut(&mut state).inherit(filter)?;
        }
        if !state.reactions.is_empty() {
            let birth = Sha256::new_with_prefix(b"rtdb/embedded-reaction-birth/v1\0")
                .chain_update(self.id).chain_update(id).chain_update(at.to_be_bytes()).finalize().into();
            Arc::make_mut(&mut state).inherit_reactions(inherit, birth)?;
        }
        let member = family.join(DatabaseId(id), Some(DatabaseId(self.id)))?;
        let mut child = Self::born(id, token_key, Arc::clone(&self.row_iids), at, state, Arc::clone(&self.erasures), member);
        child.reservation_limits = self.reservation_limits;
        let erased = family.closed_units(DatabaseId(id));
        if !erased.is_empty() { child.purge_payloads(&erased); }
        self.retention.fork(at, &mut child.retention);
        Ok(child)
    }

    pub fn restore(&mut self, cap: u64, time: Timestamp) -> Result<TimedCut> {
        let retained = self.retained(cap)?;
        let family = Arc::clone(&self.erasures);
        let family = family.lock().expect("memory erase ledger");
        let id = DatabaseId(self.id);
        if !family.open(id) {
            return Err(Anomaly::gone("The memory database is sealed"));
        }
        let mut state = retained.clone();
        state.generation_floors = self.state.generation_floors.clone();
        if let Cow::Owned(reflected) = family.reflect(id, retained)? {
            state.carries = Arc::new(reflected);
        }
        let marker = self.next_cut(time)?;
        let erased = family.closed_units(id);
        state.clearance = state.reflected_clearance(&erased, family.erase_epoch())?;
        state.clearance_erase_epoch = family.erase_epoch();
        self.restore_deadlines(&mut state, cap, marker, &erased);
        state.time = Some(time);
        state.incarnation = self.state.incarnation.saturating_add(1);
        let changes = self.state.tables.keys().chain(state.tables.keys()).map(|table| (table.clone(), TableChanges {
            wholesale: Some(Version(marker)), ..TableChanges::default()
        })).collect();
        self.restores.push((cap, marker));
        if let Some(member) = &self.member {
            member.forget_undone(cap);
        }
        self.answers.get_mut().expect("memory answer holds").clear();
        self.reservations.clear();
        self.publish(marker, state, Effects { changes, ..Effects::default() });
        Ok(self.cut())
    }

    /// End writer admission while retaining readable cuts and the obligation to purge inherited copies.
    pub fn seal(&mut self) -> Result<TimedCut> {
        self.require_live()?;
        self.erasures.lock().expect("memory erase ledger").seal(DatabaseId(self.id));
        Ok(self.cut())
    }

    pub fn drop_database(&mut self) {
        let family = Arc::clone(&self.erasures);
        let _family = family.lock().expect("memory erase ledger");
        self.state = Arc::default();
        self.history.clear();
        self.answers.get_mut().expect("memory answer holds").clear();
        self.receipts.clear();
        self.reservations.clear();
        self.retention = retention::Retention::default();
        self.masked_armings.clear();
        self.member = None;
    }

    async fn read_at(
        &self, queries: &[Query], at: u64, scope: &ReaderScope, budget: usize, now: Timestamp, clock: Option<read::WorkClock<'_>>,
    ) -> Result<MemoryRead> {
        use rtdb_typed::count_contributors;

        let held = match queries {
            [query @ Query { shape: Shape::CountContributors(request), .. }] => Some((query, request)),
            _ => None,
        };
        let state = self.retained(at).map_err(|error| {
            if held.is_some() { AnswerReadToken::invalid() } else { error }
        })?;
        let cut = self.timed_cut(at, state);
        let (erased, carries) = {
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            (family.closed_units(id), family.reflect(id, state)?)
        };
        let definitions: BTreeMap<_, _> = state.tables.iter().map(|(name, table)| (name.clone(), table.def.clone())).collect();
        let mut source = source::MemorySections::new(self.id, cut, scope, state, &carries, &erased);
        let erasures = erasure_fingerprint(&erased);
        let mut budget = source::Budget::new(budget);
        let redemption = if let Some((query, request)) = held {
            let observation = self.open_recorded_answer(&request.handle, &request.answer_recipe, &erased)?;
            let mut query = count_contributors::query_at(&observation, query, cut.basis, self.state.incarnation, scope)?;
            let defined = definitions.get(&query.predicate.table).ok_or_else(AnswerReadToken::invalid)?;
            count_contributors::rebind_cursor(&source, defined, scope, erasures, self.state.incarnation, &mut query)?;
            Some(([query], observation, request))
        } else {
            None
        };
        let queries = redemption.as_ref().map_or(queries, |(queries, _, _)| queries.as_slice());
        let mut result = read::answer(
            &mut source, &mut budget, &definitions, queries, cut, scope,
            erasures, self.state.incarnation, clock, &read::ReadWork::default(),
        ).await?;
        if let Some(([query], observation, request)) = &redemption {
            let defined = &definitions[&query.predicate.table];
            let answer = &mut result.answers[0];
            answer.count_contributors = Some(count_contributors::page(
                &source, defined, &mut budget, scope, query, cut, answer, observation, request,
            ).await?);
            let family = self.erasures.lock().expect("memory erase ledger");
            let current = family.closed_units(DatabaseId(self.id));
            observation.erasure().check(|unit| current.contains(unit), |_, _| false)?;
            return Ok(MemoryRead { cut, result, witnesses: vec![None], recorded_answers: vec![None], evidence: CutEvidence::Embedded });
        }
        let witnesses = result.answers.iter().zip(queries).map(|(answer, query)| {
            let Some(footprint) = answer.read_footprint().and_then(|footprint| footprint.derived.clone()) else { return Ok(None) };
            let evidence = WitnessEvidence::new(cut, self.state.incarnation, scope, WitnessSelection::from(&query.predicate), footprint, now);
            let Some(payload) = evidence.encode()? else { return Ok(None) };
            TokenSealer::new(self.id).seal::<DerivedReadToken>(0, &self.key, &payload).map(|sealed| Some(sealed.into_bytes()))
        }).collect::<Result<_>>()?;
        let mut recorded_answers = Vec::with_capacity(queries.len());
        for (answer, query) in result.answers.iter().zip(queries) {
            let Some(answer) = RecordedAnswer::record(&source, &mut budget, &definitions, cut, self.state.incarnation, scope, query, answer).await? else {
                recorded_answers.push(None);
                continue;
            };
            let (handle, body, recipe) = answer.hold()?;
            let sealer = TokenSealer::new(self.id);
            let sealed = sealer.seal::<AnswerReadToken>(0, &self.key, &handle.to_bytes())?.into_bytes();
            let recipe = sealer.seal::<AnswerRecipeToken>(0, &self.key, &recipe)?.into_bytes();
            let erasure = answer.erasure().clone();
            self.answers.lock().expect("memory answer holds").insert(handle, HeldAnswer { body, erasure });
            recorded_answers.push(Some(AnswerObservation { sealed, recipe }));
        }
        Ok(MemoryRead { cut, result, witnesses, recorded_answers, evidence: CutEvidence::Embedded })
    }

    pub async fn read(
        &self, queries: &[Query], at: Option<u64>, scope: &ReaderScope, budget: usize, now: Timestamp,
        clock: Option<read::WorkClock<'_>>,
    ) -> Result<MemoryRead> {
        if at.is_none() && queries.iter().any(|query| matches!(query.shape, Shape::CountContributors(_))) {
            return Err(AnswerReadToken::invalid());
        }
        self.read_at(queries, at.unwrap_or(self.head), scope, budget, now, clock).await
    }

    pub fn submit(&mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp) -> Result<Evidence, Refusal> {
        self.reservations.lapse(time);
        match self.decide_ordered(request, principal, visibility, time, None, &Standing::default())? {
            OrderedDecision::Settled(evidence) => Ok(evidence),
            OrderedDecision::Deferred { until } => Err(Refusal::ReservationDeferred { until }),
        }
    }

    pub fn with_reservation_limits(mut self, limits: reservation::Limits) -> Self {
        self.reservation_limits = Some(limits);
        self
    }

    /// Acquires a turn before the next attempt reads, using the caller's most recent conflict evidence.
    pub fn reserve_after_conflict(
        &mut self, previous: AfterConflict, requirement: Requirement,
        now: Timestamp, deadline: Timestamp,
    ) -> Result<reservation::Grant, reservation::Refusal> {
        if self.member.is_none() { return Err(reservation::Refusal::InvalidTicket); }
        let limits = self.reservation_limits.ok_or(reservation::Refusal::Disabled)?;
        let footprint = previous.footprint()?;
        if footprint.iter().any(|entry| {
            let predicate = entry.predicate();
            self.state.tables.get(&predicate.table).is_none_or(|table| predicate.check_read(&table.def.def).is_err())
        }) {
            return Err(reservation::Refusal::InvalidFootprint);
        }
        self.reservations.reserve(self.id, self.state.incarnation, previous, requirement, now, deadline, limits)
    }

    fn reservation_footprint(&self, submit: &Submit, scope: &ReaderScope) -> Result<Vec<reservation::Footprint>, reservation::Refusal> {
        use reservation::{Footprint, Refusal::InvalidFootprint};
        let invalid = |_| InvalidFootprint;
        if submit.guards.len() > rtdb_typed::submit::SUBMIT_ENVELOPE.max_guards as usize {
            return Err(InvalidFootprint);
        }
        submit.guards.iter().map(|guard| match guard {
            Guard::Unchanged { predicate, .. } | Guard::Absent { predicate } => {
                if let Some(resolved) = predicate.literal_union() { return Ok(Footprint::Predicate(resolved)); }
                if predicate.has_membership() { return Err(InvalidFootprint); }
                Ok(Footprint::Predicate(predicate.clone()))
            }
            Guard::Witnessed { sealed } => {
                let witness = self.open_witness(sealed).map_err(invalid)?;
                witness.check_context(self.id, self.state.incarnation, scope).map_err(invalid)?;
                self.retained(witness.cut().basis.position()).map_err(invalid)?;
                Ok(Footprint::Signed { predicate: witness.selection().predicate(), dependency: witness.footprint().clone() })
            }
            Guard::Answer { sealed, recipe } => {
                let erased = self.erasures.lock().expect("memory erase ledger").closed_units(DatabaseId(self.id));
                let answer = self.open_recorded_answer(sealed, recipe, &erased).map_err(invalid)?;
                let witness = answer.witness();
                witness.check_context(self.id, self.state.incarnation, scope).map_err(invalid)?;
                self.retained(witness.cut().basis.position()).map_err(invalid)?;
                Ok(Footprint::Signed { predicate: answer.query().predicate.clone(), dependency: witness.footprint().clone() })
            }
        }).collect()
    }

    /// A deferred decision has no effects. The owner may order it again after the earlier turn ends or lapses.
    pub fn submit_ordered(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp,
        order: &reservation::Order<'_>,
    ) -> SubmitOrder {
        if self.receipts.contains_key(&(principal, request.retry_key.clone())) {
            return match self.submit(request, principal, visibility, time) {
                Ok(evidence) => SubmitOrder::Settled(evidence),
                Err(refusal) => SubmitOrder::Refused(refusal),
            };
        }
        let turn = match self.reservations.admit(self.id, principal, order.attempt, time) {
            Ok(turn) => turn,
            Err(refusal) => return SubmitOrder::ReservationRefused(refusal),
        };
        match self.decide_ordered(request, principal, visibility, time, turn, &order.standing) {
            Ok(OrderedDecision::Settled(evidence)) => {
                self.reservations.finish(turn);
                SubmitOrder::Settled(evidence)
            }
            Ok(OrderedDecision::Deferred { until }) => SubmitOrder::Deferred { until },
            Err(refusal @ Refusal::AssertFailed { .. }) => SubmitOrder::Conflict {
                refusal, previous: {
                    self.reservations.finish(turn);
                    AfterConflict::new(
                        self.id, principal, self.state.incarnation,
                        self.reservation_footprint(request, visibility.read_scope()),
                    )
                },
            },
            Err(refusal) => {
                self.reservations.finish(turn);
                SubmitOrder::Refused(refusal)
            }
        }
    }

    fn decide_ordered(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp,
        turn: Option<u64>, standing: &Standing,
    ) -> Result<OrderedDecision, Refusal> {
        if self.member.is_none() { return Err(Refusal::EvidenceUnavailable); }
        let normalized = request.all_guards().filter_map(Guard::predicate).any(Predicate::has_membership).then(|| {
            let mut request = request.clone();
            request.resolve_literal_unions();
            request
        });
        let request = normalized.as_ref().unwrap_or(request);
        let family = Arc::clone(&self.erasures);
        let mut family = family.lock().expect("memory erase ledger");
        let id = DatabaseId(self.id);
        if !family.open(id) { return Err(Refusal::EvidenceUnavailable); }
        let erased = family.closed_units(id);
        let reflected = family.reflect(id, &self.state).map_err(|_| Refusal::EvidenceUnavailable)?;
        let clearance = self.state.reflected_clearance(&erased, family.erase_epoch()).map_err(|_| Refusal::EvidenceUnavailable)?;
        let view = PredecessorView::new(self, &reflected, &clearance, request, &erased, &family, visibility.read_scope());
        let resolution = SubmitJudge::judge_at(&view, visibility, principal, request, time, fingerprint, |previous| {
            if let Some(previous) = previous && time.0 <= previous {
                return Err(Refusal::NotAfterPredecessor { predecessor: Timestamp(previous) });
            }
            Ok(time)
        })?;
        let reaction_edits = request.has_reaction_edits();
        if reaction_edits && !matches!(&resolution, Resolution::Replay(_)) {
            require_read_scope(Some(visibility.read_scope())).map_err(|error| Refusal::Reaction(Box::new(error)))?;
        }
        let prepared = match resolution {
            Resolution::Replay(recorded) => return Ok(OrderedDecision::Settled(recorded.into())),
            Resolution::Validated { head, branch } => return Ok(OrderedDecision::Settled(Evidence::Validated { head, branch })),
            Resolution::Append(prepared) => prepared,
        };
        let position = prepared.position().0;
        let mut state = self.state.as_ref().clone();
        state.clearance = clearance;
        state.clearance_erase_epoch = family.erase_epoch();
        if let Cow::Owned(carries) = reflected {
            state.carries = Arc::new(carries);
        }
        state.time = Some(prepared.time());
        let mut effects = Effects::default();
        let head = self.head_at(position, state.time);
        let evidence = state.apply(self.id, request, &prepared, head, &erased, &mut effects)?;
        let check = self.reservations.check(turn, standing);
        let mut occupied = BTreeSet::new();
        for probe in check.occupancy_probes(&effects.delta) {
            if self.state.retains_occupancy(probe, self.head, &erased).map_err(|_| Refusal::EvidenceUnavailable)? {
                occupied.insert(probe);
            }
        }
        if let Some(until) = check.defer_with_occupancy(&effects.changes, &effects.delta, &occupied) {
            return Ok(OrderedDecision::Deferred { until });
        }
        if let Evidence::Applied { branch, .. } = &evidence {
            let ops = request.selected_ops(*branch).expect("a judged branch was submitted");
            state.generation_floors.join(&rtdb_typed::generation_floor::GenerationFloors::of_arm(ops));
        }
        if (reaction_edits || !state.reactions.is_empty())
            && let BatchOutcome::Writes { branch, writes, .. } = prepared.outcome()
        {
            let selected = reaction_edits.then(|| (principal, request.selected_ops(*branch).expect("a judged branch was submitted")));
            state.apply_reactions(prepared.position(), selected, writes, &self.row_iids)
                .map_err(|error| Refusal::Reaction(Box::new(error)))?;
        }
        let erasing = if let Evidence::Applied { branch, erasures, .. } = &evidence && !erasures.is_empty() {
            self.reflect_history(&family).map_err(|_| Refusal::EvidenceUnavailable)?;
            let selected = request.selected_ops(*branch).expect("a judged branch was submitted");
            for operation in selected {
                if let Mutation::Erase(erase) = operation {
                    effects.closed.extend(erase.units.iter().map(|unit| UnitDigest::of(unit)));
                }
            }
            self.masked_armings.extend(self.state.erased_armings(&effects.closed));
            family.record(self.timed_cut(position, &state), erasures, std::mem::take(&mut effects.closed), effects.held,
                std::mem::take(&mut effects.kept_totals), rtdb_typed::generation_floor::purged_generations(selected));
            true
        } else {
            false
        };
        if let Some(recorded) = evidence.recorded(head) {
            self.receipts.insert((principal, request.retry_key.clone()), RetainedReceipt::Comparable { fingerprint: *prepared.fingerprint(), recorded });
        }
        self.publish(position, state, effects);
        if erasing { self.settle_issued(&mut family, Version(position), time); }
        Ok(OrderedDecision::Settled(evidence))
    }

    fn next_cut(&self, time: Timestamp) -> Result<u64> {
        self.head.checked_add(1).filter(|_| self.state.time.is_none_or(|last| time > last)).ok_or_else(|| {
            let kind = Kind::Incorrect(IncorrectKind::Invalid);
            Anomaly::from_code(kind.code(), "The new memory cut must advance both position and time")
        })
    }

    fn publish_control(&mut self, position: u64, time: Timestamp) {
        let mut state = self.state.as_ref().clone();
        state.time = Some(time);
        self.publish(position, state, Effects::default());
    }

    fn publish(&mut self, position: u64, state: State, effects: Effects) {
        let Effects { delta, expiry_transfers, changes, mut feed, .. } = effects;
        feed.sort_by(|left, right| {
            let (left, right) = (&left.change, &right.change);
            (&left.table, &left.place, &left.id).cmp(&(&right.table, &right.place, &right.id))
        });
        self.head = position;
        self.state = Arc::new(state);
        self.history.insert(position, Entry { state: Arc::clone(&self.state), delta, expiry_transfers, changes, feed });
        self.remember_cut(position);
    }

    fn remember_cut(&self, position: u64) {
        if let Some(member) = &self.member {
            member.remember(position, &self.history[&position].state);
        }
    }

    /// Selected images after the exclusive cursor, bounded even inside one commit.
    pub fn changes(
        &self, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits, selection: &Selection, scope: &ReaderScope,
    ) -> Result<Changes> {
        let normalized = if selection.filter.as_ref().is_some_and(rtdb_typed::filter::Filter::contains_place_set) {
            Some(selection.literal_union().ok_or_else(|| Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE,
                "An indexed place set is followed through a witnessed interest"))?)
        } else { None };
        let selection = normalized.as_ref().unwrap_or(selection);
        self.change_page(cursor, through, limits, Some(selection), ValidSelect::All, scope)
    }

    /// The latest whole-row updates in the covered interval, under the ordinary change feed's authority and mask.
    pub fn latest_rows(
        &self, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits, rows: &PlaceFamilyRows, scope: &ReaderScope,
    ) -> Result<Changes> {
        let selection = rows.selection();
        if self.state.tables.get(&selection.table).is_some_and(|table| table.def.def.valid_time) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A latest-rows interest requires a table without valid time"));
        }
        let mut page = self.changes(cursor, through, limits, selection, scope)?;
        if let Changes::Page { groups, .. } = &mut page {
            retain_latest_rows(groups, |event| event.change.coalescing_key());
        }
        Ok(page)
    }

    fn change_page(
        &self, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits,
        selection: Option<&Selection>, valid: ValidSelect, scope: &ReaderScope,
    ) -> Result<Changes> {
        self.require_live()?;
        let after = cursor.version().0;
        if after < self.retention.floor || after > self.head {
            self.retained(after)?;
        }
        let invalid = || Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid change page bound");
        let upper = through.unwrap_or(self.head);
        if upper > self.head || upper < after {
            return Err(invalid());
        }
        let upper = upper.min(after.saturating_add(CHANGE_WINDOW));
        let through = match feed_window(after, upper, self.restores.iter().rev(), |&&(cap, at)| (cap, at)) {
            FeedWindow::Restored(&(cap, _)) if cap == after && cursor.ordinal().is_some() => cap,
            FeedWindow::Restored(&(cap, at)) => {
                let cap_time = self.history.get(&cap).and_then(|entry| entry.state.time);
                return Ok(Changes::Restored { cap: Version(cap), at: Version(at), cap_time });
            }
            FeedWindow::Through(through) => through,
        };
        let start = match cursor.ordinal() {
            Some(ordinal) => {
                if self.history.get(&after).is_none_or(|entry| ordinal.get() > entry.feed.len() as u64) {
                    return Err(invalid());
                }
                Included(after)
            }
            None => Excluded(after),
        };
        let Some(selection) = selection else {
            return Ok(Changes::Page { through: self.timed_cut(through, &self.history[&through].state),
                cursor: ChangeCursor::Commit(Version(through)), groups: Vec::new() });
        };
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(DatabaseId(self.id));
        let group_limit = group_limit(limits.groups);
        let event_limit = limits.event_limit();
        let byte_limit = limits.byte_limit();
        let mut groups: Vec<ChangeGroup<ReceiptedChange>> = Vec::new();
        let mut event_count = 0;
        let mut bytes = 0usize;
        let mut next = ChangeCursor::Commit(Version(through));
        'window: for (&at, entry) in self.history.range((start, Included(through))) {
            if entry.feed.is_empty() { continue; }
            let time = entry.state.time.expect("a logged change has a system time");
            let skip = if at == after { cursor.ordinal().map_or(0, |ordinal| ordinal.get() as usize) } else { 0 };
            for (index, stored) in entry.feed.iter().enumerate().skip(skip) {
                let Some(change) = stored.select(selection, valid, scope, &erased, time) else { continue };
                let charge = change_bytes(&change);
                let new_group = groups.last().is_none_or(|group| group.at.0 != at);
                if event_count >= event_limit
                    || bytes.saturating_add(charge) > byte_limit
                    || (new_group && groups.len() >= group_limit)
                {
                    let Some(last) = groups.last() else {
                        return Err(Anomaly::overloaded(Overload::ChangeFeedBytes, "A change exceeds the requested page byte limit"));
                    };
                    next = if new_group {
                        ChangeCursor::Commit(last.at)
                    } else {
                        last.events.last().expect("a group holds an event").receipt.cursor()
                    };
                    break 'window;
                }
                if new_group {
                    groups.push(ChangeGroup { at: Version(at), events: Vec::new() });
                }
                let ordinal = NonZeroU64::new(index as u64 + 1).expect("one-based event ordinal");
                let receipt = ChangeReceipt { commit: Cut::new(self.id, at), ordinal };
                groups.last_mut().expect("current group").events.push(ReceiptedChange { receipt, change });
                event_count += 1;
                bytes += charge;
            }
        }
        let through = next.version().0;
        Ok(Changes::Page { through: self.timed_cut(through, &self.history[&through].state), cursor: next, groups })
    }

    /// One bounded page of the live expiry index at a retained cut, ordered by expiry, table and storage key.
    /// Keep the cut and inclusive witnessed cutoff fixed when continuing after the last returned entry.
    pub fn expired_keys(&self, at: u64, through: Timestamp, after: Option<&ExpiryEntry>) -> Result<Vec<ExpiryEntry>> {
        use std::ops::Bound::{Excluded, Unbounded};

        let state = self.retained(at)?;
        let from = after.map_or(Unbounded, |entry| Excluded((entry.expires, entry.table.clone(), entry.key.clone())));
        Ok(state.expiries.range((from, Unbounded))
            .take_while(|(expires, _, _)| !rtdb_typed::model::expiry_live_at(Some(*expires), through.0))
            .take(SWEEP_PAGE_SIZE)
            .map(|(expires, table, key)| ExpiryEntry { table: table.clone(), key: key.clone(), expires: *expires })
            .collect())
    }

    pub fn register_witness(&self, sealed: &[u8], scope: &ReaderScope) -> Result<RegisteredWitness> {
        self.admit_witness_interest(WitnessInterest::new(self.open_witness(sealed)?, None, false), scope)
    }

    pub fn register_positioned_witness(&self, sealed: &[u8], scope: &ReaderScope) -> Result<RegisteredWitness> {
        self.admit_witness_interest(WitnessInterest::new(self.open_witness(sealed)?, None, true), scope)
    }

    pub async fn register_indexed_interest(
        &self, selection: IndexedSelection, cursor: ChangeCursor, scope: &ReaderScope, budget: usize, now: Timestamp,
    ) -> Result<RegisteredWitness> {
        let at = cursor.version().0.checked_sub(u64::from(cursor.ordinal().is_some())).ok_or_else(DerivedReadToken::invalid)?;
        let state = self.retained(at)?;
        let cut = self.timed_cut(at, state);
        let id = DatabaseId(self.id);
        let (erased, carries) = {
            let family = self.erasures.lock().expect("memory erase ledger");
            (family.closed_units(id), family.reflect(id, state)?)
        };
        let definitions = state.tables.iter().map(|(name, table)| (name.clone(), table.def.clone())).collect();
        let source = source::MemorySections::new(self.id, cut, scope, state, &carries, &erased);
        let mut budget = source::Budget::new(budget);
        let interest = selection.capture(&source, &definitions, cut, self.state.incarnation, scope, now, true, &mut budget).await?;
        self.admit_witness_interest(interest, scope)
    }

    pub fn register_held_witness(
        &self, sealed: &[u8], recipe: Option<&[u8]>, scope: &ReaderScope, positioned: bool,
    ) -> Result<RegisteredWitness> {
        let sealer = TokenSealer::new(self.id);
        let address = sealer.open::<AnswerReadToken>(0, &self.key, sealed)?;
        let handle = AnswerHandle::from_bytes(&address)?;
        let recipe = recipe.map(|recipe| sealer.open::<AnswerRecipeToken>(0, &self.key, recipe)).transpose()?;
        let ledger = self.erasures.lock().expect("memory erase ledger");
        let erased = ledger.closed_units(DatabaseId(self.id));
        let answers = self.answers.lock().expect("memory answer holds");
        let held = answers.get(&handle).ok_or_else(AnswerReadToken::invalid)?;
        let check_erasure = |erasure: &AnswerErasure| erasure.check(|unit| erased.contains(unit), |_, _| false);
        let (witness, filter) = RecordedAnswer::open_live_witness(
            handle.position, &held.body, recipe.as_ref().map(|recipe| recipe.as_slice()), check_erasure,
        )?;
        self.admit_witness_interest(WitnessInterest::new(witness, filter, positioned), scope)
    }

    fn admit_witness_interest(&self, interest: WitnessInterest, scope: &ReaderScope) -> Result<RegisteredWitness> {
        let footprint = interest.evidence.footprint();
        if footprint.place_census_premise().is_some() || footprint.place_census_range_premise().is_some() {
            return Err(DerivedReadToken::invalid());
        }
        interest.evidence.check_context(self.id, self.state.incarnation, scope)?;
        self.retained(interest.evidence.cut().basis.position()).map_err(|_| DerivedReadToken::invalid())?;
        Ok(RegisteredWitness(interest))
    }

    fn open_recorded_answer(&self, sealed: &[u8], recipe: &[u8], erased: &BTreeSet<UnitDigest>) -> Result<RecordedAnswer> {
        let sealer = TokenSealer::new(self.id);
        let address = sealer.open::<AnswerReadToken>(0, &self.key, sealed)?;
        let handle = AnswerHandle::from_bytes(&address)?;
        let recipe = sealer.open::<AnswerRecipeToken>(0, &self.key, recipe)?;
        self.retained(handle.position).map_err(|_| AnswerReadToken::invalid())?;
        let answers = self.answers.lock().expect("memory answer holds");
        let held = answers.get(&handle).ok_or_else(AnswerReadToken::invalid)?;
        held.erasure.check(|unit| erased.contains(unit), |_, _| false)?;
        RecordedAnswer::open_held(handle, &held.body, &recipe)
    }

    /// Evaluate an existing registration using the same ordered footprint matcher as the durable feed.
    pub fn witness_changes(&self, registration: &RegisteredWitness, scope: &ReaderScope, now: Timestamp) -> Result<Option<Version>> {
        let witness = &registration.0.evidence;
        witness.check_context(self.id, self.state.incarnation, scope)?;
        self.match_witness(witness, Use::Live, scope, now, false)
    }

    pub fn positioned_witness_changes(
        &self, registration: &RegisteredWitness, cursor: ChangeCursor, limits: ChangeLimits, scope: &ReaderScope, now: Timestamp,
    ) -> Result<WitnessChanges> {
        let invalidated = self.witness_changes(registration, scope, now)?;
        let interest = &registration.0;
        if let Some(at) = invalidated
            && interest.drained(cursor.version().0, cursor.ordinal().is_some(), at.0)
        {
            return Ok(WitnessChanges::Invalidated(at));
        }
        let page = self.change_page(cursor, invalidated.map(|at| at.0), limits,
            interest.rows(), interest.evidence.selection().valid, scope)?;
        Ok(WitnessChanges::Page(page))
    }

    fn open_witness(&self, sealed: &[u8]) -> Result<WitnessEvidence<WitnessSelection, SummaryWitness>> {
        let payload = TokenSealer::new(self.id).open::<DerivedReadToken>(0, &self.key, sealed)?;
        WitnessEvidence::decode(&payload)
    }

    fn match_witness(
        &self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, use_as: Use, scope: &ReaderScope, now: Timestamp,
        aggregate_page: bool,
    ) -> Result<Option<Version>> {
        let since = witness.cut().basis.position();
        let basis = self.retained(since).map_err(|_| DerivedReadToken::invalid())?;
        let mut matcher = witness.footprint().matcher(use_as);
        let selection = witness.selection();
        let predicate = selection.predicate();
        let membership_tables: BTreeMap<_, _> = witness.footprint().memberships().filter_map(|index| {
            let table = TableName::new(&index.section.table.schema, &index.section.table.table)?;
            Some((&index.section, table))
        }).collect();
        let time = witness.footprint().total_time();
        let row_scope = witness.footprint().row_scope();
        let valid = if aggregate_page || time.is_some_and(|time| time.frame.moving_valid_time) { ValidSelect::All } else { selection.valid };
        let mut clock = if use_as == Use::Live { self.summary_clock(witness, basis, scope) } else { None };
        let captured_liveness = time.filter(|_| clock.is_none()).map(|time| time.frame.live_at);
        for (&at, entry) in self.history.range((std::ops::Bound::Excluded(since), std::ops::Bound::Included(self.head))) {
            let changed = entry.changes.get(&selection.table);
            let new_place = membership_tables.is_empty() && !selection.families.is_empty() && changed.is_some_and(|change| change.images.iter().any(|(_, row)|
                predicate.admits_place(&row.place) && !witness.footprint().covers_place(&row.place)));
            let table = entry.state.tables.get(&selection.table);
            let label = table.and_then(|table| table.visibility.as_ref());
            let access = scope.for_table(label.is_some());
            let place_changed = changed.is_some_and(|change| {
                change.images.iter().any(|(_, row)| {
                    let selected = row_scope.map_or_else(
                        || witness.footprint().is_place_selection() && predicate.admits_place(&row.place),
                        |(places, _)| places.contains(&row.place),
                    );
                    selected && predicate.valid.admits(&row.valid)
                        && access.admits(label.and_then(|label| row.visibility_label(&label.column)))
                })
            });
            let membership_replaced = membership_tables.values().filter_map(|table| entry.changes.get(table))
                .any(|change| change.wholesale.is_some());
            let invalidated = place_changed || new_place || membership_replaced || changed.is_some_and(|change| change.wholesale.is_some());
            let admitted = |section: &SectionKey, signed: &rtdb_index::section::SignedEntry| {
                let (table, valid, live_at) = if let Some(registry) = membership_tables.get(section) {
                    (entry.state.tables.get(registry), ValidSelect::All, None)
                } else {
                    (table, valid, captured_liveness)
                };
                let label = table.and_then(|table| table.visibility.as_ref());
                let access = scope.for_table(label.is_some());
                table.into_iter().flat_map(|table| table.rows.values().flatten())
                    .find(|version| version.version == signed.version)
                    .and_then(|event| event.row.as_ref())
                    .is_some_and(|row| valid.admits(&row.valid) && live_at.is_none_or(|time| row.live_at(time.0))
                        && access.admits(label.and_then(|label| row.visibility_label(&label.column))))
            };
            let matched = if let Some(clock) = &mut clock {
                let mut writes = entry.delta.clone();
                for (section, entries) in &mut writes {
                    use rtdb_index::section::Sign;
                    entries.retain(|entry| admitted(section, entry));
                    let transfers: Vec<_> = entries.iter().filter(|write| write.sign == Sign::Minus
                        && entry.expiry_transfers.contains(&(section.clone(), write.version)))
                        .cloned().map(|mut write| { write.sign = Sign::Plus; write }).collect();
                    entries.extend(transfers);
                }
                let writes = witness.footprint().with_kept_counts(&writes, selection.valid.section_window(), |section, place, time, _| {
                    if !rtdb_index::total::admits_carry(access, label.is_some_and(|label| label.column == rtdb_typed::model::PLACE), place) { return None; }
                    entry.state.carries.kept_counts.get(&(section.clone(), place.to_vec(), time)).copied()
                })?.into_owned();
                clock.commit(self.timed_cut(at, &entry.state).system_time, writes, invalidated, &mut matcher)
            } else {
                matcher.commit(&entry.delta, invalidated, admitted, |_| true)
            };
            if matched == Effect::Recheck {
                return Ok(Some(Version(at)));
            }
        }
        if let Some(clock) = &mut clock {
            let grouped_admission = time.filter(|time| time.frame.moving_valid_time)
                .and_then(|time| time.recheck_at).is_some_and(|at| at <= now)
                && basis.tables.get(&selection.table).is_some_and(|table| {
                    maintained_keys(&table.def, table.generation, witness.cut().system_time.0).any(|(_, projection, _, key)| {
                        witness.footprint().summary_section() == Some(&key)
                            && rtdb_typed::index_projection::groups_kept_erasures(&projection)
                    })
                });
            return Ok((clock.advance(now, &mut matcher) == Effect::Recheck || grouped_admission).then_some(Version(self.head)));
        }
        let boundary = time.and_then(|time| time.recheck_at).or_else(|| row_scope.and_then(|(_, expiry)| expiry));
        Ok(boundary.filter(|&boundary| boundary <= now).map(|_| Version(self.head)))
    }

    fn summary_clock(&self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, basis: &State, scope: &ReaderScope) -> Option<SummaryClock> {
        let footprint = witness.footprint();
        let section = footprint.summary_section()?;
        let selection = witness.selection();
        let table = basis.tables.get(&selection.table)?;
        let target = index_targets(&table.def, table.generation, witness.cut().system_time.0).find(|target| target.key == *section)?;
        let access = scope.for_table(table.visibility.is_some());
        let label = table.visibility.as_ref().map(|label| label.column.as_str());
        let cut = witness.cut();
        let time = footprint.total_time();
        let start = time.map_or(cut.system_time, |time| time.frame.live_at);
        let moving = time.is_some_and(|time| time.frame.moving_valid_time);
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(DatabaseId(self.id));
        let mut slices = Vec::new();
        let keys: BTreeSet<_> = if moving {
            footprint.summary_places().flat_map(|place| {
                let (from, to) = rtdb_typed::seek::place_rows(&place);
                table.rows.range(from..to).map(|(key, _)| key)
            }).collect()
        } else {
            basis.expiries.iter().filter_map(|(expiry, table, key)| {
                (*expiry > start.0 && table == &selection.table).then_some(key)
            }).collect()
        };
        for key in keys {
            let Some(events) = table.rows.get(key) else { continue; };
            for (row, event) in table.visible(events, |event| event.erased(&erased)) {
                if row.live_at(start.0) && access.admits(label.and_then(|column| row.visibility_label(column))) {
                    rtdb_typed::index_projection::summary_slice(&target, row, event.version, cut, &mut slices);
                }
            }
        }
        if moving {
            let places: BTreeSet<_> = footprint.summary_places().collect();
            for place in places.into_iter().filter(|place| rtdb_index::total::admits_carry(access, label == Some(rtdb_typed::model::PLACE), place)) {
                let lo = (section.clone(), place.clone(), Timestamp::MIN);
                let hi = (section.clone(), place.clone(), cut.system_time);
                for ((_, _, time), count) in basis.carries.kept_counts.range(lo..=hi) {
                    slices.extend(footprint.kept_summary_entries(&place, cut.basis.version(), *time, *count));
                }
            }
        }
        footprint.summary_clock(cut, selection.valid.section_window(), slices)
    }
}

fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    let encoded = bincode::serialize(submit).map_err(|_| Refusal::EvidenceUnavailable)?;
    Ok(Sha256::new_with_prefix(b"rtdb.memory/typed-submit/v1\0").chain_update(encoded).finalize().into())
}

fn span(valid: ValidTime) -> (i64, i64) { (valid.from, valid.to.unwrap_or(i64::MAX)) }

impl Event {
    fn erased(&self, erased: &BTreeSet<UnitDigest>) -> bool {
        self.row.as_ref().is_some_and(|row| row_erased(row, erased))
    }

    fn origin(&self, database: [u8; 16]) -> AdapterOrigin {
        AdapterOrigin::Committed { database: (self.owner != database).then_some(self.owner), position: self.at }
    }

    fn image(&self, def: &Defined) -> Option<Image> {
        let mut row = self.stored_row(def)?;
        if let Ok(written) = i64::try_from(self.at) {
            row.columns.insert(rtdb_typed::model::WRITTEN_COLUMN.to_owned(), Value::Int64(written));
        }
        Some(Image { row, version: self.version })
    }

    fn stored_row(&self, def: &Defined) -> Option<Row> {
        let mut row = self.row.clone()?;
        if def.def.reads_written() && let Ok(written) = i64::try_from(self.at) {
            row.columns.insert(rtdb_typed::model::WRITTEN_COLUMN.to_owned(), Value::Int64(written));
        }
        for column in &def.def.columns {
            if def.predates(&column.name, Some(self.at)) && let Some(backfill) = &column.backfill {
                row.columns.entry(column.name.clone()).or_insert_with(|| backfill.clone());
            }
        }
        Some(row)
    }
}

fn change_bytes(change: &RowChange) -> usize {
    let address = change.table.schema.len().saturating_add(change.table.name.len())
        .saturating_add(change.place.len()).saturating_add(change.id.len());
    let mut bytes = change.before.iter().fold(48usize.saturating_add(address), |bytes, row| {
        bytes.saturating_add(row.charged_bytes())
    });
    if let ChangeAction::Put(after) = &change.action {
        bytes = bytes.saturating_add(after.charged_bytes());
    }
    bytes
}

impl StoredChange {
    fn select(&self, selection: &Selection, valid: ValidSelect, scope: &ReaderScope, erased: &BTreeSet<UnitDigest>, time: Timestamp) -> Option<RowChange> {
        let visibility = self.visibility.as_ref();
        let access = scope.for_table(visibility.is_some());
        let admitted = |row: &Row| access.admits(visibility.and_then(|label| row.visibility_label(&label.column)));
        let mut change = self.change.clone();
        Self::mask(&mut change, erased);
        let visible = match &change.action {
            ChangeAction::Put(row) => admitted(row),
            ChangeAction::Delete | ChangeAction::Erased => access == RowAccess::All
                || visibility.is_some_and(|label| label.column == rtdb_typed::model::PLACE && access.admits(Some(&change.place)))
                || change.before.iter().any(admitted),
            ChangeAction::Touched | ChangeAction::Schema => access == RowAccess::All,
        };
        change.before.retain(admitted);
        change.select_valid(selection, valid, visible, time.0)
    }

    fn mask(change: &mut RowChange, erased: &BTreeSet<UnitDigest>) {
        if matches!(&change.action, ChangeAction::Put(row) if row_erased(row, erased)) {
            change.action = ChangeAction::Erased;
            change.before.clear();
        } else {
            change.before.retain(|row| !row_erased(row, erased));
        }
    }
}

fn row_erased(row: &Row, erased: &BTreeSet<UnitDigest>) -> bool {
    row.units.iter().any(|unit| erased.contains(&UnitDigest::of(unit)))
}

impl Table {
    fn coverage(&self, identity: &[u8; 32], time: i64) -> SectionCoverage {
        let has_rows = !self.rows.is_empty();
        let maintained = maintained_keys(&self.def, self.generation, time).any(|(.., key)| key.identity == *identity);
        SectionCoverage { held: u64::from(has_rows && maintained), missing: u64::from(has_rows && !maintained), owners: 1 }
    }

    fn selected_events(&self, predicate: &Predicate) -> Vec<&[Event]> {
        if predicate.every_place() {
            return self.rows.values().map(Vec::as_slice).collect();
        }
        let places = if predicate.has_membership() || !predicate.families.is_empty() {
            self.rows.keys().filter_map(|key| rtdb_value::place::split_key(key).map(|(place, _)| place))
                .filter(|place| predicate.admits_place(place)).collect::<BTreeSet<_>>()
        } else {
            predicate.places.iter().map(Vec::as_slice).collect()
        };
        let mut selected = BTreeMap::new();
        for place in places {
            let (lo, hi) = rtdb_typed::seek::place_rows(place);
            selected.extend(self.rows.range(lo..).take_while(|(key, _)| hi.is_empty() || key.as_slice() < hi.as_slice()));
        }
        selected.into_values().map(Vec::as_slice).collect()
    }

    fn images<'e>(&self, events: &'e [Event], replaced: ValidTime, hidden: impl Fn(&Event) -> bool) -> Vec<(Row, &'e Event)> {
        let edits = events.iter().rev().map(|event| {
            (event.valid, (!hidden(event)).then(|| event.stored_row(&self.def)).flatten().map(|row| (row, event)))
        });
        prior_images(edits, replaced).into_iter().map(|(valid, (mut row, event))| {
            row.valid = valid;
            (row, event)
        }).collect()
    }

    fn visible<'e>(&self, events: &'e [Event], hidden: impl Fn(&Event) -> bool) -> Vec<(Row, &'e Event)> {
        self.images(events, ValidTime::ALWAYS, hidden)
    }

    fn append(
        &mut self, key: Vec<u8>, event: Event, erased: &BTreeSet<UnitDigest>, stamp: (u64, i64), delta: &mut IndexDelta,
    ) {
        let previous = self.rows.get(&key).map_or(&[][..], Vec::as_slice);
        let mut held = self.visible(previous, |event| event.erased(erased)).into_iter().map(|(row, event)| Asserted {
            remaining: vec![span(row.valid)], image: event.image(&self.def).expect("an asserted image is a put"),
        }).collect();
        let targets = index_targets(&self.def, self.generation, stamp.1).collect::<Vec<_>>();
        let image = event.image(&self.def);
        derive_event(&mut held, span(event.valid), image, Some(stamp), &targets, delta);
        if let Some(row) = &event.row {
            let table = &self.def.def.table;
            let units = &row.units;
            self.unit_keys.extend(units.iter().map(|unit| rtdb_typed::seek::units_key(unit, &key)));
            let posting = rtdb_index::occupancy::posting(&row.place, event.version, event.at, units.iter().map(|unit| UnitDigest::of(unit)));
            delta.entry(rtdb_index::occupancy::key(table.table_ref())).or_default().push(posting);
        }
        self.rows.entry(key).or_default().push(event);
    }
}

impl CarryBook {
    fn grouped_carries_at(
        &self, key: &SectionKey, prefix: &[u8], through: Timestamp, valid_until: Timestamp, width: usize,
    ) -> Result<(rtdb_index::section::WideSummary, Option<Timestamp>)> {
        let start = (key.clone(), prefix.to_vec(), Timestamp::MIN);
        let mut total = rtdb_index::section::WideSummary::zero(width);
        let mut next = None;
        for ((_, _, at), summary) in self.grouped.range(start..)
            .take_while(|((held, group, _), _)| held == key && group.starts_with(prefix))
            .filter(|((_, _, at), _)| *at <= through)
        {
            if *at < valid_until {
                total = total.add_expiry(summary)?;
            } else {
                next = next.into_iter().chain([*at]).min();
            }
        }
        Ok((total, next))
    }

    fn admit_group(&mut self, section: SectionKey, group: &KeptGroup, time: Timestamp) -> Result<()> {
        let added = rtdb_index::section::Summary { rows: 1, length: 0, sums: group.sums().to_vec() }.widen();
        let held = self.grouped.entry((section, group.key().to_vec(), time))
            .or_insert_with(|| rtdb_index::section::WideSummary::zero(group.sums().len()));
        *held = held.add_expiry(&added)?;
        Ok(())
    }

    fn admit(
        &mut self, section: SectionKey, place: &[u8], version: VersionId, group: Option<&KeptGroup>, time: Timestamp,
    ) -> Result<bool> {
        let digest = Sha256::new_with_prefix(b"rtdb.memory/kept-event/v1\0").chain_update(version.iid)
            .chain_update(version.system_from.to_be_bytes()).chain_update(version.version.to_be_bytes()).chain_update(version.ordinal.to_be_bytes()).finalize().into();
        let event = (section.clone(), place.to_vec(), digest);
        if self.settled.contains_key(&event) { return Ok(false); }
        if let Some(group) = group {
            self.admit_group(section, group, time)?;
        } else {
            let held = self.kept_counts.entry((section, place.to_vec(), time)).or_default();
            *held = rtdb_index::total::add_kept(*held, 1)?;
        }
        self.settled.insert(event, time);
        Ok(true)
    }

    fn inherit(&mut self, filter: &ForkFilter) {
        // A payload-free carry has a place and projection, and has no row id to apply a narrower selection to.
        let carries_place = |section: &SectionKey, place: &[u8]| filter.entries().iter().any(|entry| {
            entry.table == section.table && entry.ids.is_none() && entry.selector.admits(place)
        });
        self.kept_counts.retain(|(section, place, _), _| carries_place(section, place));
        self.settled.retain(|(section, place, _), _| carries_place(section, place));
        self.grouped.retain(|(section, group, _), _| {
            rtdb_value::index_key::split_ordered_place(group).is_some_and(|(place, _)| carries_place(section, &place))
        });
    }

    fn cap(&mut self, through: Timestamp) {
        self.kept_counts.retain(|(_, _, at), _| *at <= through);
        self.grouped.retain(|(_, _, at), _| *at <= through);
        self.settled.retain(|_, at| *at <= through);
    }

}

impl State {
    fn reflected_clearance(&self, erased: &BTreeSet<UnitDigest>, epoch: usize) -> Result<ClearanceIndex> {
        let mut clearance = self.clearance.clone();
        if self.clearance_erase_epoch != epoch {
            for unit in erased { clearance.close_unit(&unit.0)?; }
        }
        Ok(clearance)
    }

    fn inherit(&mut self, filter: &ForkFilter) -> Result<()> {
        for (name, table) in &mut self.tables {
            let table_ref = name.table_ref();
            table.rows.retain(|key, _| filter.contains(&table_ref, key));
            table.unit_keys.retain(|entry| rtdb_typed::seek::unit_row(entry).is_some_and(|key| filter.contains(&table_ref, &key)));
        }
        let versions: BTreeSet<_> = self.events().map(|event| event.version).collect();
        self.sections.retain(|_, section| {
            *section = section.retaining(|entry| versions.contains(&entry.version));
            !section.is_empty()
        });
        self.clearance.retain_versions(|version| versions.contains(&version))?;
        self.deadlines.retain(|row, _| rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key).is_some()
            || filter.contains(&row.table, &row.row_key));
        self.expiries.retain(|(_, table, key)| filter.contains(&table.table_ref(), key));
        Arc::make_mut(&mut self.carries).inherit(filter);
        Ok(())
    }

    fn events(&self) -> impl Iterator<Item = &Event> {
        self.tables.values().flat_map(|table| table.rows.values().flatten())
    }

    fn erased_events<'a>(&'a self, units: &'a BTreeSet<UnitDigest>) -> impl Iterator<Item = &'a Event> {
        self.tables.values().flat_map(move |table| {
            table.rows.values().flatten().filter(move |event| event.erased(units))
        })
    }

    fn apply(
        &mut self, database: [u8; 16], request: &Submit, batch: &PreparedBatch, head: Head, erased: &BTreeSet<UnitDigest>,
        effects: &mut Effects,
    ) -> Result<Evidence, Refusal> {
        let Effects { delta, expiry_transfers, changes, feed, closed, held, kept_totals } = effects;
        let at = batch.position().0;
        let time = batch.time().0;
        let (writes, evidence) = match batch.outcome() {
            BatchOutcome::Writes { branch, writes, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials } => {
                for cancel in cancelled {
                    self.deadlines.remove(&RowAddress {
                        table: cancel.address.key.table.clone(), row_key: cancel.address.key.bytes.to_vec(),
                    });
                }
                let operations = request.selected_ops(*branch).expect("a judged branch was submitted");
                for receipt in row_deadlines {
                    let mutation = receipt.mutation_ordinal as usize;
                    let refused = |_| Refusal::RowDeadline { mutation };
                    let Some(Mutation::RowDeadline(edit)) = operations.get(mutation) else { return Err(Refusal::RowDeadline { mutation }); };
                    let key = RowAddress { table: edit.address.key.table.clone(), row_key: edit.address.key.bytes.to_vec() };
                    let slots = self.deadlines.entry(key).or_default();
                    let slot_edit = edit.slot_edit(receipt).ok_or(Refusal::RowDeadline { mutation })?;
                    let armed = slots.edit(&edit.address.role, slot_edit, || {
                        receipt.armed.expect("an arming edit has an arming receipt").event_id
                    }).map_err(refused)?;
                    if armed != receipt.armed { return Err(Refusal::RowDeadline { mutation }); }
                }
                (writes, Evidence::Applied {
                    head, branch: *branch, batch_digest: *batch.fingerprint(), adds: adds.clone(), row_deadlines: row_deadlines.clone(),
                    condition_adds: condition_adds.clone(),
                    cancelled: cancelled.clone(), erasures: erasures.clone(), fit_denials: fit_denials.clone(),
                })
            }
            BatchOutcome::Refused(cause) => return Ok(Evidence::Refused(cause.clone())),
        };
        for (ordinal, write) in writes.iter().enumerate() {
            match write {
                Write::Define { def, lineage, visibility, uncovered_fields } => {
                    let table = self.tables.entry(def.table.clone()).or_insert_with(|| Table {
                        def: Defined::fresh(def.clone()), visibility: None, generation: at, rows: BTreeMap::new(), unit_keys: BTreeSet::new(),
                    });
                    let previous = maintained_keys(&table.def, table.generation, time).map(|(_, _, _, key)| key).collect::<BTreeSet<_>>();
                    table.def = lineage.defined(def.clone(), at, uncovered_fields.clone());
                    if let Some(visibility) = visibility { table.visibility = Some(visibility.clone()); }
                    let missing = index_targets(&table.def, table.generation, time).filter(|target| !previous.contains(&target.key)).collect::<Vec<_>>();
                    if !missing.is_empty() {
                        for target in &missing {
                            self.sections.remove(&target.key);
                            self.clearance.remove(&target.key);
                            delta.remove(&target.key);
                        }
                        for events in table.rows.values() {
                            let mut held = Vec::new();
                            for event in events {
                                let image = (!event.erased(erased)).then(|| event.image(&table.def)).flatten();
                                derive_event(&mut held, span(event.valid), image, Some((event.at, event.version.system_from)), &missing, delta);
                            }
                        }
                    }
                    changes.entry(def.table.clone()).or_default().wholesale = Some(Version(at));
                }
                Write::Drop(table) => {
                    if let Some(removed) = self.tables.remove(table) {
                        for (_, projection, _, key) in maintained_keys(&removed.def, removed.generation, time) {
                            if matches!(projection.kind, rtdb_index::projection::Kind::Ordered(rtdb_index::projection::Ordered::TotalClearance { .. })) {
                                delta.remove(&key);
                            }
                        }
                    }
                    self.expiries.retain(|(_, name, _)| name != table);
                    self.sections.retain(|key, _| key.table != table.table_ref());
                    self.clearance.retain_sections(|key| key.table != table.table_ref());
                    changes.entry(table.clone()).or_default().wholesale = Some(Version(at));
                }
                Write::Put { table, row } => {
                    if table.schema == "sys" && table.name == "held" { *held += 1; }
                    let key = row.key();
                    if let Some(expires) = row.expires {
                        self.expiries.insert((expires, table.clone(), key.clone()));
                    }
                    self.apply_row(database, table, key, Some(row.clone()), row.valid, at, time, ordinal, erased, delta, changes, feed);
                }
                Write::Delete { table, key, valid } => {
                    let valid = valid.at(time);
                    self.apply_row(database, table, key.clone(), None, valid, at, time, ordinal, erased, delta, changes, feed);
                }
                Write::Erase { table, key, versions, units, ends_visible, .. } => {
                    let stored = self.tables.get(table).and_then(|table| table.rows.get(key).map(|events| (table, events)));
                    if let Some((table_state, events)) = stored {
                        let changed = changes.entry(table.clone()).or_default();
                        changed.wholesale = Some(Version(at));
                        changed.images.extend(events.iter().filter(|event| versions.contains(&version_at(event.version)))
                            .filter_map(|event| event.row.clone()).map(|row| (Version(at), row)));
                        if let Some((place, id)) = rtdb_value::place::split_key(key) {
                            feed.push(StoredChange { visibility: table_state.visibility.clone(), change: RowChange {
                                table: table.clone(), place: place.to_vec(), id: id.to_vec(), before: Vec::new(), action: ChangeAction::Erased,
                            } });
                        }
                        let source = table_state.visible(events, |event| event.erased(erased)).into_iter()
                            .find(|(row, event)| row.valid.contains(time) && row.live_at(time) && versions.contains(&version_at(event.version)));
                        if *ends_visible && let Some((row, event)) = source {
                            let mut carries = Vec::new();
                            let image = Image { row, version: event.version };
                            for (index, projection, added, section) in maintained_keys(&table_state.def, table_state.generation, time) {
                                if !rtdb_typed::index_projection::keeps_on_erase(&projection) { continue; }
                                let group = rtdb_typed::index_projection::kept_group(&table_state.def, &projection, &image.project(added))
                                    .map_err(|_| Refusal::EvidenceUnavailable)?;
                                kept_totals.insert(KeptTotalIdentity {
                                    database, table: section.table.clone(), index: index.into(),
                                    generation: section.generation, projection: section.identity,
                                });
                                carries.push((section, group));
                            }
                            for (section, group) in carries {
                                Arc::make_mut(&mut self.carries).admit(section, &image.row.place, image.version, group.as_ref(), Timestamp(time))
                                    .map_err(|_| Refusal::EvidenceUnavailable)?;
                            }
                        }
                    }
                    closed.extend(units.iter().map(|unit| UnitDigest::of(unit)));
                }
                Write::EndExpiries { table, key, expiries } => {
                    for &expires in expiries {
                        self.expiries.remove(&(expires, table.clone(), key.clone()));
                    }
                }
                Write::FoldExpired { table, place, projection, events } => {
                    let generation = self.tables.get(table).ok_or_else(|| Refusal::UnknownTable { table: table.clone() })?.generation;
                    let key = SectionKey { table: table.table_ref(), identity: *projection, generation };
                    for event in events {
                        let admitted = Arc::make_mut(&mut self.carries).admit(key.clone(), place, event.version, event.group.as_ref(), Timestamp(time))
                            .map_err(|_| Refusal::EvidenceUnavailable)?;
                        if admitted && event.group.is_some() {
                            expiry_transfers.insert((key.clone(), event.version));
                        }
                    }
                }
            }
        }
        for table in changes.keys().filter_map(|name| self.tables.get(name)) {
            for (_, projection, _, key) in maintained_keys(&table.def, table.generation, time) {
                if matches!(projection.kind, rtdb_index::projection::Kind::Ordered(rtdb_index::projection::Ordered::TotalClearance { .. }))
                    && let Some(entries) = delta.remove(&key)
                {
                    let section = self.clearance.section_mut(key);
                    for entry in &entries {
                        section.apply(entry).map_err(|_| Refusal::EvidenceUnavailable)?;
                    }
                }
            }
        }
        for (key, entries) in delta.iter() {
            let mut merged = self.sections.get(key).map(|section| section.entries().to_vec()).unwrap_or_default();
            merged.extend(entries.iter().cloned());
            self.sections.insert(key.clone(), Section::new(merged));
        }
        Ok(evidence)
    }

    fn apply_row(
        &mut self, database: [u8; 16], table: &TableName, key: Vec<u8>, row: Option<Row>, valid: ValidTime,
        at: u64, time: i64, ordinal: usize, erased: &BTreeSet<UnitDigest>, delta: &mut IndexDelta,
        changes: &mut BTreeMap<TableName, TableChanges>, feed: &mut Vec<StoredChange>,
    ) {
        let storage = self.tables.get_mut(table).expect("judged table");
        let mut iid = Sha256::new_with_prefix(b"rtdb.memory/typed-iid/v1\0");
        iid.update(database);
        iid.update(table.to_string());
        iid.update(&key);
        let version = VersionId { iid: iid.finalize()[..16].try_into().expect("iid width"), system_from: time, version: at, ordinal: ordinal as u64 };
        let changed = changes.entry(table.clone()).or_default();
        if let Some(events) = storage.rows.get(&key) {
            changed.images.extend(storage.visible(events, |event| event.erased(erased)).into_iter()
                .filter(|(row, _)| row.valid.overlaps(&valid)).map(|(row, _)| (Version(at), row)));
        }
        changed.images.extend(row.iter().cloned().map(|row| (Version(at), row)));
        let (place, id) = rtdb_value::place::split_key(&key).expect("a judged key names its place and id");
        let before = storage.rows.get(&key).map(|events|
            storage.images(events, valid, |event| event.erased(erased)).into_iter().map(|(row, _)| row).collect()
        ).unwrap_or_default();
        feed.push(StoredChange { visibility: storage.visibility.clone(), change: RowChange {
            table: table.clone(), place: place.to_vec(), id: id.to_vec(), before,
            action: row.as_ref().map_or(ChangeAction::Delete, |row| ChangeAction::Put(row.clone())),
        } });
        storage.append(key, Event { version, at, owner: database, valid, row }, erased, (at, time), delta);
    }
}

fn version_at(version: VersionId) -> rtdb_typed::submit::VersionAt {
    rtdb_typed::submit::VersionAt { system_from: Timestamp(version.system_from), version: version.version, ordinal: version.ordinal }
}

struct PredecessorView<'a> {
    db: &'a MemoryDatabase,
    reflected: &'a CarryBook,
    clearance: &'a ClearanceIndex,
    family: &'a purge::Family,
    erased: &'a BTreeSet<UnitDigest>,
    scope: &'a ReaderScope,
    changes: Vec<(Predicate, Version, TableChanges)>,
    indexed_guards: BTreeMap<(Predicate, Option<Version>), Result<IndexedGuardSelection, IndexedGuardError>>,
    units: Vec<UnitVersion>,
}

impl<'a> PredecessorView<'a> {
    fn indexed_guard(
        db: &MemoryDatabase, predicate: &Predicate, since: Option<Version>, erased: &BTreeSet<UnitDigest>, scope: &ReaderScope,
    ) -> Result<IndexedGuardSelection, IndexedGuardError> {
        let at = since.map_or(db.head, |version| version.0);
        if at < db.retention.floor {
            return Err(IndexedGuardError::History(ChangeError::Retired { floor: Version(db.retention.floor) }));
        }
        let state = db.retained(at).map_err(|_| IndexedGuardError::History(ChangeError::Unavailable))?;
        let cut = db.timed_cut(at, state);
        let mut registry_rows = BTreeMap::new();
        let basis = IndexedGuardBasis::capture(predicate, cut, db.state.incarnation, scope, |family, operand| {
            let registry = operand.registry;
            let table = state.tables.get(&registry.table).ok_or_else(|| read::unknown_table(&registry.table))?;
            let dependency = read::membership_dependency(&table.def.def, operand, family, table.generation, cut.system_time)?;
            let access = scope.for_table(table.visibility.is_some());
            let label = table.visibility.as_ref().map(|visibility| visibility.column.as_str());
            if access == RowAccess::Hidden { return Ok((BTreeSet::new(), dependency)); }
            let rows = registry_rows.entry((registry.table.clone(), registry.place.clone())).or_insert_with(|| {
                let (lo, hi) = rtdb_typed::seek::place_rows(&registry.place);
                table.rows.range(lo..hi).flat_map(|(_, events)| table.visible(events, |event| event.erased(erased)))
                    .map(|(row, _)| row).collect::<Vec<_>>()
            });
            let members = read::replay_members(&table.def.def, table.generation, &dependency, rows.iter(), access, label)?;
            Ok((members, dependency))
        }).map_err(|_| IndexedGuardError::InvalidPredicate)?;
        let registry_changed = if since.is_some() {
            db.match_witness(&basis.registry, Use::Unchanged, scope, cut.system_time, false)
                .map_err(|_| IndexedGuardError::History(ChangeError::Unavailable))?
        } else { None };
        Ok(IndexedGuardSelection { data: basis.data, registry_changed })
    }

    fn compare_ranked_answer(
        &self, answer: &RecordedAnswer, defined: &Defined, places: BTreeSet<Vec<u8>>, time: Timestamp, access: RowAccess<'_>,
    ) -> Result<bool, Refusal> {
        use std::{future::Future, pin::pin, task::{Context, Poll, Waker}};

        let cut = TimedCut { system_time: time, ..self.db.cut() };
        let state = self.db.state.as_ref();
        let source = source::MemorySections::new(self.db.id, cut, self.scope, state, self.reflected, self.erased);
        let ranked = read::ServingRanked(&source);
        let mut budget = source::Budget::new(usize::MAX);
        let mut replay = pin!(read::replay_ranked(&ranked, cut, defined, answer.query(), &places, &mut budget, access));
        match replay.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(current)) => answer.agrees_signed_answer(&current).map_err(|_| Refusal::InvalidReadWitness),
            Poll::Ready(Err(_)) => Err(Refusal::InvalidReadWitness),
            Poll::Pending => Err(Refusal::EvidenceUnavailable),
        }
    }

    fn new(
        db: &'a MemoryDatabase, reflected: &'a CarryBook, clearance: &'a ClearanceIndex, submit: &Submit,
        erased: &'a BTreeSet<UnitDigest>, family: &'a purge::Family, scope: &'a ReaderScope,
    ) -> Self {
        let requested = submit.erased_units();
        let mut units = Vec::new();
        if !requested.is_empty() {
            for (table, data) in &db.state.tables {
                let keys: BTreeSet<_> = requested.iter().flat_map(|unit| {
                    let (lo, hi) = rtdb_typed::seek::unit_entries(unit);
                    data.unit_keys.range(lo..).take_while(move |entry| hi.is_empty() || entry.as_slice() < hi.as_slice())
                        .filter_map(|entry| rtdb_typed::seek::unit_row(entry))
                }).collect();
                for events in keys.iter().filter_map(|key| data.rows.get(key)) {
                    units.extend(events.iter().filter(|event| !event.erased(erased)).filter_map(|event| {
                        let row = event.stored_row(&data.def)?;
                        (!row.units.is_disjoint(&requested)).then(|| UnitVersion { table: table.clone(), version: version_at(event.version), row, origin: event.at })
                    }));
                }
            }
        }
        let mut indexed_guards = BTreeMap::new();
        for (predicate, since) in submit.all_guards().filter_map(Guard::indexed_basis) {
            if db.state.tables.get(&predicate.table).is_none_or(|table| predicate.check_read(&table.def.def).is_err()) { continue; }
            indexed_guards.entry((predicate.clone(), since)).or_insert_with(|| Self::indexed_guard(db, predicate, since, erased, scope));
        }
        let changes = submit.all_guards().filter_map(|guard| {
            let Guard::Unchanged { predicate, since } = guard else { return None };
            let predicate = if predicate.has_membership() {
                indexed_guards.get(&(predicate.clone(), Some(Version(*since))))?.as_ref().ok()?.data.as_ref()?
            } else { predicate };
            let mut changes = TableChanges::default();
            for (_, entry) in db.history.range((std::ops::Bound::Excluded(*since), std::ops::Bound::Unbounded)) {
                if let Some(change) = entry.changes.get(&predicate.table) {
                    changes.images.extend(change.images.iter().filter(|(_, row)| predicate.admits_place(&row.place)).cloned());
                    changes.wholesale = changes.wholesale.or(change.wholesale);
                }
            }
            if let Ok(state) = db.retained(*since) && let Some(table) = state.tables.get(&predicate.table) {
                let time = state.time.unwrap_or(Timestamp::MIN).0;
                changes.expiring.extend(table.selected_events(predicate).into_iter().flat_map(|events| table.visible(events, |event| event.erased(erased)))
                    .filter(|(row, _)| predicate.admits_place(&row.place) && row.expires.is_some() && row.live_at(time)).map(|(row, _)| row));
            }
            Some((predicate.clone(), Version(*since), changes))
        }).collect();
        Self { db, reflected, clearance, family, erased, scope, changes, indexed_guards, units }
    }
}

impl ErasedUnits for PredecessorView<'_> {
    fn is_erased(&self, unit: &[u8]) -> Result<bool> { Ok(self.erased.contains(&UnitDigest::of(unit))) }
}

impl Predecessor for PredecessorView<'_> {
    fn generation_floor(&self, protection: &[u8; 32]) -> rtdb_typed::generation_floor::GenerationFloor {
        self.db.state.generation_floors.get(protection)
            .including_purge(self.family.purged_generation(DatabaseId(self.db.id), protection))
    }
    fn head(&self) -> Head { self.db.head_at(self.db.head, self.db.state.time) }
    fn label_column(&self, table: &TableName) -> Option<&str> {
        self.db.state.tables.get(table)?.visibility.as_ref().map(|visibility| visibility.column.as_str())
    }
    fn receipt(&self, principal: &Digest, key: &[u8]) -> Result<Option<RetainedReceipt>, Refusal> {
        Ok(self.db.receipts.get(&(*principal, key.to_vec())).cloned())
    }
    fn definition(&self, table: &TableName) -> Result<Option<&Defined>, Refusal> { Ok(self.db.state.tables.get(table).map(|t| &t.def)) }
    fn row(&self, table: &TableName, key: &[u8]) -> Result<Option<Row>, Refusal> {
        let time = self.db.state.time.unwrap_or(Timestamp::MIN).0;
        Ok(self.versions(table, key)?.iter().find(|row| row.valid.contains(time)).cloned())
    }
    fn versions(&self, table: &TableName, key: &[u8]) -> Result<Cow<'_, [Row]>, Refusal> {
        let Some(data) = self.db.state.tables.get(table) else { return Ok(Cow::Borrowed(&[])); };
        let Some(events) = data.rows.get(key) else { return Ok(Cow::Borrowed(&[])); };
        Ok(Cow::Owned(data.visible(events, |event| event.erased(self.erased)).into_iter().map(|(row, _)| row).collect()))
    }
    fn expiry_version(&self, table: &TableName, key: &[u8], time: i64) -> Result<VersionId, Refusal> {
        let data = self.db.state.tables.get(table).ok_or(Refusal::EvidenceUnavailable)?;
        let events = data.rows.get(key).ok_or(Refusal::EvidenceUnavailable)?;
        data.visible(events, |event| event.erased(self.erased)).into_iter()
            .find_map(|(row, event)| row.valid.contains(time).then_some(event.version))
            .ok_or(Refusal::EvidenceUnavailable)
    }
    fn unique_holders(&self, request: &rtdb_typed::submit::UniqueRead) -> Result<u64, Refusal> {
        use rtdb_index::section::{EraseMask, IndexRead, ScanDirection, ValidSlice};

        let data = self.db.state.tables.get(&request.table).ok_or(Refusal::EvidenceUnavailable)?;
        let key = SectionKey { table: request.table.table_ref(), identity: request.projection, generation: data.generation };
        let Some(section) = self.db.state.sections.get(&key) else { return Ok(0); };
        let masked_rows = (!self.erased.is_empty()).then_some(&data.rows);
        let mask = EraseMask::new(masked_rows.into_iter().flat_map(|rows| rows.values()).flatten()
            .filter(|event| event.erased(self.erased)).map(|event| event.version));
        let read = IndexRead::new(std::slice::from_ref(section), self.db.head, &mask);
        let range = rtdb_value::index_key::prefix_range(request.prefix.clone());
        let time = request.time.0;
        let temporal = request.sliced.then(|| (ValidSlice { from: time, to: time.saturating_add(1) }, time));
        Ok(rtdb_index::derive::ordered_keys(&read, &range, ScanDirection::Forward, temporal).count() as u64)
    }
    fn visible(&self, table: &TableName, predicate: &Predicate) -> Result<Vec<Cow<'_, Row>>, Refusal> {
        let Some(data) = self.db.state.tables.get(table) else { return Ok(Vec::new()); };
        Ok(data.selected_events(predicate).into_iter().flat_map(|events| data.visible(events, |event| event.erased(self.erased)))
            .filter(|(row, _)| predicate.admits_place(&row.place) && predicate.valid.admits(&row.valid))
            .map(|(row, _)| Cow::Owned(row)).collect())
    }
    fn bound_group_clears(
        &self, group: &rtdb_typed::bound::BoundKey, token: rtdb_value::labels::ReaderScopeToken, at: Timestamp,
    ) -> Result<bool, Refusal> {
        let data = self.db.state.tables.get(&group.table).ok_or(Refusal::EvidenceUnavailable)?;
        let identity = rtdb_typed::index_projection::clearance_identity(&data.def.def, &group.index)
            .ok_or(Refusal::EvidenceUnavailable)?;
        let key = SectionKey { table: group.table.table_ref(), identity, generation: data.generation };
        Ok(self.clearance.section(&key).is_some_and(|entry| entry.support(&group.scope, token, at).clears()))
    }
    fn indexed_guard_selection(&self, predicate: &Predicate, since: Option<Version>) -> Result<&IndexedGuardSelection, IndexedGuardError> {
        self.indexed_guards.get(&(predicate.clone(), since)).ok_or(IndexedGuardError::History(ChangeError::Unavailable))?
            .as_ref().map_err(|error| *error)
    }
    fn changes(&self, predicate: &Predicate, after: Version) -> Result<&TableChanges, ChangeError> {
        if self.db.retained(after.0).is_err() { return Err(ChangeError::Retired { floor: Version(self.db.retention.floor) }); }
        self.changes.iter().find(|(held, since, _)| held == predicate && *since == after).map(|(_, _, changes)| changes).ok_or(ChangeError::Unavailable)
    }
    fn witness_conflict(&self, sealed: &[u8], time: Timestamp) -> Result<Option<Version>, Refusal> {
        let witness = self.db.open_witness(sealed).map_err(|_| Refusal::InvalidReadWitness)?;
        witness.check_context(self.db.id, self.db.state.incarnation, self.scope).map_err(|_| Refusal::InvalidReadWitness)?;
        if let Some(premise) = witness.footprint().place_census_premise() {
            return self.judge_place_census(&witness, premise).map_err(|_| Refusal::InvalidReadWitness);
        }
        if let Some(premise) = witness.footprint().place_census_range_premise() {
            return self.judge_place_census_range(&witness, premise).map_err(|_| Refusal::InvalidReadWitness);
        }
        self.db.match_witness(&witness, Use::Unchanged, self.scope, time, false).map_err(|_| Refusal::InvalidReadWitness)
    }
    fn answer_conflict(&self, sealed: &[u8], recipe: &[u8], time: Timestamp) -> Result<Option<Version>, Refusal> {
        let invalid = |_| Refusal::InvalidReadWitness;
        let answer = self.db.open_recorded_answer(sealed, recipe, self.erased).map_err(invalid)?;
        let witness = answer.witness();
        witness.check_context(self.db.id, self.db.state.incarnation, self.scope).map_err(invalid)?;
        let query = answer.query();
        let at = witness.cut();
        let name = &query.predicate.table;
        let before = self.db.retained(at.basis.position()).map_err(invalid)?;
        let table = self.db.state.tables.get(name);
        let conflict = || Some(Version(self.db.head));
        let Some(table) = table else { return Ok(conflict()); };
        let label = table.visibility.as_ref().map(|visibility| visibility.column.as_str());
        let access = self.scope.for_table(label.is_some());
        let is_total = matches!(query.shape, Shape::Total { .. });
        let ordered = answer.reads_ordered_candidates(&table.def.def, access);
        let corpus = matches!(query.shape, Shape::Text { .. } | Shape::Fuse { .. });
        let membership_erased = !self.erased.is_empty() && witness.footprint().memberships().any(|membership| {
            let table = &membership.section.table;
            TableName::new(&table.schema, &table.table).and_then(|name| before.tables.get(&name))
                .is_some_and(|registry| registry.rows.values().flatten().any(|event| {
                    event.erased(self.erased) && event.row.as_ref().is_some_and(|row| row.place == membership.place)
                }))
        });
        let possible = answer.staged_expired_at(time, access, label)
            || self.db.match_witness(witness, Use::Unchanged, self.scope, answer.clock_at_ordering(time), answer.is_aggregate_page()).map_err(invalid)?.is_some()
            || membership_erased
            || (!self.erased.is_empty() || !is_total && table.def.def.expires) && before.tables.get(name).is_some_and(|table| {
                table.rows.values().flatten().any(|event| event.row.as_ref().is_some_and(|row| {
                    if is_total {
                        event.erased(self.erased) && query.predicate.admits_place(&row.place)
                    } else {
                        (if ordered || corpus {
                            query.predicate.admits_place(&row.place) && query.predicate.valid.admits(&row.valid)
                        } else {
                            query.predicate.matches(row)
                        }) && row.live_at(at.system_time.0)
                            && (event.erased(self.erased) || !row.live_at(time.0))
                    }
                }))
            });
        if !possible { return Ok(None); }
        if query.check(&table.def.def).is_err() { return Ok(conflict()); }
        if answer.is_aggregate_page() {
            use rtdb_index::section::{EraseMask, IndexRead};

            let Some(replay) = read::AggregateReplay::new(
                &table.def.def, query, table.generation, &query.predicate.places, access, label, |_| Ok(()),
            ).map_err(invalid)? else { return Ok(conflict()); };
            let sections = self.db.state.sections.get(replay.section()).map(std::slice::from_ref).unwrap_or_default();
            let mask = EraseMask::new(table.rows.values().flatten().filter(|event| event.erased(self.erased)).map(|event| event.version));
            let mut cut = self.db.cut();
            cut.system_time = time;
            let signed = replay.answer(cut, Some(IndexRead::new(sections, self.db.head, &mask))).map_err(invalid)?;
            return Ok(if answer.agrees_signed_answer(&signed).map_err(invalid)? { None } else { conflict() });
        }
        let mut memberships = witness.footprint().memberships().peekable();
        let members = if memberships.peek().is_some() {
            let mut members = query.predicate.places.clone();
            for membership in memberships {
                let table = &membership.section.table;
                let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(conflict()); };
                let Some(registry) = self.db.state.tables.get(&name) else { return Ok(conflict()); };
                let label = registry.visibility.as_ref().map(|visibility| visibility.column.as_str());
                let rows = self.rows.iter().filter(|((table, _), _)| table == &name).flat_map(|(_, rows)| rows);
                let Ok(places) = read::replay_members(&registry.def.def, registry.generation, membership, rows, self.scope.for_table(label.is_some()), label)
                    else { return Ok(conflict()); };
                members.extend(places);
            }
            Some(members)
        } else {
            None
        };
        if answer.requires_local_signed_replay() {
            let places = members.unwrap_or_else(|| rtdb_typed::seek::PlaceSeeks::of(&query.predicate).with_members(
                table.rows.keys().filter_map(|key| rtdb_value::place::split_key(key).map(|(place, _)| place.to_vec())),
            ));
            return self.compare_ranked_answer(&answer, &table.def, places, time, access)
                .map(|agrees| if agrees { None } else { conflict() });
        }
        let rows = self.rows.iter().filter(|((table, _), _)| table == name)
            .flat_map(|(_, rows)| rows)
            .filter(|row| members.as_ref().is_none_or(|members| members.contains(&row.place)));
        let agrees = if is_total {
            answer.agrees_total(&table.def, table.generation, rows, time, access, label, |section, until| {
                let through = self.db.cut().system_time;
                let carries = self.reflected.kept_counts.iter().filter_map(|((key, place, at), count)| {
                    (key == section && query.predicate.admits_place(place) && members.as_ref().is_none_or(|members| members.contains(place))
                        && *at <= through
                        && rtdb_index::total::admits_carry(access, label == Some(rtdb_typed::model::PLACE), place))
                        .then_some((*at, *count))
                });
                Ok(rtdb_index::total::kept_total(carries, until)?.count)
            }, |section, group, until, width| {
                let places = if let Some(members) = &members {
                    members.clone()
                } else {
                    rtdb_typed::seek::PlaceSeeks::of(&query.predicate).with_members(table.rows.keys()
                        .filter_map(|key| rtdb_value::place::split_key(key).map(|(place, _)| place.to_vec())))
                };
                places.into_iter().filter(|place| rtdb_index::total::admits_carry(access, label == Some(rtdb_typed::model::PLACE), place)).try_fold(
                    rtdb_index::section::WideSummary::zero(width), |total, place| {
                        let (prefix, _) = rtdb_typed::seek::ordered_prefix(&place, group).ok_or_else(AnswerReadToken::invalid)?;
                        let through = self.db.cut().system_time;
                        let (carry, _) = self.reflected.grouped_carries_at(section, &prefix, through, until, width)?;
                        total.add_expiry(&carry)
                    },
                )
            })
        } else {
            answer.agrees(&table.def.def, rows, time, access, label)
        }.map_err(invalid)?;
        Ok(if agrees { None } else { conflict() })
    }
    fn unit_versions(&self) -> Result<&[UnitVersion], Refusal> { Ok(&self.units) }
    fn family_hold_versions(&self, units: &BTreeSet<Vec<u8>>) -> Vec<FamilyHoldVersion> {
        self.family.hold_versions(DatabaseId(self.db.id), &self.db.state, units)
    }
    fn has_open_ancestor(&self) -> bool { self.family.has_open_ancestor(DatabaseId(self.db.id)) }
    fn coverage(&self, table: &TableName, identity: &[u8; 32]) -> Result<SectionCoverage, Refusal> {
        let table = self.db.state.tables.get(table).ok_or(Refusal::EvidenceUnavailable)?;
        Ok(table.coverage(identity, self.db.cut().system_time.0))
    }
    fn row_deadlines(&self, table: &TableName, key: Option<&[u8]>) -> Result<Vec<HeldDeadline>, Refusal> {
        let table = table.table_ref();
        Ok(self.db.state.deadlines.iter().filter(|(row, _)| row.table == table && key.is_none_or(|key| row.row_key == key)).flat_map(|(row, slots)| {
            slots.armed().chain(slots.pending().map(|(role, fired)| (role, fired.armed)))
                .map(|(role, armed)| HeldDeadline { row_key: row.row_key.clone(), role: role.to_owned(), armed })
        }).collect())
    }
    /// A memory database is one owner: every row spends `Home`'s block.
    fn bound_owner(&self, _: &TableName, _: &[u8]) -> u64 { 0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::{
        filter::ValidSelect,
        model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef},
        query::{AggregateFragment, Answer, Projection, Shape},
        submit::{Branch, EraseUnits, Instant, PutRow, SWEEP_PRINCIPAL, Term},
    };
    use rtdb_index::total::TotalFrame;
    use std::{future::Future, pin::pin, task::{Context, Poll, Waker}};

    fn complete<F: Future>(future: F) -> F::Output {
        let mut future = pin!(future);
        match future.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("the memory source has no outstanding effects"),
        }
    }

    fn table() -> TableName { TableName::new("app", "notes").unwrap() }

    fn put(id: u8, text: &str, unit: &[u8]) -> Mutation {
        Mutation::Put { table: table(), row: PutRow {
            id: vec![id], place: b"one".to_vec(), units: BTreeSet::from([unit.to_vec()]),
            valid_from: None, valid_to: None, expires: None,
            columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8(text.into())))]),
        } }
    }

    fn apply(db: &mut MemoryDatabase, time: u8, ops: Vec<Mutation>) -> Evidence {
        let request = Submit {
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time))).unwrap()
    }

    #[test]
    fn embedded_bound_clearance_follows_the_committed_total_entry_after_replacement_and_expiry() {
        use rtdb_typed::model::TotalBound;
        use rtdb_value::labels::ReaderScopeToken;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = true;
        def.columns.extend([
            ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
            ColumnDef { name: "scopes".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
        ]);
        def.indexes = vec![IndexDef {
            name: "charges".into(),
            kind: IndexKind::Total {
                group_by: Vec::new(), sums: vec!["amount".into()], keeps_erased: false,
                overflow: Default::default(), on_expire: Default::default(),
                bound: Some(TotalBound {
                    cleared_reader_scope_column: Some("scopes".into()), ..TotalBound::new("amount".into(), 0, Vec::new())
                }),
            },
        }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let old = ReaderScopeToken([1; 32]);
        let new = ReaderScopeToken([2; 32]);
        let charge = |id, amount, token: ReaderScopeToken, expires| {
            let Mutation::Put { table, mut row } = put(id, "escrow", b"u") else { unreachable!() };
            row.expires = expires;
            row.columns.insert("amount".into(), Term::Value(Value::Int64(amount)));
            row.columns.insert("scopes".into(), Term::Value(Value::Binary(token.0.to_vec())));
            Mutation::Put { table, row }
        };
        let database_id = LogId::of(DatabaseId(db.id)).bytes();
        let debit = |db: &mut MemoryDatabase, time, token| {
            let request = Submit {
                database_id, retry_key: vec![time; 16], guards: Vec::new(), ops: vec![charge(time, 1, token, None)],
                alternative: None, within: None,
            };
            let visibility = DecisionVisibility::unrestricted().with_reader_scope_token(Some(token));
            db.submit(&request, [4; 32], &visibility, Timestamp(i64::from(time))).unwrap()
        };

        apply(&mut db, 2, vec![charge(1, 0, old, None)]);
        assert!(matches!(debit(&mut db, 3, old), Evidence::Refused(cause) if cause.bound_denial().is_some()));
        apply(&mut db, 4, vec![charge(1, 0, new, Some(rtdb_typed::submit::Instant::At(8)))]);
        assert!(matches!(debit(&mut db, 5, new), Evidence::Refused(cause) if cause.bound_denial().is_some()));
        assert!(matches!(debit(&mut db, 6, old), Evidence::Applied { .. }));
        assert!(matches!(debit(&mut db, 8, old), Evidence::Refused(cause) if cause.bound_denial().is_some()));
    }

    fn definition() -> Mutation {
        Mutation::Define(TableDef {
            table: table(),
            columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: vec![IndexDef { name: "body".into(), kind: IndexKind::Text {
                column: "body".into(), analyzer: Default::default(), filter_fields: Vec::new(),
            } }],
            valid_time: false, expires: false,
            place_by: None,
        })
    }

    fn census_put(place: &[u8], id: u8, unit: &[u8]) -> Mutation {
        let Mutation::Put { table, mut row } = put(id, "occupied", unit) else { unreachable!() };
        row.place = place.to_vec();
        Mutation::Put { table, row }
    }

    #[test]
    fn a_wide_predicate_guard_checks_the_last_selected_place() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let places = (0..100u32).map(|id| id.to_be_bytes().to_vec()).collect();
        let predicate = Predicate { table: table(), places, families: BTreeSet::new(), valid: ValidSelect::All, filter: None };
        let database_id = LogId::of(DatabaseId(db.id)).bytes();
        let request = |retry| Submit {
            database_id, retry_key: vec![retry; 16], guards: vec![Guard::Absent { predicate: predicate.clone() }],
            ops: Vec::new(), alternative: None, within: None,
        };
        let scope = DecisionVisibility::unrestricted();
        assert!(matches!(db.submit(&request(2), [4; 32], &scope, Timestamp(2)), Ok(Evidence::Validated { .. })));
        apply(&mut db, 3, vec![census_put(&99u32.to_be_bytes(), 1, b"subject")]);
        assert_eq!(db.submit(&request(4), [4; 32], &scope, Timestamp(4)), Err(Refusal::AssertFailed { guard: 0 }));
    }

    #[test]
    fn an_exact_destination_union_guards_only_its_named_places() {
        use rtdb_typed::filter::{Filter, PlaceSetSelector, PlaceSetUnion};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let predicate = Predicate {
            table: table(), places: BTreeSet::new(), families: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(Filter::PlaceSetUnion {
                union: PlaceSetUnion::new([b"one".as_slice(), b"tenant\0two", b"one"].map(|place| {
                    PlaceSetSelector::ExactDestination(place.to_vec())
                })).unwrap(),
                residual: None,
            }),
        };
        let database_id = LogId::of(DatabaseId(db.id)).bytes();
        let request = |retry, guard| Submit {
            database_id, retry_key: vec![retry; 16], guards: vec![guard], ops: Vec::new(), alternative: None, within: None,
        };
        let scope = DecisionVisibility::unrestricted();
        apply(&mut db, 2, vec![census_put(b"tenant\0excluded", 1, b"unrelated")]);
        let unchanged = |retry| request(retry, Guard::Unchanged { predicate: predicate.clone(), since: 1 });
        assert!(matches!(db.submit(&unchanged(3), [4; 32], &scope, Timestamp(3)), Ok(Evidence::Validated { .. })));
        apply(&mut db, 4, vec![census_put(b"tenant\0two", 1, b"selected")]);
        assert_eq!(db.submit(&unchanged(5), [4; 32], &scope, Timestamp(5)), Err(Refusal::AssertFailed { guard: 0 }));
        let absent = request(6, Guard::Absent { predicate });
        assert_eq!(db.submit(&absent, [4; 32], &scope, Timestamp(6)), Err(Refusal::AssertFailed { guard: 0 }));
    }

    fn census_page(
        db: &MemoryDatabase, start: rtdb_typed::place_census::Start, limit: usize,
    ) -> Result<rtdb_typed::place_census::Page> {
        complete(db.place_census(rtdb_typed::place_census::Request {
            table: table(), limit: limit.try_into().unwrap(), start, hold: None,
        }, &ReaderScope::Unrestricted))
    }

    fn census_guard(db: &mut MemoryDatabase, time: u8, sealed: Vec<u8>) -> Result<Evidence, Refusal> {
        let submit = Submit {
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
            guards: vec![Guard::Witnessed { sealed }], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&submit, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
    }

    #[test]
    fn held_census_reports_transient_places_at_fresh_cuts_and_guards_only_the_passed_range() {
        use rtdb_typed::place_census::{Next, Request, Start};
        use rtdb_history::history_pin::{FeedHoldRequest, feed_pin_name};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![census_put(b"b", 1, b"x"), census_put(b"z", 2, b"y")]);
        let after = db.cut().basis.version();
        let hold = FeedHoldRequest { database: DatabaseId(db.id), client_id: 7, after, until: Timestamp(100) };
        db.hold_feed(hold, b"reader", Timestamp(3)).unwrap();
        let page = |db: &MemoryDatabase, start, limit: usize| complete(db.place_census(Request {
            table: table(), start, limit: limit.try_into().unwrap(), hold: Some(feed_pin_name(b"reader", 7)),
        }, &ReaderScope::Unrestricted));

        let first = page(&db, Start::Head, 1).unwrap();
        assert_eq!(first.places, [b"b".to_vec()]);
        let Next::HeldRange { continuation: Some(cursor), witness: prefix } = first.next else { panic!("expected a continuation") };
        apply(&mut db, 4, vec![census_put(b"b", 3, b"extra"), census_put(b"c", 1, b"transient")]);
        apply(&mut db, 5, vec![Mutation::Delete { table: table(), place: b"c".to_vec(), id: vec![1] }]);
        assert_eq!(db.reclaim(db.cut().basis.version()).unwrap().basis.version(), after);
        assert!(matches!(census_guard(&mut db, 6, prefix.clone()), Ok(Evidence::Validated { .. })));

        let last = page(&db, Start::Resume(cursor.clone()), 2).unwrap();
        assert!(last.cut.basis.version() > first.cut.basis.version());
        assert_eq!(last.places, [b"c".to_vec(), b"z".to_vec()]);
        let Next::HeldRange { continuation: None, witness: tail } = last.next else { panic!("expected the final range") };
        apply(&mut db, 7, vec![census_put(b"a", 1, b"prefix")]);
        assert_eq!(census_guard(&mut db, 8, prefix), Err(Refusal::AssertFailed { guard: 0 }));
        assert!(matches!(census_guard(&mut db, 9, tail.clone()), Ok(Evidence::Validated { .. })));

        db.hold_feed(FeedHoldRequest { until: Timestamp(200), ..hold }, b"reader", Timestamp(10)).unwrap();
        assert!(page(&db, Start::Resume(cursor.clone()), 2).is_ok());
        db.unhold_feed(7, b"reader", Timestamp(11)).unwrap();
        db.hold_feed(hold, b"reader", Timestamp(12)).unwrap();
        assert!(page(&db, Start::Resume(cursor), 2).is_err());
        assert_eq!(census_guard(&mut db, 13, tail), Err(Refusal::InvalidReadWitness));
    }

    #[test]
    fn held_census_reserves_its_passed_range_after_one_conflict_on_a_growing_table() {
        use rtdb_typed::place_census::{Next, Request, Start};
        use rtdb_history::history_pin::{FeedHoldRequest, feed_pin_name};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]).with_reservation_limits(reservation::Limits {
            outstanding: std::num::NonZeroU32::new(1).unwrap(), attempt_lease_micros: std::num::NonZeroU64::new(100).unwrap(),
        });
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![census_put(b"b", 1, b"base"), census_put(b"z", 2, b"tail")]);
        let hold = FeedHoldRequest { database: DatabaseId(db.id), client_id: 7, after: db.cut().basis.version(), until: Timestamp(100) };
        db.hold_feed(hold, b"reader", Timestamp(3)).unwrap();
        let page = |db: &MemoryDatabase, limit: usize| complete(db.place_census(Request {
            table: table(), start: Start::Head, limit: limit.try_into().unwrap(), hold: Some(feed_pin_name(b"reader", 7)),
        }, &ReaderScope::Unrestricted)).unwrap();
        let Next::HeldRange { witness, continuation: Some(_) } = page(&db, 1).next else { panic!("expected a passed prefix") };
        let database_id = LogId::of(DatabaseId(db.id)).bytes();
        let guarded = |retry, sealed| Submit {
            database_id, retry_key: vec![retry; 16], guards: vec![Guard::Witnessed { sealed }],
            ops: vec![census_put(b"b", 10, b"publication")], alternative: None, within: None,
        };
        let visibility = DecisionVisibility::unrestricted();
        let holder = [4; 32];
        apply(&mut db, 4, vec![census_put(b"a", 3, b"first conflict")]);
        let SubmitOrder::Conflict { refusal: Refusal::AssertFailed { guard: 0 }, previous } = db.submit_ordered(
            &guarded(5, witness), holder, &visibility, Timestamp(5), &reservation::Order::default(),
        ) else { panic!("expected a census conflict") };
        let grant = db.reserve_after_conflict(previous, Requirement::Public, Timestamp(5), Timestamp(50)).unwrap();
        assert_eq!(grant.count, 1);

        apply(&mut db, 6, vec![Mutation::Delete { table: table(), place: b"b".to_vec(), id: vec![1] }]);
        apply(&mut db, 7, vec![census_put(b"b", 4, b"different row at a retained place")]);
        apply(&mut db, 8, vec![census_put(b"a", 5, b"occupied since the original page"), census_put(b"d", 6, b"unread")]);
        let fresh = page(&db, 2);
        assert_eq!(fresh.places, [b"a".to_vec(), b"b".to_vec()]);
        let Next::HeldRange { witness, continuation: Some(_) } = fresh.next else { panic!("expected a refreshed prefix") };
        apply(&mut db, 9, vec![census_put(b"e", 7, b"still growing")]);

        let competitor = Submit {
            database_id, retry_key: vec![10; 16], guards: Vec::new(),
            ops: vec![census_put(b"aa", 8, b"inside the prefix")], alternative: None, within: None,
        };
        let before = db.cut();
        assert_eq!(db.submit(&competitor, [6; 32], &visibility, Timestamp(10)), Err(Refusal::ReservationDeferred { until: grant.lapse }));
        assert_eq!(db.cut(), before);
        let order = reservation::Order { attempt: Some(&grant.ticket), standing: Standing::default() };
        assert!(matches!(db.submit_ordered(&guarded(11, witness), holder, &visibility, Timestamp(11), &order),
            SubmitOrder::Settled(Evidence::Applied { .. })));
        assert!(matches!(db.submit(&competitor, [6; 32], &visibility, Timestamp(12)), Ok(Evidence::Applied { .. })));
    }

    #[test]
    fn embedded_place_census_pages_retained_history_and_guards_the_ordered_predecessor() {
        use rtdb_typed::place_census::{Next, Start};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.indexes.clear();
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let empty = census_page(&db, Start::Head, 1).unwrap();
        assert!(empty.places.is_empty());
        assert!(matches!(empty.next, Next::Witness(_)));

        apply(&mut db, 2, vec![census_put(b"a", 1, b"x"), census_put(b"b", 2, b"y")]);
        apply(&mut db, 3, vec![Mutation::Delete { table: table(), place: b"a".to_vec(), id: vec![1] }]);
        let first = census_page(&db, Start::Head, 1).unwrap();
        assert_eq!(first.places, vec![b"a".to_vec()]);
        let Next::Continuation(cursor) = first.next else { panic!("expected a continuation") };

        apply(&mut db, 4, vec![census_put(b"b", 3, b"y")]);
        let second = census_page(&db, Start::Resume(cursor.clone()), 1).unwrap();
        assert_eq!(second.cut, first.cut);
        assert_eq!(second.places, vec![b"b".to_vec()]);
        let Next::Witness(sealed) = second.next else { panic!("expected a witness") };
        assert!(matches!(census_guard(&mut db, 5, sealed.clone()), Ok(Evidence::Validated { .. })));

        apply(&mut db, 6, vec![census_put(b"c", 1, b"z")]);
        let repeated = census_page(&db, Start::Resume(cursor), 2).unwrap();
        assert_eq!(repeated.cut, first.cut);
        assert_eq!(repeated.places, vec![b"b".to_vec()]);
        assert_eq!(census_guard(&mut db, 7, sealed), Err(Refusal::AssertFailed { guard: 0 }));
        assert_eq!(census_page(&db, Start::Head, 3).unwrap().places,
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    }

    #[test]
    fn embedded_place_census_on_a_fork_includes_its_inherited_cap_and_own_history() {
        use rtdb_typed::place_census::Start;
        use rtdb_history::fork_filter::ForkFilterEntry;
        use rtdb_value::place::Selector;

        let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut parent, 1, vec![definition()]);
        apply(&mut parent, 2, vec![census_put(b"a", 1, b"subject"), census_put(b"b", 2, b"other")]);
        apply(&mut parent, 3, vec![Mutation::Delete { table: table(), place: b"a".to_vec(), id: vec![1] }]);
        let cap = parent.cut().basis.position();
        apply(&mut parent, 4, vec![census_put(b"parent-later", 3, b"other")]);

        let filter = ForkFilter::new(vec![ForkFilterEntry::new(
            table().table_ref(), Selector::Places([b"a".to_vec()].into()), None,
        ).unwrap()]).unwrap();
        let mut child = parent.fork([2; 16], cap, [8; 32], Some(&filter)).unwrap();
        apply(&mut child, 5, vec![census_put(b"c", 4, b"other")]);
        assert_eq!(census_page(&child, Start::At(cap), 8).unwrap().places, vec![b"a".to_vec()]);
        assert_eq!(census_page(&child, Start::Head, 8).unwrap().places, vec![b"a".to_vec(), b"c".to_vec()]);

        let first = census_page(&child, Start::Head, 1).unwrap();
        let rtdb_typed::place_census::Next::Continuation(cursor) = first.next else { panic!("expected a continuation") };
        let last = census_page(&child, Start::Resume(cursor.clone()), 1).unwrap();
        let rtdb_typed::place_census::Next::Witness(sealed) = last.next else { panic!("expected a witness") };

        apply(&mut parent, 6, vec![Mutation::Erase(EraseUnits {
            units: [b"subject".to_vec()].into(), permit: [1; 32], hold: None,
        })]);
        assert!(census_page(&child, Start::Resume(cursor), 1).is_err());
        assert_eq!(census_guard(&mut child, 7, sealed), Err(Refusal::InvalidReadWitness));
        assert_eq!(census_page(&child, Start::At(cap), 8).unwrap().places, Vec::<Vec<u8>>::new());
        assert_eq!(census_page(&child, Start::Head, 8).unwrap().places, vec![b"c".to_vec()]);
    }

    #[test]
    fn embedded_place_census_authenticates_the_cursor_and_binds_the_read_scope() {
        use rtdb_typed::place_census::{Next, Request, Start};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![census_put(b"a", 1, b"x"), census_put(b"b", 2, b"y")]);
        let Next::Continuation(cursor) = census_page(&db, Start::Head, 1).unwrap().next else {
            panic!("expected a continuation")
        };
        let wrong_scope = complete(db.place_census(Request {
            table: table(), start: Start::Resume(cursor.clone()), limit: 1usize.try_into().unwrap(), hold: None,
        }, &ReaderScope::PublicOnly));
        assert!(wrong_scope.is_err());

        let mut tampered = cursor;
        let byte = tampered.last_mut().unwrap();
        *byte ^= 1;
        assert!(census_page(&db, Start::Resume(tampered), 1).is_err());

        let governed = complete(db.place_census(Request {
            table: held_table().table, start: Start::Head, limit: 1usize.try_into().unwrap(), hold: None,
        }, &ReaderScope::PublicOnly));
        assert_eq!(governed.err().unwrap().kind, Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied));
    }

    #[test]
    fn a_unit_read_seeks_retained_members_and_masks_only_its_candidate_rows() {
        use rtdb_typed::filter::{Column, Filter};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "first", b"subject"), put(2, "other", b"other")]);
        let basis = db.cut().basis.position();
        apply(&mut db, 3, vec![put(1, "replacement", b"other"), put(3, "new", b"subject")]);

        let mut query = Query { shape: Shape::Count, ..text() };
        query.predicate.places.clear();
        query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(b"subject".to_vec()) });
        let read = |at| complete(db.read(std::slice::from_ref(&query), at, &ReaderScope::Unrestricted, 1024, Timestamp(3), None))
            .unwrap().result.answers.remove(0).answer;
        assert_eq!(read(Some(basis)), Answer::Count(1));
        assert_eq!(read(None), Answer::Count(1));

        let state = db.retained(basis).unwrap();
        let erased = BTreeSet::from([UnitDigest::of(b"subject")]);
        let source = source::MemorySections::new(db.id, db.timed_cut(basis, state), &ReaderScope::Unrestricted, state, &state.carries, &erased);
        let mut budget = source::Budget::new(1024);
        let range = rtdb_typed::seek::unit_entries(b"subject");
        let keys = complete(read::SectionSource::keys(&source, read::KeyIndex::Units, &table(), vec![range], None, &mut budget)).unwrap();
        assert_eq!(keys, vec![rtdb_typed::seek::units_key(b"subject", &rtdb_value::place::row_key(b"one", &[1]))]);
        let rows = complete(read::SectionSource::rows(
            &source, &state.tables[&table()].def,
            vec![rtdb_typed::seek::row_point(&rtdb_value::place::row_key(b"one", &[1]))], None, &mut budget,
        )).unwrap();
        assert!(rows.into_iter().flatten().next().is_none());
    }

    #[test]
    fn a_unit_read_keeps_its_seek_in_a_mixed_batch_and_when_recording_the_answer() {
        use rtdb_typed::filter::{Column, Filter};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "kept", b"subject"), put(2, &"unrelated".repeat(1024), b"other")]);
        let mut named = Query { shape: Shape::Count, ..text() };
        named.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(b"subject".to_vec()) });
        let mut broad = named.clone();
        broad.predicate.places.clear();
        broad.predicate.filter = None;
        let now = std::time::Instant::now();
        let clock = || now;
        let read = |queries: &[Query], bytes| {
            complete(db.read(queries, None, &ReaderScope::Unrestricted, bytes, Timestamp(2), Some(&clock))).unwrap()
        };
        let single = read(std::slice::from_ref(&named), 4096);
        assert!(single.recorded_answers[0].is_some());
        assert_eq!(single.result.answers[0].answer, Answer::Count(1));
        let mixed = read(&[named, broad], 1 << 20);
        assert_eq!(mixed.result.answers[1].answer, Answer::Count(2));
        assert_eq!(mixed.result.work[0].access, read::AccessPath::UnitsSeek);
        assert_eq!(mixed.result.work[0].rows_examined, 1);
    }

    #[test]
    fn closing_a_protection_generation_preserves_its_resealed_successor_at_the_unit_cap() {
        use rtdb_typed::filter::{Column, Filter};
        use rtdb_value::unit_digest::GenerationUnit;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let old = GenerationUnit { protection: [3; 32], generation: 8 };
        let successor = GenerationUnit { generation: 9, ..old };
        let other_protections = (0..rtdb_typed::model::MAX_ROW_UNITS - 1).map(|id| {
            let mut protection = [4; 32];
            protection[0] = id as u8;
            GenerationUnit { protection, generation: 12 }.to_unit()
        }).collect::<Vec<_>>();
        let put_generation = |generation: GenerationUnit| {
            let Mutation::Put { table, mut row } = put(1, "protected", b"subject") else { unreachable!() };
            row.units = (0..rtdb_typed::model::MAX_ROW_UNITS).map(|id| vec![id as u8]).collect();
            row.units.extend(other_protections.iter().cloned());
            row.units.insert(generation.to_unit());
            Mutation::Put { table, row }
        };
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put_generation(old)]);
        apply(&mut db, 3, vec![put_generation(successor)]);
        apply(&mut db, 4, vec![Mutation::Erase(EraseUnits {
            units: [old.to_unit()].into(), permit: [1; 32], hold: None,
        })]);
        let read = |generation: GenerationUnit, at| {
            let mut query = Query { shape: Shape::Count, ..text() };
            query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(generation.to_unit()) });
            complete(db.read(&[query], at, &ReaderScope::Unrestricted, 1 << 20, Timestamp(4), None))
                .unwrap().result.answers.remove(0).answer
        };
        assert_eq!(read(old, Some(2)), Answer::Count(0));
        assert_eq!(read(successor, None), Answer::Count(1));
    }

    #[test]
    fn exact_generation_purge_reaches_held_images_in_a_fork_without_removing_a_successor() {
        use rtdb_typed::submit::{Hold, HoldAt};
        use rtdb_value::unit_digest::GenerationUnit;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let old = GenerationUnit { protection: [8; 32], generation: 1 };
        let next = GenerationUnit { generation: 2, ..old };
        let independent = GenerationUnit { protection: [7; 32], generation: 3 };
        let image = |id, subject, generation: GenerationUnit| {
            let Mutation::Put { table, mut row } = put(id, "protected", subject) else { unreachable!() };
            row.units.extend([independent.to_unit(), generation.to_unit()]);
            Mutation::Put { table, row }
        };
        let erase = |unit, hold| Mutation::Erase(EraseUnits { units: [unit].into(), permit: [1; 32], hold });
        let hold = || Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source });
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![image(1, b"old-subject", old), image(2, b"new-subject", next)]);
        apply(&mut db, 3, vec![erase(b"old-subject".to_vec(), hold()), erase(b"new-subject".to_vec(), hold())]);
        let mut child = db.fork([2; 16], db.head, [8; 32], None).unwrap();

        let inherited = child.head;
        apply(&mut child, 4, vec![put(3, "unrelated", b"unrelated")]);
        assert_eq!(held_count(&child), Answer::Count(2));
        apply(&mut db, 4, vec![erase(old.to_unit(), None)]);
        assert_eq!(held_count(&db), Answer::Count(1));
        assert_eq!(held_count(&child), Answer::Count(1));
        child.restore(inherited, Timestamp(5)).unwrap();
        assert_eq!(held_count(&child), Answer::Count(1));
        child.purge(Timestamp(6)).unwrap();
        let held = &child.state.tables[&held_table().table];
        let remaining: Vec<_> = held.rows.values().flatten().filter_map(|event| event.row.as_ref()).collect();
        assert_eq!(remaining.len(), 1);
        assert!(remaining[0].units.contains(&next.to_unit()));
    }

    #[test]
    fn an_embedded_read_proves_no_frame_and_judges_through_the_one_verifier() {
        use rtdb_history::certificate::{ClientState, ReadKind, Selection, Verdict, judge};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let query = Query { shape: Shape::Count, ..text() };
        let read = complete(db.read(&[query], None, &ReaderScope::Unrestricted, 1 << 20, db.cut().system_time, None)).unwrap();
        assert_eq!(read.evidence, CutEvidence::Embedded);
        let mut state = ClientState::default();
        let verdict = judge(&read.evidence, [1; 16], read.cut.basis.position(), &Selection::default(), &ReadKind::Head, &mut state);
        assert_eq!(verdict, Ok(Verdict::Embedded));
        assert_eq!(state, ClientState::default());
    }

    fn held_count(db: &MemoryDatabase) -> Answer<rtdb_typed::read::AdapterRow> {
        use rtdb_typed::filter::{Column, Filter};
        let mut query = Query { shape: Shape::Count, ..text() };
        query.predicate.table = held_table().table;
        query.predicate.filter = Some(Filter::Contains {
            column: Column::Units, value: Value::Binary(rtdb_typed::erase::hold_unit(b"legal")),
        });
        complete(db.read(&[query], None, &ReaderScope::Unrestricted, 1 << 20, db.cut().system_time, None))
            .unwrap().result.answers.remove(0).answer
    }

    #[test]
    fn a_held_erase_captures_distinct_fork_versions_and_a_dropped_tables_retained_version() {
        use rtdb_typed::filter::{Column, Filter};
        use rtdb_typed::submit::{Hold, HoldAt};
        use rtdb_value::labels::LabelScope;

        let mut issuer = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut issuer, 1, vec![definition()]);
        apply(&mut issuer, 2, vec![put(1, "inherited", b"subject")]);
        let mut left = issuer.fork([2; 16], issuer.head, [8; 32], None).unwrap();
        let mut right = issuer.fork([3; 16], issuer.head, [7; 32], None).unwrap();
        apply(&mut left, 3, vec![put(2, "left", b"subject")]);
        apply(&mut right, 3, vec![put(2, "right", b"subject")]);
        let left_birth = left.fork([4; 16], left.head, [6; 32], None).unwrap();
        apply(&mut left, 4, vec![put(3, "dropped", b"subject")]);
        let before_drop = left.head;
        let images = [&issuer, &left, &right].into_iter().zip([issuer.head, before_drop, right.head])
            .flat_map(|(db, at)| db.history[&at].state.tables[&table()].rows.values().flatten())
            .filter_map(|event| event.row.as_ref())
            .map(|row| Value::Binary(rtdb_typed::erase::held_image(row)))
            .collect::<BTreeSet<_>>();
        assert_eq!(images.len(), 4);
        apply(&mut left, 5, vec![Mutation::DropTable { table: table(), permit: [1; 32] }]);

        apply(&mut issuer, 6, vec![Mutation::Erase(EraseUnits {
            units: [b"subject".to_vec()].into(),
            permit: [2; 32],
            hold: Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source }),
        })]);
        for (db, at) in [(&left, before_drop), (&right, right.head), (&left_birth, left_birth.head)] {
            let query = Query { shape: Shape::Count, ..text() };
            let answer = complete(db.read(&[query], Some(at), &ReaderScope::Unrestricted, 1 << 20, Timestamp(6), None))
                .unwrap().result.answers.remove(0).answer;
            assert_eq!(answer, Answer::Count(0));
        }

        let hold_unit = rtdb_typed::erase::hold_unit(b"legal");
        let mut held = Query { shape: Shape::UnitRows { project: Projection::All, limit: 10, after: None }, ..text() };
        held.predicate.table = held_table().table;
        held.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(hold_unit.clone()) });
        let read = |scope: &ReaderScope| {
            let answer = complete(issuer.read(std::slice::from_ref(&held), None, scope, 1 << 20, Timestamp(6), None))
                .unwrap().result.answers.remove(0).answer;
            let Answer::Rows { rows, resume: None } = answer else { panic!("held rows") };
            rows
        };
        assert!(read(&ReaderScope::PublicOnly).is_empty());
        let scope = ReaderScope::scoped(LabelScope { read: [b"legal".to_vec()].into(), ..Default::default() });
        let rows = read(&scope);
        assert_eq!(rows.len(), 4);
        assert_eq!(rows.iter().map(|(row, _)| row.columns[rtdb_typed::erase::HELD_IMAGE].clone()).collect::<BTreeSet<_>>(), images);
        for (row, _) in rows {
            assert_eq!(row.place.as_slice(), b"one");
            assert_eq!(row.units, BTreeSet::from([hold_unit.clone()]));
        }
    }

    #[test]
    fn a_held_erase_checks_a_fork_versions_source_label_before_closing_the_unit() {
        use rtdb_typed::submit::{Hold, HoldAt};
        use rtdb_value::labels::LabelScope;

        let mut issuer = MemoryDatabase::create([1; 16], [9; 32]);
        let mut child = issuer.fork([2; 16], issuer.head, [8; 32], None).unwrap();
        let Mutation::Define(def) = definition() else { unreachable!() };
        apply(&mut child, 1, vec![
            Mutation::DefineGoverned { def, visibility: Visibility { column: rtdb_typed::model::PLACE.into() } },
            put(1, "fork", b"subject"),
        ]);
        let request = Submit {
            database_id: LogId::of(DatabaseId(issuer.id)).bytes(),
            retry_key: vec![2; 16],
            guards: Vec::new(),
            alternative: None,
            within: None,
            ops: vec![Mutation::Erase(EraseUnits {
                units: [b"subject".to_vec()].into(),
                permit: [1; 32],
                hold: Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source }),
            })],
        };
        let scope = ReaderScope::scoped(LabelScope { read: [b"legal".to_vec()].into(), ..Default::default() });
        assert_eq!(issuer.submit(&request, [4; 32], &scope.for_decision(), Timestamp(2)), Err(Refusal::ProtectedRowUnreadable));
        assert_eq!(issuer.head, 0);
        assert_eq!(held_count(&issuer), Answer::Count(0));
        let query = Query { shape: Shape::Count, ..text() };
        let answer = complete(child.read(&[query], None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(2), None))
            .unwrap().result.answers.remove(0).answer;
        assert_eq!(answer, Answer::Count(1));
    }

    #[test]
    fn generation_purge_exhausts_protection_in_a_live_fork() {
        use rtdb_typed::generation_floor::GenerationFloor;
        use rtdb_value::unit_digest::GenerationUnit;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let mut child = db.fork([2; 16], db.head, [8; 32], None).unwrap();
        let last = GenerationUnit { protection: [5; 32], generation: u64::MAX };
        apply(&mut db, 2, vec![Mutation::Erase(EraseUnits { units: [last.to_unit()].into(), permit: [1; 32], hold: None })]);
        let request = Submit { database_id: LogId::of(DatabaseId(child.id)).bytes(), retry_key: vec![3; 16], guards: vec![],
            ops: vec![put(1, "stale", &last.to_unit())], alternative: None, within: None };
        assert_eq!(child.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(3)),
            Err(Refusal::GenerationBelowFloor { mutation: 0, protection: last.protection, generation: u64::MAX, floor: GenerationFloor::Exhausted }));
    }

    #[test]
    fn standalone_generation_floor_raises_apply_and_retry_at_their_original_cut() {
        use rtdb_typed::generation_floor::GenerationFloor;
        use rtdb_value::unit_digest::GenerationUnit;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let protection = [6; 32];
        let raise = |key, minimum| Submit {
            database_id: LogId::of(DatabaseId([1; 16])).bytes(), retry_key: vec![key; 16], guards: vec![],
            ops: vec![Mutation::RaiseGenerationFloor { protection, minimum }], alternative: None, within: None,
        };
        let visibility = DecisionVisibility::unrestricted();
        let first = raise(2, 7);
        let applied = db.submit(&first, [4; 32], &visibility, Timestamp(2)).unwrap();
        assert!(matches!(applied, Evidence::Applied { head, branch: Branch::Primary, .. }
            if head.cut.through == Version(2) && head.time == Some(Timestamp(2))));

        for (key, minimum) in [(3, 7), (4, 0)] {
            let evidence = db.submit(&raise(key, minimum), [4; 32], &visibility, Timestamp(i64::from(key))).unwrap();
            assert!(matches!(evidence, Evidence::Applied { head, branch: Branch::Primary, .. }
                if head.cut.through == Version(u64::from(key)) && head.time == Some(Timestamp(i64::from(key)))));
            assert_eq!(db.state.generation_floors.get(&protection), GenerationFloor::AtLeast(7));
        }

        let after = db.cut();
        assert_eq!(db.submit(&first, [4; 32], &visibility, Timestamp(5)), Ok(applied));
        assert_eq!(db.cut(), after);
        let stale = Submit {
            ops: vec![put(1, "stale", &GenerationUnit { protection, generation: 6 }.to_unit())],
            retry_key: vec![5; 16], ..first
        };
        assert_eq!(db.submit(&stale, [4; 32], &visibility, Timestamp(5)),
            Err(Refusal::GenerationBelowFloor { mutation: 0, protection, generation: 6, floor: GenerationFloor::AtLeast(7) }));
    }

    #[test]
    fn generation_floor_joins_selected_raises_and_spares_held_images() {
        use rtdb_typed::{generation_floor::GenerationFloor, submit::{Hold, HoldAt}};
        use rtdb_value::unit_digest::GenerationUnit;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let old = GenerationUnit { protection: [6; 32], generation: 2 };
        let Mutation::Put { table, mut row } = put(1, "protected", b"subject") else { unreachable!() };
        row.units.insert(old.to_unit());
        apply(&mut db, 2, vec![Mutation::Put { table, row }]);
        let original = db.head;
        apply(&mut db, 3, vec![Mutation::RaiseGenerationFloor { protection: old.protection, minimum: 7 }]);
        let mut child = db.fork([2; 16], original, [8; 32], None).unwrap();
        assert_eq!(child.state.generation_floors.get(&old.protection), GenerationFloor::AtLeast(7));
        apply(&mut db, 4, vec![Mutation::Erase(EraseUnits {
            units: [b"subject".to_vec()].into(), permit: [1; 32],
            hold: Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source }),
        })]);
        assert_eq!(held_count(&db), Answer::Count(1));
        let held = &db.state.tables[&held_table().table];
        let stored = held.rows.values().flatten().find_map(|event| event.stored_row(&held.def)).unwrap();
        let explicit = Mutation::Put { table: held_table().table, row: PutRow {
            id: vec![2], place: stored.place, units: stored.units, valid_from: None, valid_to: None, expires: None,
            columns: stored.columns.into_iter().map(|(column, value)| (column, Term::Value(value))).collect(),
        } };
        assert!(matches!(apply(&mut db, 5, vec![explicit]), Evidence::Applied { .. }));
        assert_eq!(held_count(&db), Answer::Count(2));
        apply(&mut db, 6, vec![Mutation::Erase(EraseUnits { units: [old.to_unit()].into(), permit: [2; 32], hold: None })]);
        assert_eq!(held_count(&db), Answer::Count(0));
        db.restore(original, Timestamp(7)).unwrap();
        assert_eq!(db.state.generation_floors.get(&old.protection), GenerationFloor::AtLeast(7));
        let below = GenerationUnit { generation: 6, ..old };
        let request = Submit {
            database_id: LogId::of(DatabaseId(child.id)).bytes(), retry_key: vec![7; 16], guards: vec![],
            ops: vec![put(2, "stale", &below.to_unit())], alternative: None, within: None,
        };
        assert_eq!(child.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(7)),
            Err(Refusal::GenerationBelowFloor { mutation: 0, protection: old.protection, generation: 6, floor: GenerationFloor::AtLeast(7) }));
    }

    #[test]
    fn a_held_copy_survives_the_subject_erase_that_creates_it_and_disappears_on_hold_erase() {
        use rtdb_typed::submit::{Hold, HoldAt};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "protected", b"subject")]);
        apply(&mut db, 3, vec![Mutation::Erase(EraseUnits {
            units: [b"subject".to_vec()].into(), permit: [1; 32],
            hold: Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source }),
        })]);
        assert_eq!(held_count(&db), Answer::Count(1));
        let mut child = db.fork([2; 16], db.head, [8; 32], None).unwrap();
        db.purge(Timestamp(4)).unwrap();
        assert_eq!(held_count(&db), Answer::Count(1));
        apply(&mut db, 5, vec![Mutation::Erase(EraseUnits {
            units: [rtdb_typed::erase::hold_unit(b"legal")].into(), permit: [2; 32], hold: None,
        })]);
        assert_eq!(held_count(&db), Answer::Count(0));
        assert_eq!(held_count(&child), Answer::Count(0));
        child.purge(Timestamp(6)).unwrap();
        assert!(child.state.tables[&held_table().table].rows.values().flatten().all(|event| event.row.is_none()));
    }

    #[test]
    fn a_generation_erase_keeps_the_exact_source_images_only_for_the_receiving_hold() {
        use rtdb_typed::filter::{Column, Filter};
        use rtdb_typed::submit::{Hold, HoldAt};
        use rtdb_value::{labels::LabelScope, unit_digest::GenerationUnit};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let closed = GenerationUnit { protection: [8; 32], generation: 1 }.to_unit();
        let open = GenerationUnit { protection: [9; 32], generation: 1 }.to_unit();
        let version = |id, body, subject| {
            let Mutation::Put { table, mut row } = put(id, body, subject) else { unreachable!() };
            row.units.extend([closed.clone(), open.clone()]);
            Mutation::Put { table, row }
        };
        let hold = |id: &[u8]| Some(Hold { id: id.to_vec(), at: HoldAt::Source });
        let erase = |unit, hold| Mutation::Erase(EraseUnits { units: [unit].into(), permit: [1; 32], hold });
        let scope = |label: &[u8]| ReaderScope::scoped(LabelScope { read: [label.to_vec()].into(), ..Default::default() });

        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![version(1, "first", b"subject"), version(2, "previously held", b"previous")]);
        apply(&mut db, 3, vec![erase(b"previous".to_vec(), hold(b"other-hold"))]);
        apply(&mut db, 4, vec![version(1, "second", b"subject")]);
        let source = &db.state.tables[&table()];
        let images = source.rows[&rtdb_value::place::row_key(b"one", &[1])].iter()
            .filter_map(|event| event.stored_row(&source.def))
            .map(|row| Value::Binary(rtdb_typed::erase::held_image(&row))).collect::<BTreeSet<_>>();

        let hold_unit = rtdb_typed::erase::hold_unit(b"legal");
        let mut held = Query { shape: Shape::UnitRows { project: Projection::All, limit: 10, after: None }, ..text() };
        held.predicate.table = held_table().table;
        held.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(hold_unit.clone()) });
        let read = |db: &MemoryDatabase, query: &Query, scope: &ReaderScope, at| {
            complete(db.read(std::slice::from_ref(query), at, scope, 1 << 20, db.cut().system_time, None))
                .unwrap().result.answers.remove(0).answer
        };
        let held_rows = |db: &MemoryDatabase, scope: &ReaderScope| {
            let Answer::Rows { rows, resume: None } = read(db, &held, scope, None) else { panic!("held rows") };
            rows
        };
        let mut previous = held.clone();
        previous.predicate.filter = Some(Filter::Contains {
            column: Column::Units, value: Value::Binary(rtdb_typed::erase::hold_unit(b"other-hold")),
        });

        let before = db.cut().basis.position();
        let ordinary = Query { shape: Shape::Count, ..text() };
        assert_eq!(read(&db, &ordinary, &scope(b"one"), Some(before)), Answer::Count(1));
        let Answer::Rows { rows, .. } = read(&db, &previous, &scope(b"other-hold"), None) else { panic!("held rows") };
        assert_eq!(rows.len(), 1);

        assert!(held_rows(&db, &scope(b"legal")).is_empty());
        apply(&mut db, 5, vec![erase(closed, hold(b"legal"))]);
        assert_eq!(read(&db, &ordinary, &scope(b"one"), None), Answer::Count(0));
        assert_eq!(read(&db, &ordinary, &scope(b"one"), Some(before)), Answer::Count(0));
        assert!(held_rows(&db, &ReaderScope::PublicOnly).is_empty());
        assert!(held_rows(&db, &scope(b"one")).is_empty());
        assert!(held_rows(&db, &scope(b"other-hold")).is_empty());

        db.purge(Timestamp(6)).unwrap();
        let rows = held_rows(&db, &scope(b"legal"));
        assert_eq!(rows.len(), 2);
        assert_eq!(rows.iter().map(|(row, _)| row.columns[rtdb_typed::erase::HELD_IMAGE].clone()).collect::<BTreeSet<_>>(), images);
        for (row, _) in rows {
            assert_eq!(row.units, BTreeSet::from([hold_unit.clone(), open.clone()]));
        }
        let Answer::Rows { rows, .. } = read(&db, &previous, &scope(b"other-hold"), None) else { panic!("held rows") };
        assert!(rows.is_empty());

        apply(&mut db, 7, vec![erase(hold_unit, None)]);
        assert!(held_rows(&db, &scope(b"legal")).is_empty());
    }

    #[test]
    fn a_unit_page_resumes_exclusively_at_a_new_cut() {
        use rtdb_typed::filter::{Column, Filter};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "first", b"subject"), put(3, "third", b"subject"), put(4, "other", b"other")]);
        let mut query = Query { shape: Shape::UnitRows { project: Projection::All, limit: 1, after: None }, ..text() };
        query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(b"subject".to_vec()) });
        let read = |db: &MemoryDatabase, query: &Query| {
            let mut read = complete(db.read(std::slice::from_ref(query), None, &ReaderScope::Unrestricted, 1 << 20, db.cut().system_time, None)).unwrap();
            let Answer::Rows { rows, resume } = read.result.answers.remove(0).answer else { panic!("unit rows") };
            (read.cut.basis.position(), rows.into_iter().map(|(row, _)| row.id).collect::<Vec<_>>(), resume)
        };
        let (first_cut, ids, resume) = read(&db, &query);
        assert_eq!(ids, vec![vec![1]]);
        assert!(resume.is_some());
        apply(&mut db, 3, vec![put(0, "before the cursor", b"subject"), put(2, "second", b"subject")]);
        let Shape::UnitRows { after, .. } = &mut query.shape else { unreachable!() };
        *after = resume;
        let (next_cut, ids, resume) = read(&db, &query);
        assert!(next_cut > first_cut);
        assert_eq!(ids, vec![vec![2]]);
        let Shape::UnitRows { after, .. } = &mut query.shape else { unreachable!() };
        *after = resume;
        assert_eq!(read(&db, &query), (next_cut, vec![vec![3]], None));
    }

    #[test]
    fn primary_rows_resume_in_storage_order_at_fresh_and_pinned_cuts() {
        use rtdb_typed::filter::Keyset;
        use rtdb_value::place::row_key;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let with_place = |id, place: &[u8]| {
            let mut mutation = put(id, "row", b"subject");
            let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
            row.place = place.to_vec();
            mutation
        };
        apply(&mut db, 2, vec![with_place(1, b"aa"), with_place(3, b"z"), with_place(5, b"z")]);
        let read = |db: &MemoryDatabase, at, after| {
            let mut query = Query { shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after }, ..text() };
            query.predicate.places.clear();
            let instant = std::time::Instant::now();
            let clock = || instant;
            let mut read = complete(db.read(&[query], at, &ReaderScope::Unrestricted, 1 << 20, db.cut().system_time, Some(&clock)))
                .unwrap();
            let Answer::Rows { rows, resume } = read.result.answers.remove(0).answer else { panic!("primary rows") };
            assert_eq!(read.result.work[0].access, read::AccessPath::PrimaryKeySeek);
            assert_eq!(read.result.work[0].rows_examined, 2);
            (read.cut.basis.position(), rows[0].0.key(), resume)
        };
        let (cut, key, resume) = read(&db, None, None);
        assert_eq!(key, row_key(b"z", &[3]));
        assert_eq!(resume, Some(Keyset(vec![Value::Binary(key)])));
        apply(&mut db, 3, vec![with_place(0, b"z"), with_place(4, b"z")]);
        assert_eq!(read(&db, Some(cut), resume.clone()).1, row_key(b"z", &[5]));
        assert_eq!(read(&db, None, resume).1, row_key(b"z", &[4]));
    }

    #[test]
    fn unindexed_rows_refuse_an_order_that_needs_a_full_sort() {
        use rtdb_typed::filter::{Column, OrderKey};
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "z", b"subject"), put(2, "a", b"subject")]);
        let query = Query {
            shape: Shape::Rows {
                project: Projection::All, order: vec![OrderKey { column: Column::Field("body".into()), descending: false }],
                limit: 1, after: None,
            },
            ..text()
        };
        let refused = complete(db.read(&[query], None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(2), None))
            .err().expect("unindexed order refuses");
        assert_eq!(refused.code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
    }

    #[test]
    fn uniqueness_uses_the_final_overlay_and_checks_its_domain() {
        use rtdb_typed::submit::UniqueCondition;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
        apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: Visibility { column: rtdb_typed::model::PLACE.into() } }]);
        let condition = Mutation::RequireUnique(UniqueCondition {
            table: table(), index: "by_body".into(), place: b"one".to_vec(), values: vec![Value::Utf8("fox".into())],
        });
        let submit = |db: &mut MemoryDatabase, time, ops, visibility: &DecisionVisibility| {
            let request = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                guards: Vec::new(), alternative: None, within: None, ops,
            };
            db.submit(&request, [4; 32], visibility, Timestamp(i64::from(time)))
        };
        let writer = DecisionVisibility::unrestricted();
        assert_eq!(
            submit(&mut db, 2, vec![condition.clone(), put(1, "fox", b"u1"), put(2, "fox", b"u2")], &writer),
            Err(Refusal::Duplicate { table: table(), index: "by_body".into() }),
        );
        assert_eq!(db.cut().basis.position(), 1);

        apply(&mut db, 3, vec![put(1, "fox", b"u1")]);
        assert_eq!(submit(&mut db, 4, vec![condition.clone()], &ReaderScope::PublicOnly.for_decision()), Err(Refusal::ConstraintAboveWriter));
        let remove = Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1] };
        assert!(matches!(submit(&mut db, 5, vec![condition.clone(), put(2, "fox", b"u2"), remove], &writer), Ok(Evidence::Applied { .. })));
        assert!(matches!(submit(&mut db, 6, vec![condition, put(3, "fox", b"u3")], &writer), Err(Refusal::Duplicate { .. })));
    }

    #[test]
    fn uniqueness_selects_and_replays_the_receipt_arm_at_ordering() {
        use rtdb_typed::submit::{Alternative, Branch, Condition, SubmitSite, UniqueCondition};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
        apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: Visibility { column: rtdb_typed::model::PLACE.into() } }]);
        let unique = UniqueCondition {
            table: table(), index: "by_body".into(), place: b"one".to_vec(), values: vec![Value::Utf8("fox".into())],
        };
        let request = |retry, id| Submit {
            database_id: LogId::of(DatabaseId([1; 16])).bytes(),
            retry_key: vec![retry; 16],
            guards: vec![],
            ops: vec![put(id, "fox", b"registration")],
            alternative: Some(Alternative {
                condition: Condition::RequireUnique(unique.clone()),
                on_false: vec![put(9, "registered", b"receipt")],
            }),
            within: None,
        };
        let writer = DecisionVisibility::unrestricted();
        let first = request(2, 1);
        assert!(matches!(db.submit(&first, [4; 32], &writer, Timestamp(2)),
            Ok(Evidence::Applied { branch: Branch::Primary, .. })));
        let duplicate = request(3, 2);
        let receipt = db.submit(&duplicate, [4; 32], &writer, Timestamp(3)).unwrap();
        assert!(matches!(receipt, Evidence::Applied { branch: Branch::Alternative, .. }));
        let probe = |id| Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![id] };
        assert!(matches!(apply(&mut db, 4, vec![probe(2)]), Evidence::Validated { .. }));
        assert!(matches!(apply(&mut db, 5, vec![probe(9)]), Evidence::Applied { .. }));
        apply(&mut db, 6, vec![probe(1)]);
        assert_eq!(db.submit(&duplicate, [4; 32], &writer, Timestamp(7)), Ok(receipt));
        assert_eq!(db.submit(&request(8, 3), [4; 32], &ReaderScope::PublicOnly.for_decision(), Timestamp(8)),
            Err(Refusal::ConstraintAboveWriter.at(SubmitSite::Condition)));
    }

    #[test]
    fn a_uniqueness_group_checks_every_tuple_before_selecting_and_recording_an_arm() {
        use rtdb_typed::submit::{Alternative, Branch, Condition, SubmitSite, UniqueCondition, UniqueGroup};
        use rtdb_value::labels::LabelScope;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
        apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: Visibility { column: rtdb_typed::model::PLACE.into() } }]);
        apply(&mut db, 2, vec![put(1, "fox", b"u1")]);
        let tuple = |place: &[u8], body: &str| UniqueCondition {
            table: table(), index: "by_body".into(), place: place.to_vec(), values: vec![Value::Utf8(body.into())],
        };
        let remove = Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1] };
        let request = |retry, tuples, ops| Submit {
            database_id: LogId::of(DatabaseId([1; 16])).bytes(), retry_key: vec![retry; 16], guards: vec![], ops,
            alternative: Some(Alternative {
                condition: Condition::RequireUniqueAll(UniqueGroup::new(tuples).unwrap()),
                on_false: vec![put(9, "registered", b"receipt")],
            }),
            within: None,
        };
        let writer = DecisionVisibility::unrestricted();
        let request_denied = request(3, vec![tuple(b"one", "fox"), tuple(b"other", "fox")], vec![put(2, "fox", b"u2")]);
        let scope = ReaderScope::scoped(LabelScope { read: [b"one".to_vec()].into(), write: [b"one".to_vec()].into() });
        assert_eq!(db.submit(&request_denied, [4; 32], &scope.for_decision(), Timestamp(3)),
            Err(Refusal::ConstraintAboveWriter.at(SubmitSite::Condition)));
        assert_eq!(db.cut().basis.position(), 2);

        let tuples = vec![tuple(b"one", "owl"), tuple(b"one", "fox")];
        let duplicate = request(4, tuples.clone(), vec![put(2, "fox", b"u2")]);
        let recorded = db.submit(&duplicate, [4; 32], &writer, Timestamp(4)).unwrap();
        assert!(matches!(recorded, Evidence::Applied { branch: Branch::Alternative, .. }));
        let replacement = request(5, tuples, vec![put(2, "fox", b"u2"), remove]);
        assert!(matches!(db.submit(&replacement, [4; 32], &writer, Timestamp(5)),
            Ok(Evidence::Applied { branch: Branch::Primary, .. })));
        assert_eq!(db.submit(&duplicate, [4; 32], &writer, Timestamp(6)), Ok(recorded));
    }

    #[test]
    fn describe_reports_stage_coverage_at_the_selected_cut() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(target) = definition() else { unreachable!() };
        let mut current = target.clone();
        current.indexes.clear();
        apply(&mut db, 1, vec![Mutation::Define(current.clone()), put(1, "fox", b"subject")]);
        let stage = Mutation::PrepareIndex {
            table: table(), def: target.clone(), lease: rtdb_typed::model::StageLease { owner: b"builder".to_vec(), expires_at_micros: 4 },
        };
        assert!(matches!(apply(&mut db, 2, vec![stage]), Evidence::Applied { .. }));
        apply(&mut db, 4, vec![put(2, "fox", b"subject")]);

        let describe: Query = read::Read::Describe { table: table() }.into();
        let at = |cut| {
            let answers = complete(db.read(std::slice::from_ref(&describe), cut, &ReaderScope::Unrestricted, 1 << 20, Timestamp(20), None))
                .unwrap().result.answers;
            let Answer::Described(answer) = answers.into_iter().next().unwrap().answer else { panic!("described") };
            answer
        };
        let historical = at(Some(2));
        assert_eq!(historical.def, current);
        assert!(historical.added.is_empty());
        assert_eq!(historical.staged, vec![read::DescribedStage {
            name: "body".into(), identity: rtdb_typed::index_projection::projection(&target, &target.indexes[0], &[]).unwrap().identity(),
            owner: b"builder".to_vec(), expires_at_micros: 4, coverage: SectionCoverage { held: 1, missing: 0, owners: 1 },
            stall_code: None,
        }]);
        assert!(at(None).staged.is_empty());
        assert!(complete(db.read(&[describe], None, &ReaderScope::PublicOnly, 1 << 20, Timestamp(20), None)).is_err());
    }

    fn text() -> Query {
        Query {
            predicate: Predicate { table: table(), places: BTreeSet::from([b"one".to_vec()]), families: BTreeSet::new(), valid: ValidSelect::All, filter: None },
            shape: Shape::Text { index: "body".into(), query: "fox".into(), project: Projection::All, limit: 20, after: None },
            staged: Default::default(),
            section_after: None,
        }
    }

    fn hits(db: &MemoryDatabase, at: Option<u64>) -> Vec<(Vec<u8>, rtdb_typed::model::F64)> {
        let read = complete(db.read(&[text()], at, &ReaderScope::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
        let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("ranked page") };
        page.rows.iter().map(|((row, _), score)| (row.id.clone(), *score)).collect()
    }

    #[test]
    fn report_work_changes_no_answers_cuts_cursors_witnesses_or_admission() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "fox", b"one"), put(2, "fox", b"two")]);
        let mut query = text();
        let Shape::Text { limit, .. } = &mut query.shape else { unreachable!() };
        *limit = 1;
        let mut count = query.clone();
        count.shape = Shape::Count;
        let queries = [query, count];
        let at = Some(db.cut().basis.position());
        let tick = std::time::Instant::now();
        let clock = || tick;
        let read = |budget, clock: Option<read::WorkClock<'_>>| complete(db.read(&queries, at, &ReaderScope::Unrestricted, budget, Timestamp(20), clock));

        let plain = read(1 << 20, None).unwrap();
        let profiled = read(1 << 20, Some(&clock)).unwrap();
        assert_eq!(profiled.cut, plain.cut);
        assert_eq!(profiled.result.answers, plain.result.answers);
        assert_eq!(profiled.witnesses, plain.witnesses);
        assert_eq!(profiled.recorded_answers, plain.recorded_answers);
        let Answer::Ranked(page) = &profiled.result.answers[0].answer else { panic!("expected text results") };
        assert!(page.resume.is_some());
        assert_eq!(
            read(0, None).err().unwrap().code.name,
            read(0, Some(&clock)).err().unwrap().code.name,
        );
        let [text, count] = profiled.result.work.as_slice() else { panic!("expected reports in request order") };
        assert_eq!((text.access, text.index.as_deref()), (read::AccessPath::Text, Some("body")));
        assert_eq!((text.rows_examined, text.rows_returned), (2, 1));
        assert_eq!(text.member_roots, 0);
        assert_eq!((count.access, count.index.as_deref()), (read::AccessPath::PlaceSeek, None));
        assert_eq!((count.rows_examined, count.rows_returned), (2, 0));
        assert_eq!(count.member_roots, 0);
    }

    #[test]
    fn report_work_counts_distinct_admitted_place_set_roots_without_matching_rows() {
        use rtdb_typed::filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector};
        use rtdb_typed::submit::Instant;
        use rtdb_value::labels::{LabelScope, Visibility};

        let mut root = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut data) = definition() else { unreachable!() };
        data.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } });
        let registry = TableName::new("app", "registry").unwrap();
        let def = TableDef {
            table: registry.clone(),
            columns: vec![
                ColumnDef { name: "rank".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
                ColumnDef { name: "destination".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
                ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
            ],
            indexes: vec![IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["rank".into(), "destination".into()] } }],
            valid_time: true, expires: false, place_by: None,
        };
        apply(&mut root, 1, vec![Mutation::Define(data), Mutation::DefineGoverned { def, visibility: Visibility { column: "label".into() } }]);
        let grant = |member: &[u8], label: &[u8], unit: &[u8], rank, from| Mutation::Put {
            table: registry.clone(),
            row: PutRow {
                id: format!("grant-{rank}").into_bytes(), place: b"registry".to_vec(), units: BTreeSet::from([unit.to_vec()]),
                valid_from: Some(Instant::At(from)), valid_to: Some(Instant::At(from + 10)), expires: None,
                columns: BTreeMap::from([
                    ("rank".into(), Term::Value(Value::Int64(rank))),
                    ("destination".into(), Term::Value(Value::Binary(member.to_vec()))),
                    ("label".into(), Term::Value(Value::Binary(label.to_vec()))),
                ]),
            },
        };
        let Mutation::Put { table: data_table, mut row } = put(1, "fox", b"data") else { unreachable!() };
        row.place = b"tenant\0data".to_vec();
        apply(&mut root, 2, vec![
            Mutation::Put { table: data_table, row },
            grant(b"tenant\0data", b"clear", b"one", 1, 0),
            grant(b"tenant\0empty", b"clear", b"two", 2, 0),
            grant(b"tenant\0hidden", b"private", b"three", 3, 0),
            grant(b"tenant\0erased", b"clear", b"erase", 4, 0),
        ]);
        apply(&mut root, 3, vec![grant(b"tenant\0empty", b"clear", b"two", 5, 10)]);
        let query = Query {
            predicate: Predicate {
                table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"tenant".to_vec()]),
                valid: ValidSelect::All,
                filter: Some(Filter::PlaceSet { membership: IndexedMembership {
                    registry: MembershipRegistry {
                        table: registry, index: "ordered".into(), place: b"registry".to_vec(),
                        valid: Some(ValidSelect::All), member_column: "destination".into(),
                    },
                    selector: MembershipSelector::Range { lower: None, upper: None },
                }, residual: None }),
            },
            shape: Shape::Count, staged: Default::default(), section_after: None,
        };
        let scope = ReaderScope::scoped(LabelScope { read: BTreeSet::from([b"clear".to_vec()]), write: BTreeSet::new() });
        let fork = root.fork([2; 16], root.cut().basis.position(), [8; 32], None).unwrap();
        let at = Some(fork.cut().basis.position());
        let tick = std::time::Instant::now();
        let clock = || tick;
        let read = |scope: &ReaderScope| {
            complete(fork.read(std::slice::from_ref(&query), at, scope, 1 << 20, Timestamp(4), Some(&clock)))
                .unwrap().result
        };
        assert_eq!(read(&ReaderScope::Unrestricted).work[0].member_roots, 4);
        assert_eq!(read(&scope).work[0].member_roots, 3);

        apply(&mut root, 4, vec![Mutation::Erase(EraseUnits {
            units: BTreeSet::from([b"erase".to_vec()]), permit: [9; 32], hold: None,
        })]);
        let masked = read(&scope);
        assert_eq!(masked.answers[0].answer, Answer::Count(1));
        assert_eq!(masked.work[0].member_roots, 2);
    }

    #[test]
    fn disabling_work_leaves_the_report_unallocated_and_does_not_read_the_work_clock() {
        use std::{sync::atomic::{AtomicU64, Ordering}, time::{Duration, Instant}};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "fox", b"one")]);
        let reads = AtomicU64::new(0);
        let start = Instant::now();
        let clock = || start + Duration::from_nanos(reads.fetch_add(1, Ordering::Relaxed));
        let query = [text()];
        let read = |enabled: bool| complete(db.read(&query, None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(20),
            enabled.then_some(&clock as read::WorkClock<'_>))).unwrap();

        let plain = read(false);
        assert_eq!(plain.result.work.capacity(), 0);
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        let profiled = read(true);
        assert!(reads.load(Ordering::Relaxed) >= 2);
        assert_eq!(profiled.result.work[0].serve_ns, 1);
    }

    // SHARD-v2 R60, RECONCILED-52 T2 (fixtures are guesses, unrun: the answer's rows are `(Row, _)` pairs). The version filled at commit
    // and the ordinal a request records within its commit order the requests of two commits.
    #[test]
    fn a_version_and_ordinal_index_orders_the_requests_of_two_commits() {
        use rtdb_typed::{filter::{Column, OrderKey}, model::WRITTEN_COLUMN};
        let request = |id: u8, ordinal: i64| {
            let Mutation::Put { table, mut row } = put(id, "request", b"subject") else { unreachable!() };
            row.columns.insert("ordinal".into(), Term::Value(Value::Int64(ordinal)));
            Mutation::Put { table, row }
        };
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
        def.indexes = vec![IndexDef { name: "by_commit".into(), kind: IndexKind::Ordered { columns: vec![WRITTEN_COLUMN.into(), "ordinal".into()] } }];
        def.validate().unwrap();
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        apply(&mut db, 2, vec![request(1, 1), request(2, 0)]);
        apply(&mut db, 3, vec![request(3, 1), request(4, 0)]);
        let mut query = text();
        let by = |name: &str| OrderKey { column: Column::Field(name.into()), descending: false };
        query.shape = Shape::Rows { project: Projection::All, order: vec![by(WRITTEN_COLUMN), by("ordinal")], limit: 20, after: None };
        let read = complete(db.read(&[query], None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
        let Answer::Rows { rows, .. } = &read.result.answers[0].answer else { panic!("rows") };
        let ids: Vec<u8> = rows.iter().map(|(row, _)| row.id[0]).collect();
        assert_eq!(ids, vec![2, 1, 4, 3], "the first commit's requests by ordinal, then the second's: (version, ordinal) is the submission order");
    }

    #[test]
    fn held_answer_handles_stay_fixed_width_and_lapse_at_the_floor() {
        use rtdb_typed::filter::{Filter, PlaceSetSelector, PlaceSetUnion};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let visibility = DecisionVisibility::unrestricted();
        apply(&mut db, 1, vec![definition()]);
        let union = PlaceSetUnion::new((0..2048).map(|id| {
            PlaceSetSelector::ExactDestination(format!("destination-{id:08}").into_bytes())
        })).unwrap();
        let mut query = Query { shape: Shape::Count, ..text() };
        query.predicate.places.clear();
        query.predicate.filter = Some(Filter::PlaceSetUnion { union, residual: None });
        let capture = |db: &MemoryDatabase, query| {
            complete(db.read(&[query], None, &ReaderScope::Unrestricted, 1 << 24, db.cut().system_time, None))
                .unwrap().recorded_answers.into_iter().next().flatten().unwrap()
        };
        let narrow = capture(&db, Query { shape: Shape::Count, ..text() });
        let broad = capture(&db, query);
        assert_eq!(broad.sealed.len(), narrow.sealed.len());
        assert_eq!(broad.recipe.len(), narrow.recipe.len());
        let handle = TokenSealer::new(db.id).open::<AnswerReadToken>(0, &db.key, &broad.sealed).unwrap();
        assert_eq!(handle.len(), AnswerHandle::WIDTH);
        assert!(db.answers.lock().unwrap()[&AnswerHandle::from_bytes(&handle).unwrap()].body.len() > 16 * 1024);
        let live = db.open_recorded_answer(&broad.sealed, &broad.recipe, &BTreeSet::new()).unwrap();
        assert_eq!(live.into_live_witness(|_| Ok(())).unwrap().0.selection().places.len(), 2048);

        let submit = |db: &mut MemoryDatabase, retry, observation: AnswerObservation| {
            let request = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(),
                retry_key: vec![retry; 16], ops: Vec::new(), alternative: None, within: None,
                guards: vec![observation.guard()],
            };
            db.submit(&request, [4; 32], &visibility, Timestamp(i64::from(retry)))
        };
        assert!(matches!(submit(&mut db, 2, broad.clone()), Ok(Evidence::Validated { .. })));
        let staged = Query {
            shape: Shape::Rows { project: rtdb_typed::query::Projection::All, order: Vec::new(), limit: 1, after: None },
            ..text()
        };
        let unrelated = capture(&db, staged);
        assert_eq!(submit(&mut db, 3, AnswerObservation {
            sealed: broad.sealed.clone(), recipe: unrelated.recipe,
        }), Err(Refusal::InvalidReadWitness));

        apply(&mut db, 4, vec![put(1, "unrelated", b"subject")]);
        db.reclaim(db.cut().basis.version()).unwrap();
        assert_eq!(submit(&mut db, 5, broad), Err(Refusal::InvalidReadWitness));
    }

    #[test]
    fn a_wide_read_recipe_round_trips_into_an_ordered_memory_guard() {
        use rtdb_typed::filter::{Column, Compare, Filter};
        use rtdb_index::read_token::READ_ENVELOPE_BYTES;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let mut query = Query { shape: Shape::Count, ..text() };
        query.predicate.filter = Some(Filter::Compare {
            column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("x".repeat(3 << 20)),
        });
        let read = complete(db.read(&[query], None, &ReaderScope::Unrestricted, 1 << 24, Timestamp(1), None)).unwrap();
        let answer = read.recorded_answers.into_iter().next().flatten().unwrap();
        assert!(answer.recipe.len() > rtdb_typed::submit::SUBMIT_ENVELOPE.max_bytes_per_operation as usize);
        assert!(answer.recipe.len() <= READ_ENVELOPE_BYTES);
        let request = Submit {
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: vec![2; 16], guards: vec![answer.guard()], ops: Vec::new(), alternative: None, within: None,
        };
        assert!(matches!(db.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(2)),
            Ok(Evidence::Validated { .. })));
    }

    #[test]
    fn a_held_answer_lapses_only_when_erasure_reaches_its_admitted_units() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let mut outside = put(2, "outside", b"unrelated");
        let Mutation::Put { row, .. } = &mut outside else { unreachable!() };
        row.place = b"two".to_vec();
        apply(&mut db, 2, vec![put(1, "inside", b"selected"), outside]);

        let query = Query { shape: Shape::Count, ..text() };
        let read = complete(db.read(&[query], None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
        let guard = read.recorded_answers.into_iter().next().flatten().unwrap().guard();
        let erase = |unit: &[u8]| Mutation::Erase(EraseUnits {
            units: BTreeSet::from([unit.to_vec()]), permit: [1; 32], hold: None,
        });
        let submit = |db: &mut MemoryDatabase, time: u8| {
            let request = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                guards: vec![guard.clone()], ops: Vec::new(), alternative: None, within: None,
            };
            db.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
        };
        apply(&mut db, 3, vec![erase(b"unrelated")]);
        assert!(matches!(submit(&mut db, 4), Ok(Evidence::Validated { .. })));
        apply(&mut db, 5, vec![erase(b"selected")]);
        assert_eq!(submit(&mut db, 6), Err(Refusal::InvalidReadWitness));
    }

    #[test]
    fn answer_guard_compares_the_count_after_a_matching_write() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.indexes[0].kind = IndexKind::Ordered { columns: vec!["body".into()] };
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        apply(&mut db, 2, vec![put(1, "before", b"subject")]);
        let query = Query { shape: Shape::Count, ..text() };
        let read = complete(db.read(&[query], None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
        let sealed = read.recorded_answers.into_iter().next().flatten().unwrap();
        let check = |db: &mut MemoryDatabase, time, sealed: AnswerObservation| {
            let request = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                guards: vec![sealed.guard()], ops: Vec::new(), alternative: None, within: None,
            };
            db.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
        };
        apply(&mut db, 3, vec![put(1, "after", b"subject")]);
        assert!(matches!(check(&mut db, 4, sealed.clone()), Ok(Evidence::Validated { .. })));
        apply(&mut db, 5, vec![put(2, "another", b"subject")]);
        assert_eq!(check(&mut db, 6, sealed.clone()), Err(Refusal::AssertFailed { guard: 0 }));
        let mut invalid = sealed;
        *invalid.sealed.last_mut().unwrap() ^= 1;
        assert_eq!(check(&mut db, 7, invalid), Err(Refusal::InvalidReadWitness));
    }

    #[test]
    fn a_spatial_answer_guard_replays_the_scored_page_after_its_logical_cursor() {
        use rtdb_typed::{model::F64, query::SpatialArea};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
        def.indexes = vec![IndexDef {
            name: "by_point".into(),
            kind: IndexKind::Spatial { column: "point".into(), partition_fields: Vec::new() },
        }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let point = |id, lon| {
            let Mutation::Put { table, mut row } = put(id, "point", b"subject") else { unreachable!() };
            row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(lon), lat: F64(0.0) }));
            Mutation::Put { table, row }
        };
        apply(&mut db, 2, vec![point(1, 0.0), point(2, 1.0), point(3, 2.0)]);
        let scope = ReaderScope::Unrestricted;
        let mut query = Query {
            shape: Shape::Spatial {
                index: "by_point".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
                project: Projection::Columns(["body".to_owned()].into_iter().collect()), limit: 1, after: None,
            },
            ..text()
        };
        let at = db.cut().basis.position();
        let read = |db: &MemoryDatabase, query| complete(db.read(&[query], Some(at), &scope, 1 << 20, Timestamp(2), None)).unwrap();
        let first = read(&db, query.clone());
        let Answer::Ranked(page) = &first.result.answers[0].answer else { panic!("expected a ranked page") };
        assert_eq!((page.rows[0].0).0.id, vec![1]);
        let Shape::Spatial { after, .. } = &mut query.shape else { unreachable!() };
        *after = page.resume.clone();
        assert!(after.is_some());
        let second = read(&db, query);
        let Answer::Ranked(page) = &second.result.answers[0].answer else { panic!("expected a ranked continuation page") };
        assert_eq!((page.rows[0].0).0.id, vec![2]);
        let seal = second.recorded_answers.into_iter().next().flatten().unwrap();
        let judge = |db: &mut MemoryDatabase, time| {
            let request = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                guards: vec![seal.clone().guard()], ops: Vec::new(), alternative: None, within: None,
            };
            db.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
        };

        apply(&mut db, 3, vec![point(1, 0.0), point(2, 1.0), point(4, 3.0)]);
        assert!(matches!(judge(&mut db, 4), Ok(Evidence::Validated { .. })));
        apply(&mut db, 5, vec![point(2, 1.5)]);
        assert_eq!(judge(&mut db, 6), Err(Refusal::AssertFailed { guard: 0 }));
    }

    #[test]
    fn an_embedded_ranked_guard_resumes_between_valid_slices_in_a_family() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.valid_time = true;
        let note = |place: &[u8], from, to, body| {
            let Mutation::Put { table, mut row } = put(1, body, b"subject") else { unreachable!() };
            row.place = place.to_vec();
            row.valid_from = Some(Instant::At(from));
            row.valid_to = Some(Instant::At(to));
            Mutation::Put { table, row }
        };
        let place = b"team\0first";
        apply(&mut db, 1, vec![Mutation::Define(def), note(place, 10, 40, "fox")]);
        apply(&mut db, 2, vec![note(place, 20, 30, "owl")]);
        let scope = ReaderScope::Unrestricted;
        let mut query = text();
        query.predicate.places.clear();
        query.predicate.families.insert(b"team".to_vec());
        let Shape::Text { limit, .. } = &mut query.shape else { unreachable!() };
        *limit = 1;
        let at = Some(db.cut().basis.position());
        let read = |db: &MemoryDatabase, query| complete(db.read(&[query], at, &scope, 1 << 20, Timestamp(2), None)).unwrap();
        let first = read(&db, query.clone());
        let Answer::Ranked(page) = &first.result.answers[0].answer else { panic!("ranked page"); };
        assert_eq!(page.rows[0].0.0.valid.from, 10);
        let Shape::Text { after, .. } = &mut query.shape else { unreachable!() };
        *after = page.resume.clone();
        let next = read(&db, query);
        let Answer::Ranked(page) = &next.result.answers[0].answer else { panic!("ranked continuation"); };
        assert_eq!(page.rows[0].0.0.valid.from, 30);
        let guard = next.recorded_answers.into_iter().next().unwrap().unwrap().guard();
        let check = |db: &mut MemoryDatabase, time: u8| {
            let submit = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                guards: vec![guard.clone()], ops: Vec::new(), alternative: None, within: None,
            };
            db.submit(&submit, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
        };
        // Recreate both indexed documents at newer versions without changing the corpus or the ranked slices.
        apply(&mut db, 3, vec![note(place, 10, 40, "fox")]);
        apply(&mut db, 4, vec![note(place, 20, 30, "owl")]);
        assert!(matches!(check(&mut db, 5), Ok(Evidence::Validated { .. })));
        apply(&mut db, 6, vec![note(b"team\0other", 10, 20, "fox fox")]);
        assert_eq!(check(&mut db, 7), Err(Refusal::AssertFailed { guard: 0 }));
    }

    #[test]
    fn an_exact_vector_answer_guard_compares_the_ranked_continuation() {
        vector_answer_guard(rtdb_typed::query::Nearness::Exact, ReaderScope::Unrestricted);
    }

    #[test]
    fn a_scoped_flat_vector_answer_guard_compares_an_approximate_continuation() {
        use rtdb_value::labels::LabelScope;

        vector_answer_guard(
            rtdb_typed::query::Nearness::Approximate { recall: rtdb_typed::model::F64(0.9) },
            ReaderScope::scoped(LabelScope { read: [b"one".to_vec()].into(), write: BTreeSet::new() }),
        );
    }

    fn vector_answer_guard(mode: rtdb_typed::query::Nearness, scope: ReaderScope) {
        use rtdb_typed::{model::F32, query::Nearness};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "vector".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None });
        def.indexes = vec![IndexDef {
            name: "by_vector".into(),
            kind: IndexKind::Vector { column: "vector".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default() },
        }];
        let definition = if mode == Nearness::Exact {
            Mutation::Define(def)
        } else {
            Mutation::DefineGoverned { def, visibility: Visibility { column: rtdb_typed::model::PLACE.into() } }
        };
        apply(&mut db, 1, vec![definition]);
        let vector = |id, x, y| {
            let Mutation::Put { table, mut row } = put(id, "point", b"subject") else { unreachable!() };
            row.columns.insert("vector".into(), Term::Value(Value::Vector(vec![F32(x), F32(y)])));
            Mutation::Put { table, row }
        };
        apply(&mut db, 2, vec![vector(1, 1.0, 0.0), vector(2, 0.0, 1.0), vector(3, -1.0, 0.0)]);
        let at = db.cut().basis.position();
        let mut query = Query {
            shape: Shape::Vector {
                index: "by_vector".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(mode),
                project: Projection::Columns(["body".to_owned()].into_iter().collect()), limit: 1, after: None,
            },
            ..text()
        };
        let read = |db: &MemoryDatabase, query| complete(db.read(&[query], Some(at), &scope, 1 << 20, Timestamp(2), None)).unwrap();
        let first = read(&db, query.clone());
        let Answer::Nearest { page, served } = &first.result.answers[0].answer else { panic!("expected an exact vector page") };
        assert!(served.exact);
        assert_eq!(served.mode, mode);
        if mode != Nearness::Exact {
            assert!(complete(db.read(&[query.clone()], Some(at), &ReaderScope::Unrestricted, 1 << 20, Timestamp(2), None))
                .unwrap().recorded_answers[0].is_some());
        }
        assert_eq!((page.rows[0].0).0.id, vec![1]);
        let Shape::Vector { after, .. } = &mut query.shape else { unreachable!() };
        *after = page.resume.clone();
        assert!(after.is_some());
        let next = read(&db, query);
        let Answer::Nearest { page, .. } = &next.result.answers[0].answer else { panic!("expected a continuation") };
        assert_eq!((page.rows[0].0).0.id, vec![2]);
        let seal = next.recorded_answers.into_iter().next().flatten().unwrap();
        let visibility = scope.for_decision();
        let judge = |db: &mut MemoryDatabase, time| {
            let request = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                guards: vec![seal.clone().guard()], ops: Vec::new(), alternative: None, within: None,
            };
            db.submit(&request, [4; 32], &visibility, Timestamp(i64::from(time)))
        };
        apply(&mut db, 3, vec![vector(1, 2.0, 0.0), vector(2, 0.0, 2.0)]);
        assert!(matches!(judge(&mut db, 4), Ok(Evidence::Validated { .. })));
        apply(&mut db, 5, vec![vector(3, 1.0, 1.0)]);
        assert_eq!(judge(&mut db, 6), Err(Refusal::AssertFailed { guard: 0 }));
    }

    #[test]
    fn ordered_section_guards_track_each_page_at_its_captured_cursor() {
        use rtdb_typed::filter::{Column, Compare, Filter, OrderKey};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        def.indexes = vec![IndexDef { name: "by_ordinal".into(), kind: IndexKind::Ordered { columns: vec!["ordinal".into()] } }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let indexed = |number: usize, body| {
            let Mutation::Put { table, mut row } = put(1, body, b"subject") else { unreachable!() };
            row.id = u32::try_from(number).unwrap().to_be_bytes().to_vec();
            row.columns.insert("ordinal".into(), Term::Value(Value::Int64(i64::try_from(number).unwrap())));
            Mutation::Put { table, row }
        };
        let stop = read::SECTION_PAGE_WORK;
        for (batch, start) in (0..stop).step_by(64).enumerate() {
            let rows = (start..(start + 64).min(stop)).map(|n| indexed(n, "skip")).collect();
            apply(&mut db, u8::try_from(batch + 2).unwrap(), rows);
        }
        apply(&mut db, 80, vec![indexed(stop, "keep")]);
        let mut query = Query {
            shape: Shape::Rows {
                project: Projection::All, order: vec![OrderKey { column: Column::Field("ordinal".into()), descending: false }],
                limit: 1, after: None,
            },
            ..text()
        };
        query.predicate.filter = Some(Filter::Compare {
            column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("keep".into()),
        });
        let at = db.cut().basis.position();
        let read = |db: &MemoryDatabase, query| complete(db.read(&[query], Some(at), &ReaderScope::Unrestricted, 1 << 26, Timestamp(90), None)).unwrap();
        let first = read(&db, query.clone());
        let Answer::SectionRows { rows, resume } = &first.result.answers[0].answer else { panic!("expected a section page") };
        assert!(rows.is_empty());
        query.section_after = Some(resume.clone());
        let first_seal = first.recorded_answers.into_iter().next().flatten().unwrap();
        let second = read(&db, query);
        let Answer::Rows { rows, resume: None } = &second.result.answers[0].answer else { panic!("expected a complete continuation") };
        let key = u32::try_from(stop).unwrap().to_be_bytes().to_vec();
        assert_eq!(rows[0].0.id, key);
        let second_seal = second.recorded_answers.into_iter().next().flatten().unwrap();
        let judge = |db: &mut MemoryDatabase, time, sealed: AnswerObservation| {
            let request = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                guards: vec![sealed.guard()], ops: Vec::new(), alternative: None, within: None,
            };
            db.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
        };
        apply(&mut db, 91, vec![indexed(stop, "keep")]);
        assert!(matches!(judge(&mut db, 92, first_seal.clone()), Ok(Evidence::Validated { .. })));
        assert!(matches!(judge(&mut db, 93, second_seal.clone()), Ok(Evidence::Validated { .. })));
        apply(&mut db, 94, vec![indexed(stop, "skip")]);
        assert!(matches!(judge(&mut db, 95, first_seal.clone()), Ok(Evidence::Validated { .. })));
        assert_eq!(judge(&mut db, 96, second_seal), Err(Refusal::AssertFailed { guard: 0 }));
        apply(&mut db, 97, vec![indexed(0, "keep")]);
        assert_eq!(judge(&mut db, 98, first_seal), Err(Refusal::AssertFailed { guard: 0 }));
    }

    #[test]
    fn answer_guards_require_a_signed_membership_dependency() {
        use rtdb_typed::filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector};

        let mut query = Query { shape: Shape::Count, ..text() };
        assert!(RecordedAnswer::can_record(&query));
        query.predicate.places.clear();
        query.predicate.families.insert(b"one".to_vec());
        query.predicate.filter = Some(Filter::PlaceSet {
            membership: IndexedMembership {
                registry: MembershipRegistry {
                    table: table(), index: "membership".into(), place: b"registry".to_vec(),
                    valid: None, member_column: "member".into(),
                },
                selector: MembershipSelector::Group(Vec::new()),
            },
            residual: None,
        });
        let Mutation::Define(def) = definition() else { unreachable!() };
        let answer = read::TypedAnswer {
            def, visibility_column: None, uncovered_fields: BTreeSet::new(), answer: Answer::Count(0), section_footprint: None, row_erasure: None, count_contributors: None,
        };
        let db = MemoryDatabase::create([1; 16], [9; 32]);
        let scope = ReaderScope::Unrestricted;
        let cut = db.cut();
        let erased = BTreeSet::new();
        let source = source::MemorySections::new(db.id, cut, &scope, &db.state, &db.state.carries, &erased);
        let mut budget = source::Budget::new(usize::MAX);
        assert!(complete(RecordedAnswer::record(&source, &mut budget, &BTreeMap::new(), cut, 0, &scope, &query, &answer))
            .unwrap().is_none());
    }

    #[test]
    fn held_count_redemption_binds_scope_recipe_and_only_committed_occurrences() {
        use rtdb_typed::count_contributors::Request;
        use rtdb_typed::query::Staged;
        use rtdb_value::labels::LabelScope;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(def) = definition() else { unreachable!() };
        apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: Visibility { column: rtdb_typed::model::PLACE.into() } }]);
        apply(&mut db, 2, vec![put(1, "release", b"subject"), put(2, "replaced", b"superseded"), census_put(b"other", 3, b"secret")]);
        let staged = Staged::new(vec![Row {
            id: vec![2], place: b"one".to_vec(), valid: ValidTime::ALWAYS, expires: None,
            units: BTreeSet::from([b"draft".to_vec()]),
            columns: BTreeMap::from([("body".into(), Value::Utf8("staged release".into()))]),
        }], Vec::new()).unwrap();
        let mut query = Query { shape: Shape::Count, staged, ..text() };
        query.predicate.places.insert(b"other".to_vec());
        let scope = ReaderScope::scoped(LabelScope { read: BTreeSet::from([b"one".to_vec()]), write: BTreeSet::new() });
        let at = db.cut().basis.position();
        let read = |db: &MemoryDatabase, query, cut, scope: &ReaderScope| {
            complete(db.read(&[query], Some(cut), scope, 1 << 20, Timestamp(4), None))
        };
        let observed = read(&db, query.clone(), at, &scope).unwrap();
        assert_eq!(observed.result.answers[0].answer, Answer::Count(2));
        assert!(observed.result.answers[0].count_contributors.is_none());
        let held = observed.recorded_answers.into_iter().next().flatten().unwrap();
        query.shape = Shape::CountContributors(Request {
            handle: held.sealed, answer_recipe: held.recipe, columns: BTreeSet::from(["body".into()]), offset: 0,
        });
        let page = read(&db, query.clone(), at, &scope).unwrap().result.answers.remove(0).count_contributors.unwrap();
        assert_eq!(page.next_offset, None);
        let [retained, staged] = page.contributors.as_slice() else { panic!("two contributors") };
        assert_eq!(retained.label.as_deref(), Some(b"one".as_slice()));
        assert_eq!(retained.units, BTreeSet::from([b"subject".to_vec()]));
        assert_eq!(retained.columns["body"], Value::Utf8("release".into()));
        assert_eq!(retained.occurrence.as_ref().unwrap().position, at);
        assert_eq!(staged.units, BTreeSet::from([b"draft".to_vec()]));
        assert!(staged.occurrence.is_none());
        assert!(read(&db, query.clone(), at, &ReaderScope::Unrestricted).is_err());
        assert!(read(&db, query.clone(), at - 1, &scope).is_err());
        let mut tampered = query.clone();
        let Shape::CountContributors(request) = &mut tampered.shape else { unreachable!() };
        *request.answer_recipe.last_mut().unwrap() ^= 1;
        assert!(read(&db, tampered, at, &scope).is_err());

        let erase = |unit: &[u8]| Mutation::Erase(EraseUnits {
            units: [unit.to_vec()].into(), permit: [1; 32], hold: None,
        });
        apply(&mut db, 3, vec![erase(b"secret")]);
        assert!(read(&db, query.clone(), at, &scope).is_ok());
        apply(&mut db, 4, vec![erase(b"subject")]);
        assert!(read(&db, query.clone(), at, &scope).is_err());
        db.reclaim(db.cut().basis.version()).unwrap();
        assert!(read(&db, query, at, &scope).is_err());
    }

    #[test]
    fn complete_count_combines_section_fragments_and_witnesses_the_last_contributor() {
        use rtdb_typed::filter::{Column, Compare, Filter};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        def.indexes = vec![IndexDef {
            name: "by_ordinal_body".into(),
            kind: IndexKind::Ordered { columns: vec!["ordinal".into(), "body".into()] },
        }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let indexed = |number: usize, unit: &[u8]| {
            let Mutation::Put { table, mut row } = put(1, "selected", unit) else { unreachable!() };
            row.id = u32::try_from(number).unwrap().to_be_bytes().to_vec();
            row.columns.insert("ordinal".into(), Term::Value(Value::Int64(number as i64)));
            Mutation::Put { table, row }
        };
        let limit = read::SECTION_PAGE_WORK;
        for (batch, start) in (0..=limit).step_by(64).enumerate() {
            apply(&mut db, u8::try_from(batch + 2).unwrap(), (start..(start + 64).min(limit + 1))
                .map(|number| indexed(number, b"unit")).collect());
        }
        let mut query = Query { shape: Shape::Count, ..text() };
        query.predicate.filter = Some(Filter::Compare {
            column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("selected".into()),
        });
        let scope = ReaderScope::Unrestricted;
        let read = |db: &MemoryDatabase, query| complete(db.read(&[query], None, &scope, 1 << 26, Timestamp(90), None)).unwrap();
        let project = |mut query: Query, held: &AnswerObservation, offset| {
            query.shape = Shape::CountContributors(rtdb_typed::count_contributors::Request {
                handle: held.sealed.clone(), answer_recipe: held.recipe.clone(), columns: BTreeSet::from(["body".into()]), offset,
            });
            complete(db.read(&[query], Some(db.cut().basis.position()), &scope, 1 << 26, Timestamp(90), None))
                .unwrap().result.answers.remove(0).count_contributors.unwrap()
        };
        let fragment = read(&db, query.clone());
        let Answer::SectionAggregate { fragment: AggregateFragment::Count(count), resume: Some(resume) } = &fragment.result.answers[0].answer
            else { panic!("expected a Count fragment") };
        assert_eq!(*count, limit as u64);
        let first = project(query.clone(), fragment.recorded_answers[0].as_ref().unwrap(), 0);
        assert_eq!(first.contributors.len(), rtdb_typed::count_contributors::PAGE_OCCURRENCES);
        assert_eq!(first.next_offset, Some(rtdb_typed::count_contributors::PAGE_OCCURRENCES as u64));
        let last = project(query.clone(), fragment.recorded_answers[0].as_ref().unwrap(), limit as u64 - 1);
        assert_eq!(last.contributors[0].id, ((limit - 1) as u32).to_be_bytes());
        assert_eq!(last.next_offset, None);

        let continuation = Query { section_after: Some(resume.clone()), ..query.clone() };
        let final_fragment = read(&db, continuation.clone());
        let last = project(continuation, final_fragment.recorded_answers[0].as_ref().unwrap(), 0);
        assert_eq!(last.contributors[0].id, (limit as u32).to_be_bytes());
        assert_eq!(last.next_offset, None);
        query.shape = Shape::CompleteCount;
        let merged = read(&db, query.clone());
        assert_eq!(merged.result.answers[0].answer, Answer::Count(limit as u64 + 1));
        let merged_tail = project(query, merged.recorded_answers[0].as_ref().unwrap(), limit as u64 - 1);
        assert_eq!(merged_tail.contributors.len(), 2);
        assert_eq!(merged_tail.contributors[1], last.contributors[0]);
        let registration = db.register_positioned_witness(merged.witnesses[0].as_ref().unwrap(), &scope).unwrap();
        apply(&mut db, 91, vec![indexed(limit, b"replacement")]);
        assert_eq!(db.witness_changes(&registration, &scope, Timestamp(91)).unwrap(), Some(db.cut().basis.version()));
    }

    #[test]
    fn complete_groups_redeem_a_value_witness_beyond_the_inline_cap() {
        use rtdb_typed::query::Measure;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
        def.indexes = vec![IndexDef { name: "by_ordinal".into(), kind: IndexKind::Ordered { columns: vec!["ordinal".into()] } }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let indexed = |number: usize, subject: &[u8], place: &[u8]| {
            let Mutation::Put { table, mut row } = put(1, "selected", subject) else { unreachable!() };
            row.id = u32::try_from(number).unwrap().to_be_bytes().to_vec();
            row.place = place.to_vec();
            row.columns.insert("ordinal".into(), Term::Value(Value::Int64(number as i64)));
            Mutation::Put { table, row }
        };
        let limit = read::SECTION_PAGE_WORK;
        for (batch, start) in (0..=limit).step_by(64).enumerate() {
            let rows = (start..(start + 64).min(limit + 1)).map(|number| indexed(number, b"unit", b"one"));
            apply(&mut db, u8::try_from(batch + 2).unwrap(), rows.collect());
        }
        let query = Query { shape: Shape::CompleteGroups { group_by: vec!["ordinal".into()], measures: vec![Measure::Count] }, ..text() };
        let scope = ReaderScope::Unrestricted;
        let read = complete(db.read(&[query], None, &scope, 1 << 26, Timestamp(90), None)).unwrap();
        let Answer::Groups(groups) = &read.result.answers[0].answer else { panic!("expected complete groups") };
        assert_eq!(groups.len(), limit + 1);
        assert_eq!(groups.last().unwrap().key, [Value::Int64(limit as i64)]);
        assert!(read.witnesses[0].is_none());
        let held = read.recorded_answers[0].as_ref().unwrap();
        assert!(db.register_held_witness(&held.sealed, None, &scope, true).is_err());
        let registration = db.register_held_witness(&held.sealed, Some(&held.recipe), &scope, true).unwrap();
        assert!(registration.0.evidence.footprint().summary_section().is_some());
        apply(&mut db, 91, vec![indexed(limit, b"unit", b"outside")]);
        assert_eq!(db.witness_changes(&registration, &scope, Timestamp(91)).unwrap(), None);
        apply(&mut db, 92, vec![indexed(limit, b"replacement", b"one")]);
        assert_eq!(db.witness_changes(&registration, &scope, Timestamp(92)).unwrap(), Some(db.cut().basis.version()));
    }

    #[test]
    fn aggregate_answer_guards_replay_signed_prefix_pages_and_their_continuations() {
        use rtdb_typed::query::{Measure, MeasureFragment};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        def.indexes = vec![IndexDef { name: "by_ordinal".into(), kind: IndexKind::Ordered { columns: vec!["ordinal".into()] } }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let id = |number: usize| (number as u32).to_be_bytes().to_vec();
        let indexed = |number: usize, body| {
            let Mutation::Put { table, mut row } = put(1, body, b"subject") else { unreachable!() };
            row.id = id(number);
            row.columns.insert("ordinal".into(), Term::Value(Value::Int64(number as i64)));
            Mutation::Put { table, row }
        };
        let stop = read::SECTION_PAGE_WORK;
        for (batch, start) in (0..stop + 2).step_by(64).enumerate() {
            let rows = (start..(start + 64).min(stop + 2)).map(|n| indexed(n, "original")).collect();
            apply(&mut db, u8::try_from(batch + 2).unwrap(), rows);
        }
        let at = db.cut().basis.position();
        let mut query = Query {
            shape: Shape::Aggregate { group_by: vec!["ordinal".into()], measures: vec![Measure::Sum("ordinal".into())] },
            ..text()
        };
        let at_cut = |query| complete(db.read(&[query], Some(at), &ReaderScope::Unrestricted, 1 << 26, Timestamp(90), None)).unwrap();
        let first = at_cut(query.clone());
        let Answer::SectionAggregate { fragment: AggregateFragment::Groups(groups), resume: Some(resume) } = &first.result.answers[0].answer
            else { panic!("expected a partial aggregate page"); };
        assert_eq!(groups.len(), stop);
        query.section_after = Some(resume.clone());
        let continued = at_cut(query);
        let Answer::SectionAggregate { fragment: AggregateFragment::Groups(groups), resume: None } = &continued.result.answers[0].answer
            else { panic!("expected the final aggregate fragment"); };
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].measures, [MeasureFragment::IntegerSum(stop as i128)]);
        let first = first.recorded_answers.into_iter().next().flatten().unwrap();
        let continued = continued.recorded_answers.into_iter().next().flatten().unwrap();
        let judge = |db: &mut MemoryDatabase, time, observed: &AnswerObservation| {
            db.submit(&Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                guards: vec![observed.clone().guard()], ops: Vec::new(), alternative: None, within: None,
            }, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
        };
        apply(&mut db, 91, vec![indexed(1, "replacement"), indexed(stop + 1, "replacement")]);
        assert!(matches!(judge(&mut db, 92, &first), Ok(Evidence::Validated { .. })));
        assert!(matches!(judge(&mut db, 93, &continued), Ok(Evidence::Validated { .. })));
        let Mutation::Put { table, mut row } = indexed(stop + 1, "replacement") else { unreachable!() };
        row.columns.insert("ordinal".into(), Term::Value(Value::Int64((stop + 2) as i64)));
        apply(&mut db, 94, vec![Mutation::Put { table, row }]);
        assert_eq!(judge(&mut db, 95, &continued), Err(Refusal::AssertFailed { guard: 0 }));
        assert!(matches!(judge(&mut db, 96, &first), Ok(Evidence::Validated { .. })));
    }

    #[test]
    fn answer_guard_replays_the_staged_overlay_and_its_expiry() {
        use rtdb_typed::query::Staged;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = true;
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        apply(&mut db, 2, vec![put(1, "base", b"base"), put(2, "hidden", b"base")]);
        let staged = Staged::new(vec![Row {
            id: vec![1], place: b"one".to_vec(), units: BTreeSet::from([b"draft".to_vec()]),
            valid: ValidTime::ALWAYS, expires: Some(6),
            columns: BTreeMap::from([("body".into(), Value::Utf8("draft".into()))]),
        }], vec![(b"one".to_vec(), vec![2])]).unwrap();
        let query = [Query {
            shape: Shape::Rows { project: Projection::All, order: Vec::new(), limit: 20, after: None },
            staged,
            ..text()
        }];
        let read = |db: &MemoryDatabase, time| complete(db.read(&query, None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(time), None)).unwrap();
        let initial = read(&db, 2);
        let Answer::Rows { rows, resume: None } = &initial.result.answers[0].answer else { panic!("a complete row page"); };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0.columns["body"], Value::Utf8("draft".into()));
        let sealed = initial.recorded_answers.into_iter().next().flatten().unwrap();
        let check = |db: &mut MemoryDatabase, time, sealed: AnswerObservation| {
            let request = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                guards: vec![sealed.guard()], ops: Vec::new(), alternative: None, within: None,
            };
            db.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
        };
        apply(&mut db, 3, vec![put(1, "replacement", b"base"), put(2, "still hidden", b"base")]);
        assert!(matches!(check(&mut db, 4, sealed), Ok(Evidence::Validated { .. })));
        let sealed = read(&db, 4).recorded_answers.into_iter().next().flatten().unwrap();
        assert_eq!(check(&mut db, 6, sealed), Err(Refusal::AssertFailed { guard: 0 }));
    }

    #[test]
    fn reservation_waits_are_fifo_and_lapse_without_applying() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]).with_reservation_limits(reservation::Limits {
            outstanding: std::num::NonZeroU32::new(2).unwrap(), attempt_lease_micros: std::num::NonZeroU64::new(10).unwrap(),
        });
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "initial", b"subject")]);
        let database_id = LogId::of(DatabaseId(db.id)).bytes();
        let predicate = text().predicate;
        let visibility = DecisionVisibility::unrestricted();
        let writer = [4; 32];
        let early = Requirement::clauses(&[[[5; 32]]], |set| set).unwrap();
        let late = Requirement::clauses(&[[[6; 32]]], |set| set).unwrap();
        let conflict = |db: &mut MemoryDatabase, time: u8| {
            let request = Submit {
                database_id, retry_key: vec![time; 16], guards: vec![Guard::Absent { predicate: predicate.clone() }],
                ops: Vec::new(), alternative: None, within: None,
            };
            let SubmitOrder::Conflict { previous, .. } = db.submit_ordered(
                &request, writer, &visibility, Timestamp(i64::from(time)), &reservation::Order::default(),
            ) else { panic!("expected a caller guard conflict"); };
            previous
        };
        let previous = conflict(&mut db, 3);
        let first = db.reserve_after_conflict(previous, early.clone(), Timestamp(3), Timestamp(9)).unwrap();
        assert_eq!((first.lapse, first.count, first.lease_micros), (Timestamp(9), 1, 6));
        let previous = conflict(&mut db, 4);
        let second = db.reserve_after_conflict(previous, late.clone(), Timestamp(4), Timestamp(20)).unwrap();
        assert_eq!((second.lapse, second.lease_micros), (Timestamp(14), 10));
        let write = |key| Submit {
            database_id, retry_key: vec![key; 16], guards: Vec::new(),
            ops: vec![put(1, "changed", b"subject")], alternative: None, within: None,
        };
        let early_yield = reservation::Order { attempt: Some(&second.ticket), standing: Standing::new(early.sets(), |set| set.tokens()).unwrap() };
        let later_yield = reservation::Order { attempt: Some(&first.ticket), standing: Standing::new(late.sets(), |set| set.tokens()).unwrap() };
        let neither = reservation::Order::default();
        let predecessor = db.cut();
        assert!(matches!(db.submit_ordered(&write(5), writer, &visibility, Timestamp(5), &early_yield),
            SubmitOrder::Deferred { until: Timestamp(9) }));
        assert_eq!(db.cut(), predecessor);
        assert!(matches!(db.submit_ordered(&write(6), writer, &visibility, Timestamp(6), &neither), SubmitOrder::Settled(_)));
        assert!(matches!(db.submit_ordered(&write(7), writer, &visibility, Timestamp(7), &later_yield), SubmitOrder::Settled(_)));
        assert!(matches!(db.submit_ordered(&write(5), writer, &visibility, Timestamp(8), &early_yield), SubmitOrder::Settled(_)));
        let previous = conflict(&mut db, 9);
        let lapsed = db.reserve_after_conflict(previous, Requirement::Public, Timestamp(9), Timestamp(11)).unwrap();
        assert!(matches!(db.submit(&write(11), writer, &visibility, Timestamp(10)),
            Err(Refusal::ReservationDeferred { until: Timestamp(11) })));
        let predecessor = db.cut();
        let order = reservation::Order { attempt: Some(&lapsed.ticket), standing: Default::default() };
        assert!(matches!(db.submit_ordered(&write(10), writer, &visibility, Timestamp(11), &order),
            SubmitOrder::ReservationRefused(reservation::Refusal::Expired)));
        assert_eq!(db.cut(), predecessor);
        assert!(matches!(db.submit_ordered(&write(5), writer, &visibility, Timestamp(15), &early_yield), SubmitOrder::Settled(_)));
        assert_eq!(db.cut(), predecessor);
    }

    #[test]
    fn a_reservation_uses_the_signed_group_of_the_conflicting_answer() {
        use rtdb_typed::filter::{Column, Compare, Filter};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]).with_reservation_limits(reservation::Limits {
            outstanding: std::num::NonZeroU32::new(1).unwrap(), attempt_lease_micros: std::num::NonZeroU64::new(10).unwrap(),
        });
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        apply(&mut db, 2, vec![put(1, "kept", b"subject")]);
        let mut query = Query { shape: Shape::Count, ..text() };
        query.predicate.filter = Some(Filter::Compare {
            column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("kept".into()),
        });
        let read = complete(db.read(&[query], None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
        assert_eq!(read.result.answers[0].answer, Answer::Count(1));
        let sealed = read.recorded_answers.into_iter().next().flatten().unwrap();
        apply(&mut db, 3, vec![put(2, "kept", b"subject")]);
        let database_id = LogId::of(DatabaseId(db.id)).bytes();
        let request = Submit {
            database_id, retry_key: vec![4; 16], guards: vec![sealed.guard()], ops: Vec::new(), alternative: None, within: None,
        };
        let visibility = DecisionVisibility::unrestricted();
        let SubmitOrder::Conflict { previous, .. } = db.submit_ordered(
            &request, [4; 32], &visibility, Timestamp(4), &reservation::Order::default(),
        ) else { panic!("expected an answer conflict"); };
        let class = Requirement::clauses(&[[[5; 32]]], |set| set).unwrap();
        db.reserve_after_conflict(previous, class.clone(), Timestamp(4), Timestamp(9)).unwrap();
        let order = reservation::Order { attempt: None, standing: Standing::new(class.sets(), |set| set.tokens()).unwrap() };
        let write = |id, body| Submit {
            database_id, retry_key: vec![id; 16], guards: Vec::new(), ops: vec![put(id, body, b"subject")],
            alternative: None, within: None,
        };
        assert!(matches!(db.submit_ordered(&write(5, "other"), [6; 32], &visibility, Timestamp(5), &order), SubmitOrder::Settled(_)));
        assert!(matches!(db.submit_ordered(&write(6, "kept"), [6; 32], &visibility, Timestamp(6), &order),
            SubmitOrder::Deferred { until: Timestamp(9) }));
    }

    #[test]
    fn a_retract_preserves_both_outer_slices_and_earlier_system_cuts() {
        use rtdb_typed::submit::Instant;
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.valid_time = true;
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let Mutation::Put { table: written, mut row } = put(1, "fox", b"subject") else { unreachable!() };
        row.valid_from = Some(Instant::At(1));
        row.valid_to = Some(Instant::At(15));
        apply(&mut db, 2, vec![Mutation::Put { table: written, row }]);
        let before = db.cut().basis.position();
        let result = apply(&mut db, 3, vec![Mutation::Retract {
            table: table(), place: b"one".to_vec(), id: vec![1],
            from: Some(Instant::CommitTime { plus_micros: 2 }), to: Some(Instant::At(10)),
        }]);
        assert!(matches!(result, Evidence::Applied { .. }));
        let valid = |cut, at| {
            let mut query = text();
            query.predicate.valid = ValidSelect::At(at);
            query.shape = Shape::Rows { project: Projection::All, order: Vec::new(), limit: 20, after: None };
            let read = complete(db.read(&[query], cut, &ReaderScope::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
            let Answer::Rows { rows, .. } = &read.result.answers[0].answer else { panic!("rows") };
            rows.len()
        };
        assert_eq!((valid(None, 4), valid(None, 5), valid(None, 9), valid(None, 10)), (1, 0, 0, 1));
        assert_eq!(valid(Some(before), 5), 1);
    }

    #[test]
    fn answer_guard_compares_complete_groups_with_or_without_a_section() {
        use rtdb_typed::query::Measure;
        for indexed in [false, true] {
            let mut db = MemoryDatabase::create([1; 16], [9; 32]);
            let Mutation::Define(mut def) = definition() else { unreachable!() };
            if indexed {
                def.indexes[0].kind = IndexKind::Ordered { columns: vec!["body".into()] };
            } else {
                def.indexes.clear();
            }
            apply(&mut db, 1, vec![Mutation::Define(def)]);
            apply(&mut db, 2, vec![put(1, "original", b"subject")]);
            let query = Query {
                shape: Shape::Aggregate { group_by: vec!["body".into()], measures: vec![Measure::Count] },
                ..text()
            };
            let read = complete(db.read(&[query], None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
            let sealed = read.recorded_answers.into_iter().next().flatten().unwrap();
            let check = |db: &mut MemoryDatabase, time| {
                let request = Submit {
                    database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                    guards: vec![sealed.clone().guard()], ops: Vec::new(), alternative: None, within: None,
                };
                db.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
            };
            apply(&mut db, 3, vec![put(1, "original", b"replacement")]);
            assert!(matches!(check(&mut db, 4), Ok(Evidence::Validated { .. })));
            apply(&mut db, 5, vec![put(1, "changed", b"replacement")]);
            assert_eq!(check(&mut db, 6), Err(Refusal::AssertFailed { guard: 0 }));
        }
    }

    #[test]
    fn a_custody_duty_fires_and_completes_after_its_source_closes_and_its_payload_erases() {
        use rtdb_typed::duty::{self, DutyAddress};
        use rtdb_history::row_deadline::RowRange;

        for fire_before_erase in [false, true] {
            let table = TableName::new("app", "duties").unwrap();
            let address = DutyAddress::new(table.clone(), b"custody".to_vec(), uuid::Uuid::from_u128(42)).unwrap();
            let unit = b"source".to_vec();
            let mut family = MemoryDatabase::create([1; 16], [9; 32]);
            apply(&mut family, 1, vec![definition(), Mutation::Define(duty::definition(table.clone()))]);
            let birth = family.cut().basis.position();
            let mut source = family.fork([2; 16], birth, [8; 32], None).unwrap();
            let mut custody = family.fork([3; 16], birth, [7; 32], None).unwrap();
            apply(&mut source, 2, vec![put(1, "source", &unit)]);
            let enrollment = address.enrollment(b"private work".to_vec(), [unit.clone()].into(), 5).unwrap();
            let mut ops = enrollment.rows.into_iter().map(|row| Mutation::Put { table: table.clone(), row: PutRow {
                id: row.id, place: row.place, units: row.units, valid_from: None, valid_to: None, expires: None,
                columns: row.columns.into_iter().map(|(name, value)| (name, Term::Value(value))).collect(),
            } }).collect::<Vec<_>>();
            ops.push(Mutation::RowDeadline(enrollment.deadline));
            let request = Submit { database_id: LogId::of(DatabaseId(custody.id)).bytes(), retry_key: vec![3; 16],
                guards: vec![enrollment.guard], alternative: None, within: None, ops };
            let visibility = DecisionVisibility::unrestricted();
            let Evidence::Applied { row_deadlines, .. } = custody.submit(&request, [4; 32], &visibility, Timestamp(3)).unwrap()
                else { panic!("expected an applied enrollment"); };
            let event_id = row_deadlines[0].armed.unwrap().event_id;
            let enrolled = custody.cut().basis.position();
            let query = address.query();
            let read = |db: &MemoryDatabase, at| complete(db.read(std::slice::from_ref(&query), at, &ReaderScope::Unrestricted, 1 << 20, Timestamp(8), None)).unwrap();
            let before = read(&custody, Some(enrolled));
            let Answer::Rows { rows, .. } = &before.result.answers[0].answer else { panic!("expected duty rows"); };
            assert_eq!(rows.len(), 2);
            assert!(rows.iter().any(|(row, _)| row.columns.get(duty::PAYLOAD) == Some(&Value::Binary(b"private work".to_vec()))));

            source.seal().unwrap();
            let table_ref = table.table_ref();
            let range = || RowRange { table: Some(&table_ref), start: b"", end: None };
            if fire_before_erase {
                custody.fire_due_deadlines(Timestamp(5)).unwrap();
                assert_eq!(custody.fired_deadlines(range(), None, 1).unwrap()[0].slot.armed.event_id, event_id);
            }
            let Evidence::Applied { erasures, .. } = apply(&mut family, if fire_before_erase { 6 } else { 4 }, vec![
                Mutation::Erase(EraseUnits { units: [unit].into(), permit: [1; 32], hold: None }),
            ]) else { panic!("expected an applied family erase"); };
            assert_eq!(erasures.len(), 1);
            let after = read(&custody, Some(enrolled));
            let Answer::Rows { rows, .. } = &after.result.answers[0].answer else { panic!("expected the surviving wake"); };
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].0.id, address.row_ids()[0]);

            custody.fire_due_deadlines(Timestamp(7)).unwrap();
            let pending = custody.fired_deadlines(range(), None, 1).unwrap();
            assert_eq!(pending[0].slot.armed.event_id, event_id);
            assert_eq!(DutyAddress::from_deadline(table.clone(), &pending[0].row.row_key, &pending[0].role), Some(address.clone()));
            let mut finish = Submit { retry_key: vec![8; 16], guards: vec![address.completion_guard(&rows[0].0, enrolled).unwrap()],
                ops: address.row_ids().into_iter().map(|id| Mutation::Delete { table: table.clone(), place: address.place().to_vec(), id }).collect(), ..request };
            let Evidence::Applied { cancelled, .. } = custody.submit(&finish, [4; 32], &visibility, Timestamp(8)).unwrap()
                else { panic!("expected an applied completion"); };
            assert_eq!(cancelled[0].armed.event_id, event_id);
            assert!(custody.fired_deadlines(range(), None, 0).unwrap().is_empty());
            finish.retry_key = vec![9; 16];
            assert_eq!(custody.submit(&finish, [4; 32], &visibility, Timestamp(9)), Err(Refusal::AssertFailed { guard: 0 }));
        }
    }

    #[test]
    fn memory_fired_deadlines_keep_their_id_until_acknowledged_and_rekey_on_restore() {
        use bytes::Bytes;
        use rtdb_history::row_deadline::{Edit, RowRange, restored_deadline_event_id};
        use rtdb_typed::submit::{Key, RowDeadlineAddress, RowDeadlineEdit};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let table = table().table_ref();
        let edit = |id, edit| Mutation::RowDeadline(RowDeadlineEdit {
            address: RowDeadlineAddress {
                key: Key { table: table.clone(), bytes: Bytes::from(rtdb_value::place::row_key(b"one", &[id])) },
                role: "expire".into(),
            },
            edit,
        });
        let Evidence::Applied { row_deadlines, .. } = apply(&mut db, 2, vec![
            put(2, "fox", b"two"), edit(2, Edit::Set { at_micros: 4 }),
            put(1, "fox", b"one"), edit(1, Edit::Set { at_micros: 4 }),
        ]) else { panic!("armed") };
        let event = row_deadlines[1].armed.unwrap().event_id;
        let birth = db.cut();
        let rows = RowRange { table: Some(&table), start: &[], end: None };
        db.fire_due_deadlines(Timestamp(3)).unwrap();
        assert!(db.fired_deadlines(rows, None, 0).unwrap().is_empty());

        db.fire_due_deadlines(Timestamp(4)).unwrap();
        db.fire_due_deadlines(Timestamp(5)).unwrap();
        let first = &db.fired_deadlines(rows, None, 1).unwrap()[0];
        assert_eq!(first.row.row_key, rtdb_value::place::row_key(b"one", &[1]));
        assert_eq!(first.slot.armed.event_id, event);
        assert_eq!(first.slot.fired_at_micros, 4);
        let after = first.key();
        let second = db.fired_deadlines(rows, Some(&after), 1).unwrap();
        assert_eq!(second[0].row.row_key, rtdb_value::place::row_key(b"one", &[2]));
        assert_eq!(db.cut(), birth);

        apply(&mut db, 5, vec![edit(1, Edit::Cancel { event_id: event })]);
        assert_eq!(db.fired_deadlines(rows, None, 0).unwrap(), second);
        let marker = db.restore(birth.basis.position(), Timestamp(6)).unwrap();
        assert!(db.fired_deadlines(rows, None, 0).unwrap().is_empty());
        db.fire_due_deadlines(Timestamp(7)).unwrap();
        let rekeyed = db.fired_deadlines(rows, None, 0).unwrap();
        assert_eq!(rekeyed.len(), 2);
        let replacement = restored_deadline_event_id(event, marker.basis.position(), birth.basis.position());
        assert_ne!(replacement, event);
        assert_eq!(rekeyed[0].slot.armed.event_id, replacement);
        assert_eq!(rekeyed[0].slot.fired_at_micros, 7);

        let stale_ack = Submit {
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![8; 16],
            guards: Vec::new(), alternative: None, within: None,
            ops: vec![edit(1, Edit::Cancel { event_id: event })],
        };
        assert_eq!(db.submit(&stale_ack, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(8)),
            Err(Refusal::RowDeadline { mutation: 0 }));
        assert_eq!(db.cut(), marker);
        assert_eq!(db.fired_deadlines(rows, None, 0).unwrap(), rekeyed);
    }

    #[test]
    fn memory_reaction_edits_share_the_decision_and_deadline_slots() {
        use rtdb_typed::submit::reaction::{ReactionAddress, ReactionInterest, ReactionMutation};
        use rtdb_history::row_deadline::{REACTION_PURPOSE, RowRange};
        use rtdb_value::error::{ConflictKind, ForbiddenKind};
        use uuid::Uuid;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let id = Uuid::from_u128(73);
        let interest = ReactionInterest::new(id, table(), None, None).unwrap();
        let table = table().table_ref();
        let prefix = ReactionAddress::prefix(id);
        let rows = RowRange { table: Some(&table), start: &prefix, end: None };
        let request = |retry, ops| Submit {
            database_id: LogId::of(DatabaseId([1; 16])).bytes(), retry_key: vec![retry; 16],
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        let visibility = DecisionVisibility::unrestricted();
        let enroll = request(2, vec![
            put(1, "one", b"u"), put(2, "two", b"u"), Mutation::Reaction(ReactionMutation::Enroll(interest)),
        ]);
        let restricted = db.submit(&enroll, [4; 32], &ReaderScope::PublicOnly.for_decision(), Timestamp(2));
        assert!(matches!(restricted, Err(Refusal::Reaction(error)) if error.is(&Kind::Forbidden(ForbiddenKind::PermissionDenied))));
        let receipt = db.submit(&enroll, [4; 32], &visibility, Timestamp(2)).unwrap();
        assert!(matches!(&receipt, Evidence::Applied { .. }));
        assert_eq!(db.submit(&enroll, [4; 32], &visibility, Timestamp(2)).unwrap(), receipt);
        let first = db.cut().basis.version();
        db.fire_due_deadlines(Timestamp(2)).unwrap();
        let fired = db.fired_deadlines(rows, None, 0).unwrap();
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].role, REACTION_PURPOSE);
        let event = fired[0].slot.armed.event_id;

        let advance = |event, through| Mutation::Reaction(ReactionMutation::Advance { interest: id, place: b"one".to_vec(), event, through });
        let handler = request(3, vec![advance(event, first), put(3, "handler write", b"u")]);
        let foreign = db.submit(&handler, [5; 32], &visibility, Timestamp(3));
        assert!(matches!(foreign, Err(Refusal::Reaction(error)) if error.is(&Kind::Forbidden(ForbiddenKind::PermissionDenied))));
        assert!(matches!(db.submit(&handler, [4; 32], &visibility, Timestamp(3)).unwrap(), Evidence::Applied { .. }));
        assert!(db.fired_deadlines(rows, None, 0).unwrap().is_empty());
        db.fire_due_deadlines(Timestamp(3)).unwrap();
        let fired = db.fired_deadlines(rows, None, 0).unwrap();
        assert_eq!(fired.len(), 1);
        assert_ne!(fired[0].slot.armed.event_id, event);

        let before = db.cut();
        let stale = request(4, vec![advance(event, before.basis.version()), put(4, "unapplied", b"u")]);
        let refused = db.submit(&stale, [4; 32], &visibility, Timestamp(4));
        assert!(matches!(refused, Err(Refusal::Reaction(error)) if error.is(&Kind::Conflict(ConflictKind::Conflict))));
        assert_eq!(db.cut(), before);
        assert_eq!(db.fired_deadlines(rows, None, 0).unwrap(), fired);

        apply(&mut db, 5, vec![put(5, "withdrawal write", b"u"), Mutation::Reaction(ReactionMutation::Withdraw(id))]);
        db.fire_due_deadlines(Timestamp(5)).unwrap();
        assert!(db.fired_deadlines(rows, None, 0).unwrap().is_empty());
        db.restore(before.basis.position(), Timestamp(6)).unwrap();
        assert_eq!(db.fired_deadlines(rows, None, 0).unwrap(), fired);
        let mut child = db.fork([2; 16], db.cut().basis.position(), [8; 32], None).unwrap();
        child.fire_due_deadlines(Timestamp(6)).unwrap();
        let inherited = child.fired_deadlines(rows, None, 0).unwrap();
        assert_eq!(inherited.len(), 1);
        assert_ne!(inherited[0].slot.armed.event_id, fired[0].slot.armed.event_id);
    }

    #[test]
    fn memory_selective_fork_materializes_rows_and_sections_with_their_origins() {
        use rtdb_history::fork_filter::{ForkFilterEntry, ForkIdRange};
        use rtdb_value::place::Selector;

        let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
        let mut control = MemoryDatabase::create([3; 16], [7; 32]);
        apply(&mut parent, 1, vec![definition()]);
        apply(&mut control, 1, vec![definition()]);
        apply(&mut parent, 2, vec![put(1, "fox", b"one"), put(2, "fox fox fox", b"two")]);
        apply(&mut control, 2, vec![put(1, "fox", b"one")]);
        let cap = parent.cut().basis.position();
        apply(&mut parent, 3, vec![put(1, "later", b"one")]);
        let filter = ForkFilter::new(vec![ForkFilterEntry::new(
            table().table_ref(), Selector::Places([b"one".to_vec()].into()),
            Some(ForkIdRange::new(vec![1], Some(vec![2])).unwrap()),
        ).unwrap()]).unwrap();
        let child = parent.fork([2; 16], cap, [8; 32], Some(&filter)).unwrap();

        assert_eq!(hits(&child, None), hits(&control, None));
        let answer = complete(child.read(&[text()], None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
        let Answer::Ranked(page) = &answer.result.answers[0].answer else { panic!("ranked page") };
        let ((row, origin), _) = &page.rows[0];
        assert_eq!(row.id, [1]);
        assert_eq!(origin, &AdapterOrigin::Committed { database: Some(parent.id), position: cap });

        let ctx = DecisionVisibility::unrestricted();
        let mut child = child;
        let mut predicate = text().predicate;
        predicate.filter = Some(rtdb_typed::filter::Filter::Compare {
            column: rtdb_typed::filter::Column::Id, op: rtdb_typed::filter::Compare::Eq, value: Value::Id(vec![2]),
        });
        let submit = Submit {
            database_id: LogId::of(DatabaseId(child.id)).bytes(), retry_key: vec![4; 16],
            guards: vec![Guard::Absent { predicate }],
            alternative: None, within: None, ops: vec![put(3, "new", b"three")],
        };
        assert!(matches!(child.submit(&submit, [4; 32], &ctx, Timestamp(4)).unwrap(), Evidence::Applied { .. }));
    }

    #[test]
    fn memory_expired_keys_are_bounded_retained_and_ended_by_the_shared_sweep() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = true;
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let expiring = |id, expires| {
            let Mutation::Put { table, mut row } = put(id, "fox", b"one") else { unreachable!() };
            row.expires = Some(rtdb_typed::submit::Instant::At(expires));
            Mutation::Put { table, row }
        };
        apply(&mut db, 2, (0..=SWEEP_PAGE_SIZE as u8).map(|id| expiring(id, 10)).collect());
        apply(&mut db, 3, vec![expiring(0, 20)]);
        let basis = db.cut().basis.position();

        assert!(db.expired_keys(basis, Timestamp(9), None).unwrap().is_empty());
        let first = db.expired_keys(basis, Timestamp(10), None).unwrap();
        assert_eq!(first.len(), SWEEP_PAGE_SIZE);
        let last = db.expired_keys(basis, Timestamp(10), first.last()).unwrap();
        assert_eq!(last.len(), 1);
        assert!(db.expired_keys(basis, Timestamp(10), last.last()).unwrap().is_empty());

        let sweep = Submit::sweep(LogId::of(DatabaseId(db.id)).bytes(), basis, first.clone());
        db.submit(&sweep, rtdb_typed::submit::SWEEP_PRINCIPAL, &DecisionVisibility::unrestricted(), Timestamp(10)).unwrap();
        let now = db.cut().basis.position();
        assert_eq!(db.expired_keys(now, Timestamp(10), None).unwrap(), last);
        assert_eq!(db.expired_keys(basis, Timestamp(10), None).unwrap(), first);
        assert_eq!(db.expired_keys(now, Timestamp(20), last.last()).unwrap()[0].expires, 20);
        assert_eq!(hits(&db, None).iter().map(|(id, _)| id[0]).collect::<Vec<_>>(), [0]);
    }

    #[test]
    fn memory_replayed_applied_receipt_preserves_the_original_head_bytes() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let request = Submit {
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![1; 16],
            guards: Vec::new(), alternative: None, within: None, ops: vec![definition()],
        };
        let principal = [4; 32];
        let scope = DecisionVisibility::unrestricted();
        let original = db.submit(&request, principal, &scope, Timestamp(1)).unwrap();
        let Evidence::Applied { head, .. } = original else { panic!("applied evidence") };
        assert_eq!(head.cut.through, Version(1));
        assert_eq!(head.time, Some(Timestamp(1)));

        apply(&mut db, 2, vec![put(1, "newer", b"one")]);
        let latest = db.cut();
        db.reclaim(Version(latest.basis.position())).unwrap();
        let replayed = db.submit(&request, principal, &scope, Timestamp(3)).unwrap();
        assert_eq!(bincode::serialize(&replayed).unwrap(), bincode::serialize(&original).unwrap());
        assert_eq!(replayed.recorded(db.head_at(2, Some(Timestamp(2)))), original.recorded(head));
        assert_eq!(db.cut(), latest);
    }

    #[test]
    fn memory_changes_deliver_before_and_after_rows_in_commit_order() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let start = db.cut().basis.position();
        apply(&mut db, 2, vec![put(2, "other", b"private"), put(1, "original", b"private")]);
        apply(&mut db, 3, vec![put(1, "updated", b"private")]);
        let before_delete = db.cut().basis.position();
        apply(&mut db, 4, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1] }]);
        let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, ids_only: false };
        let scope = ReaderScope::Unrestricted;

        let query = Query {
            predicate: Predicate { table: table(), places: BTreeSet::from([b"one".to_vec()]), families: BTreeSet::new(), valid: ValidSelect::All, filter: None },
            shape: Shape::Rows { project: Projection::All, order: Vec::new(), limit: 10, after: None },
            staged: Default::default(), section_after: None,
        };
        let ids = |basis| {
            let read = complete(db.read(std::slice::from_ref(&query), basis, &scope, 1 << 20, Timestamp(4), None)).unwrap();
            let Answer::Rows { rows, resume: None } = &read.result.answers[0].answer else { panic!("a complete row page") };
            rows.iter().map(|(row, _)| row.id[0]).collect::<Vec<_>>()
        };
        assert_eq!(ids(Some(before_delete)), [1, 2]);
        assert_eq!(ids(None), [2]);

        let limits = ChangeLimits { groups: 2, ..ChangeLimits::default() };
        let Changes::Page { cursor, groups, .. } = db.changes(ChangeCursor::Commit(Version(start)), None, limits, &selection, &scope).unwrap()
            else { panic!("first change page") };
        assert_eq!(groups.iter().map(|group| group.at).collect::<Vec<_>>(), [Version(2), Version(3)]);
        assert_eq!(groups[0].events.iter().map(|event| event.change.id[0]).collect::<Vec<_>>(), [1, 2]);
        assert!(groups[0].events.iter().all(|event| event.change.before.is_empty()));
        let update = &groups[1].events[0].change;
        let ChangeAction::Put(after) = &update.action else { panic!("update after-image") };
        assert_eq!(update.before[0].columns["body"], Value::Utf8("original".into()));
        assert_eq!(after.columns["body"], Value::Utf8("updated".into()));
        assert!(update.before[0].units.is_empty() && after.units.is_empty());

        let Changes::Page { groups, .. } = db.changes(cursor, None, limits, &selection, &scope).unwrap()
            else { panic!("second change page") };
        let delete = &groups[0].events[0].change;
        assert_eq!(groups[0].at, Version(4));
        assert_eq!(delete.before, [after.clone()]);
        assert_eq!(delete.action, ChangeAction::Delete);
    }

    #[test]
    fn latest_family_rows_collapse_only_the_covered_cursor_interval() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "initial", b"a"), put(2, "independent", b"b")]);
        apply(&mut db, 3, vec![put(1, "replacement", b"a")]);
        apply(&mut db, 4, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1] }]);
        let rows = PlaceFamilyRows::new(table(), b"one".to_vec()).unwrap();
        let scope = ReaderScope::Unrestricted;
        let limits = ChangeLimits { groups: 2, ..Default::default() };
        let Changes::Page { cursor, groups, .. } = db.latest_rows(ChangeCursor::Commit(Version(1)), None, limits, &rows, &scope).unwrap()
            else { panic!("first page") };
        assert_eq!(cursor, ChangeCursor::Commit(Version(3)));
        assert_eq!(groups.iter().map(|group| group.at).collect::<Vec<_>>(), [Version(2), Version(3)]);
        assert_eq!(groups[0].events.len(), 1);
        assert_eq!(groups[0].events[0].change.id, [2]);
        assert_eq!(groups[1].events.len(), 1);
        let row = &groups[1].events[0].change;
        assert_eq!(row.id, [1]);
        assert!(row.before.is_empty());
        assert!(matches!(&row.action, ChangeAction::Put(row) if row.columns["body"] == Value::Utf8("replacement".into())));

        let Changes::Page { cursor, groups, .. } = db.latest_rows(cursor, None, limits, &rows, &scope).unwrap()
            else { panic!("resumed page") };
        assert_eq!(cursor, ChangeCursor::Commit(Version(4)));
        let [deleted] = groups[0].events.as_slice() else { panic!("one removal") };
        assert_eq!(deleted.change.action, ChangeAction::Delete);
        assert!(deleted.change.before.is_empty());
    }

    #[test]
    fn memory_changes_resume_inside_a_commit_after_erasure() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let Evidence::Applied { head, .. } =
            apply(&mut db, 2, vec![put(1, "first", b"erase"), put(2, "second", b"keep"), put(3, "third", b"keep")])
            else { panic!("applied submit") };
        let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, ids_only: false };
        let scope = ReaderScope::Unrestricted;
        let start = ChangeCursor::Commit(Version(1));
        let one = ChangeLimits { events: 1, ..ChangeLimits::default() };
        let Changes::Page { cursor, through, groups } = db.changes(start, Some(2), one, &selection, &scope).unwrap()
            else { panic!("first event") };
        let first = &groups[0].events[0];
        assert_eq!(first.receipt.commit, through.basis);
        assert_eq!(first.receipt.commit.version(), head.cut.through);
        assert_eq!(cursor, first.receipt.cursor());
        assert_eq!(first.change.id, [1]);

        let bytes = change_bytes(&first.change) as u32;
        let limit = ChangeLimits { bytes, ..ChangeLimits::default() };
        let Changes::Page { cursor: byte_cursor, .. } = db.changes(start, Some(2), limit, &selection, &scope).unwrap()
            else { panic!("byte-bounded event") };
        assert_eq!(byte_cursor, cursor);
        let too_small = ChangeLimits { bytes: bytes - 1, ..ChangeLimits::default() };
        assert!(db.changes(start, Some(2), too_small, &selection, &scope).is_err());

        apply(&mut db, 3, vec![Mutation::Erase(EraseUnits {
            units: BTreeSet::from([b"erase".to_vec()]), permit: [9; 32], hold: None,
        })]);
        let Changes::Page { groups, .. } = db.changes(start, Some(2), one, &selection, &scope).unwrap()
            else { panic!("redacted first event") };
        let redacted = &groups[0].events[0];
        assert_eq!(redacted.receipt, first.receipt);
        assert_eq!(redacted.change.action, ChangeAction::Erased);
        assert!(redacted.change.before.is_empty());

        let Changes::Page { groups, cursor: advanced, .. } = db.changes(cursor, Some(2), one, &selection, &scope).unwrap()
            else { panic!("second event") };
        assert_eq!(groups[0].events[0].change.id, [2]);
        assert_eq!(groups[0].events[0].receipt.ordinal.get(), 2);
        let Changes::Page { groups, cursor: end, .. } = db.changes(advanced, Some(2), one, &selection, &scope).unwrap()
            else { panic!("third event") };
        assert_eq!(groups[0].events[0].change.id, [3]);
        assert_eq!(end, ChangeCursor::Commit(Version(2)));
    }

    #[test]
    fn a_positioned_held_witness_drains_embedded_rows_before_invalidation() {
        use rtdb_typed::filter::{Column, Compare, Filter};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let scope = ReaderScope::Unrestricted;
        apply(&mut db, 1, vec![definition()]);
        let mut query = Query { shape: Shape::Count, ..text() };
        query.predicate.filter = Some(Filter::Compare {
            column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("match".into()),
        });
        let read = complete(db.read(&[query], None, &scope, 1 << 20, Timestamp(1), None)).unwrap();
        let answer = read.recorded_answers[0].as_ref().unwrap();
        assert!(db.register_held_witness(&answer.sealed, Some(&answer.recipe), &ReaderScope::PublicOnly, true)
            .err().unwrap().is(&AnswerReadToken::invalid().kind));

        apply(&mut db, 2, vec![put(1, "match", b"one"), put(2, "excluded", b"two"), put(3, "match", b"three")]);
        let watch = db.register_held_witness(&answer.sealed, Some(&answer.recipe), &scope, true).unwrap();
        let one = ChangeLimits { events: 1, ..ChangeLimits::default() };
        let page = |cursor| db.positioned_witness_changes(&watch, cursor, one, &scope, Timestamp(2)).unwrap();
        let WitnessChanges::Page(Changes::Page { cursor, groups, .. }) = page(ChangeCursor::Commit(Version(1)))
            else { panic!("first selected event") };
        assert_eq!(groups[0].events[0].change.id, [1]);
        assert_eq!(cursor, groups[0].events[0].receipt.cursor());
        let WitnessChanges::Page(Changes::Page { cursor, groups, .. }) = page(cursor)
            else { panic!("remaining events at the invalidating commit") };
        assert_eq!(groups[0].events[0].change.id, [3]);
        assert_eq!(groups[0].events[0].receipt.ordinal.get(), 3);
        assert_eq!(cursor, ChangeCursor::Commit(Version(2)));
        assert!(matches!(page(cursor), WitnessChanges::Invalidated(Version(2))));

        db.reclaim(Version(2)).unwrap();
        assert!(db.register_held_witness(&answer.sealed, Some(&answer.recipe), &scope, true)
            .err().unwrap().is(&AnswerReadToken::invalid().kind));
    }

    #[test]
    fn memory_reclaim_stops_at_live_hold_until_release() {
        use rtdb_history::history_pin::FeedHoldRequest;
        use rtdb_value::error::NotFoundKind;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "first fox", b"one")]);
        let held = db.cut();
        apply(&mut db, 3, vec![put(1, "second fox", b"one")]);

        let hold = FeedHoldRequest { database: DatabaseId(db.id), client_id: 7, after: Version(held.basis.position()), until: Timestamp(10) };
        let recorded = db.hold_feed(hold, b"reader", Timestamp(4)).unwrap();
        assert!(recorded.basis.position() > held.basis.position());
        assert_eq!(db.hold_feed(FeedHoldRequest { until: Timestamp(15), ..hold }, b"reader", Timestamp(5)).unwrap(), recorded);
        assert_eq!(db.hold_feed(hold, b"reader", Timestamp(6)).unwrap(), recorded);
        assert_eq!(db.cut().system_time, Timestamp(5));

        apply(&mut db, 20, vec![put(2, "third fox", b"two")]);
        db.witness_time(Timestamp(14));
        assert_eq!(db.reclaim(Version(db.cut().basis.position())).unwrap(), held);
        assert_eq!(hits(&db, Some(held.basis.position())).len(), 1);
        db.unhold_feed(7, b"another reader", Timestamp(21)).unwrap();
        assert_eq!(db.reclaim(Version(db.cut().basis.position())).unwrap(), held);

        db.unhold_feed(7, b"reader", Timestamp(21)).unwrap();
        let latest = db.cut();
        assert_eq!(db.reclaim(Version(latest.basis.position())).unwrap(), latest);
        let retired = complete(db.read(&[text()], Some(held.basis.position()), &ReaderScope::Unrestricted, 1 << 20, Timestamp(22), None)).err().unwrap();
        assert_eq!(retired.kind, Kind::NotFound(NotFoundKind::CutRetired));
    }

    #[test]
    fn memory_cursor_pin_warns_while_retained_and_advances_only_on_acknowledgement() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "first", b"one"), put(2, "second", b"two")]);
        let after = ChangeCursor::Commit(Version(1));
        let mut pin = db.enroll_cursor(after, 7, b"reader", Timestamp(3)).unwrap();
        let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, ids_only: false };
        let limits = ChangeLimits { events: 1, ..ChangeLimits::default() };
        let scope = ReaderScope::Unrestricted;
        let page = db.changes_held(&pin, after, Some(2), limits, &selection, &scope).unwrap();
        assert_eq!(page.pin_lapsing, None);
        let Changes::Page { cursor, .. } = page.changes else { panic!("first event page") };
        assert_eq!(db.reclaim(db.cut().basis.version()).unwrap().basis.version(), Version(1));

        db.advance_cursor_pin(&mut pin, cursor, Timestamp(4)).unwrap();
        assert_eq!(db.reclaim(db.cut().basis.version()).unwrap().basis.version(), Version(2));
        assert!(db.advance_cursor_pin(&mut pin, after, Timestamp(5)).is_err());
        db.witness_time(pin.warning_at());
        let page = db.changes_held(&pin, cursor, Some(2), limits, &selection, &scope).unwrap();
        let warning = page.pin_lapsing.expect("warning on the feed");
        assert_eq!(warning.cursor, cursor);
        assert!(warning.expires > pin.warning_at());
        db.advance_cursor_pin(&mut pin, ChangeCursor::Commit(Version(2)), Timestamp(5)).unwrap();
        assert_eq!(db.changes_held(&pin, ChangeCursor::Commit(Version(2)), Some(2), limits, &selection, &scope)
            .unwrap().pin_lapsing.unwrap().expires, warning.expires);

        db.witness_time(warning.expires);
        let head = db.cut().basis.version();
        assert_eq!(db.reclaim(head).unwrap().basis.version(), head);
        assert!(db.changes_held(&pin, cursor, None, limits, &selection, &scope).is_err());
    }

    #[test]
    fn memory_reclaim_honors_witnessed_expiry_and_linked_fork_birth() {
        use rtdb_history::history_pin::FeedHoldRequest;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let after = db.cut();
        apply(&mut db, 2, vec![put(1, "fox", b"one")]);
        let birth = db.cut();
        let child = db.fork([2; 16], birth.basis.position(), [8; 32], None).unwrap();
        db.hold_feed(FeedHoldRequest { database: DatabaseId(db.id), client_id: 7, after: Version(after.basis.position()), until: Timestamp(4) },
            b"reader", Timestamp(3)).unwrap();
        let head = db.cut();

        assert_eq!(db.reclaim(Version(head.basis.position())).unwrap(), after);
        db.witness_time(Timestamp(4));
        db.witness_time(Timestamp(3));
        assert_eq!(db.reclaim(Version(head.basis.position())).unwrap(), birth);
        drop(child);
        assert_eq!(db.reclaim(Version(head.basis.position())).unwrap(), head);
    }

    #[test]
    fn memory_fork_can_erase_after_its_last_open_ancestor_ends() {
        let mut root = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut root, 1, vec![definition()]);
        apply(&mut root, 2, vec![put(1, "fox", b"subject")]);
        let at = root.cut().basis.position();
        let mut parent = root.fork([2; 16], at, [8; 32], None).unwrap();
        let mut promoted = parent.fork([3; 16], at, [7; 32], None).unwrap();
        let mut sibling = root.fork([4; 16], at, [6; 32], None).unwrap();
        let mut descendant = promoted.fork([5; 16], at, [5; 32], None).unwrap();
        parent.seal().unwrap();

        let erase = Mutation::Erase(EraseUnits {
            units: BTreeSet::from([b"subject".to_vec()]), permit: [9; 32], hold: None,
        });
        let request = Submit {
            database_id: LogId::of(DatabaseId(promoted.id)).bytes(), retry_key: vec![3; 16],
            guards: Vec::new(), alternative: None, within: None, ops: vec![erase.clone()],
        };
        let visibility = DecisionVisibility::unrestricted();
        assert_eq!(promoted.submit(&request, [4; 32], &visibility, Timestamp(3)), Err(Refusal::InvalidMutation { mutation: 0 }));
        root.drop_database();

        let Evidence::Applied { erasures, .. } = promoted.submit(&request, [4; 32], &visibility, Timestamp(3)).unwrap()
            else { panic!("promoted fork's erase applies") };
        assert!(hits(&promoted, Some(at)).is_empty());
        assert_eq!(hits(&parent, None).len(), 1);
        assert_eq!(hits(&sibling, None).len(), 1);
        assert!(hits(&descendant, None).is_empty());

        let Evidence::Applied { erasures: other, .. } = apply(&mut sibling, 4, vec![erase]) else { panic!("sibling's erase applies") };
        assert_eq!(erasures, other);
        assert!(matches!(promoted.erase_status(&erasures[0]).unwrap(), rtdb_typed::purge::ErasureState::Pending { .. }));
        assert!(matches!(sibling.erase_status(&other[0]).unwrap(), rtdb_typed::purge::ErasureState::Purged { .. }));
        descendant.purge(Timestamp(5)).unwrap();
        let rtdb_typed::purge::ErasureState::Purged { evidence, .. } = promoted.erase_status(&erasures[0]).unwrap()
            else { panic!("promoted lineage settles") };
        assert_eq!(evidence.databases, [DatabaseId(promoted.id), DatabaseId(descendant.id)]);
    }

    #[test]
    fn memory_linked_purge_publishes_one_ordered_invalidation() {
        let scope = ReaderScope::Unrestricted;
        let mut root = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut root, 1, vec![definition()]);
        apply(&mut root, 2, vec![put(1, "fox", b"subject")]);
        let mut fork = root.fork([2; 16], root.cut().basis.position(), [8; 32], None).unwrap();
        let birth = fork.cut().basis.position();
        apply(&mut fork, 3, vec![put(2, "owl", b"other")]);
        let read = complete(fork.read(&[text()], None, &scope, 1 << 20, Timestamp(3), None)).unwrap();
        let witness = fork.register_witness(read.witnesses[0].as_ref().unwrap(), &scope).unwrap();

        apply(&mut root, 4, vec![Mutation::Erase(EraseUnits {
            units: BTreeSet::from([b"subject".to_vec()]), permit: [9; 32], hold: None,
        })]);
        let before = fork.cut();
        assert_eq!(fork.witness_changes(&witness, &scope, Timestamp(4)).unwrap(), None);

        fork.purge(Timestamp(5)).unwrap();
        let boundary = fork.cut();
        assert_eq!(boundary.basis.position(), before.basis.position() + 1);
        assert_eq!(boundary.system_time, Timestamp(5));
        assert_eq!(fork.witness_changes(&witness, &scope, Timestamp(5)).unwrap(), Some(Version(boundary.basis.position())));

        let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, ids_only: false };
        let Changes::Page { groups, through, .. } = fork.changes(ChangeCursor::Commit(Version(birth)), None, ChangeLimits::default(), &selection, &scope).unwrap()
            else { panic!("child change page") };
        assert_eq!(through, boundary);
        assert_eq!(groups.iter().map(|group| group.at.0).collect::<Vec<_>>(), [before.basis.position(), boundary.basis.position()]);
        assert!(matches!(groups[0].events[0].change.action, ChangeAction::Put(_)));
        assert_eq!(groups[1].events[0].change.id, [1]);
        assert_eq!(groups[1].events[0].change.action, ChangeAction::Erased);
        assert!(groups[1].events[0].change.before.is_empty());
        fork.purge(Timestamp(6)).unwrap();
        assert_eq!(fork.cut(), boundary);
    }

    #[test]
    fn memory_purge_waits_for_each_fork_and_removes_retained_change_images() {
        use rtdb_typed::purge::ErasureState;

        let mut root = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut root, 1, vec![definition()]);
        let start = root.cut().basis.position();
        apply(&mut root, 2, vec![put(1, "secret fox", b"subject")]);
        let original = root.cut().basis.position();
        let mut fork = root.fork([2; 16], original, [8; 32], None).unwrap();
        apply(&mut root, 3, vec![put(1, "new fox", b"other")]);
        let Evidence::Applied { erasures, .. } = apply(&mut root, 4, vec![Mutation::Erase(EraseUnits {
            units: BTreeSet::from([b"subject".to_vec()]), permit: [9; 32], hold: None,
        })]) else { panic!("applied erase") };

        let id = &erasures[0];
        let erased_at = root.cut();
        assert!(hits(&root, Some(original)).is_empty());
        assert!(hits(&fork, Some(original)).is_empty());
        assert!(matches!(root.erase_status(id).unwrap(), ErasureState::Pending { family_masked: true, .. }));

        let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, ids_only: false };
        let Changes::Page { groups, .. } = root.changes(ChangeCursor::Commit(Version(start)), None, ChangeLimits::default(), &selection, &ReaderScope::Unrestricted).unwrap()
            else { panic!("retained change page") };
        assert_eq!(groups.iter().map(|group| group.at).collect::<Vec<_>>(), [Version(2), Version(3), Version(4)]);
        assert!(groups.iter().flat_map(|group| &group.events).all(|event| event.change.before.is_empty()));
        assert!(matches!(groups[0].events[0].change.action, ChangeAction::Erased));
        assert!(matches!(groups[2].events[0].change.action, ChangeAction::Erased));

        fork.purge(Timestamp(3)).unwrap();
        assert!(matches!(root.erase_status(id).unwrap(), ErasureState::Pending { .. }));
        fork.purge(Timestamp(5)).unwrap();
        let ErasureState::Purged { erased, observed, evidence, .. } = root.erase_status(id).unwrap() else { panic!("purged family") };
        assert_eq!(erased, erased_at);
        assert_eq!(observed, Timestamp(5));
        assert_eq!(evidence.databases, [DatabaseId(root.id), DatabaseId(fork.id)]);
        assert!(fork.history.values().flat_map(|entry| entry.state.events()).all(|event| event.row.is_none()));
    }

    #[test]
    fn memory_erase_removes_ranked_hits_and_corpus_statistics_at_its_cut() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "fox", b"kept"), put(2, "fox fox fox", b"removed"), put(3, "owl", b"kept")]);
        let before = hits(&db, None);
        let Evidence::Applied { erasures, .. } = apply(&mut db, 3, vec![Mutation::Erase(EraseUnits {
            units: BTreeSet::from([b"removed".to_vec()]), permit: [9; 32], hold: None,
        })]) else { panic!("applied erase") };
        let rtdb_typed::purge::ErasureState::Purged { erased, .. } = db.erase_status(&erasures[0]).unwrap()
            else { panic!("purged erase") };
        let at = erased.basis.position();
        let mut comparison = MemoryDatabase::create([2; 16], [9; 32]);
        apply(&mut comparison, 1, vec![definition()]);
        apply(&mut comparison, 2, vec![put(1, "fox", b"kept"), put(3, "owl", b"kept")]);
        assert_eq!(before.len(), 2);
        let after = hits(&db, Some(at));
        assert_eq!(after.iter().map(|(id, _)| id.as_slice()).collect::<Vec<_>>(), vec![&[1][..]]);
        assert_eq!(after, hits(&comparison, None));
        assert_ne!(before.iter().find(|(id, _)| id.as_slice() == [1]).unwrap().1, after[0].1);
    }

    #[test]
    fn total_witness_rechecks_when_only_frame_time_changes() {
        use rtdb_index::total::TotalFrame;

        let scope = ReaderScope::Unrestricted;
        for moving in [false, true] {
            let mut db = MemoryDatabase::create([1; 16], [9; 32]);
            let Mutation::Define(mut def) = definition() else { unreachable!() };
            def.expires = !moving;
            def.valid_time = moving;
            def.indexes = vec![IndexDef { name: "total".into(), kind: IndexKind::Total {
                group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
                on_expire: Default::default(), bound: None,
            } }];
            apply(&mut db, 1, vec![Mutation::Define(def)]);
            let Mutation::Put { table, mut row } = put(1, "fox", b"subject") else { unreachable!() };
            if moving {
                row.valid_from = Some(rtdb_typed::submit::Instant::At(2));
                row.valid_to = Some(rtdb_typed::submit::Instant::At(8));
            } else {
                row.expires = Some(rtdb_typed::submit::Instant::At(10));
            }
            apply(&mut db, 2, vec![Mutation::Put { table, row }]);
            let cut = db.cut();

            let read = |now, valid| {
                let mut query = text();
                query.predicate.valid = valid;
                query.shape = Shape::Total { index: "total".into(), group: Vec::new(), frame: Some(TotalFrame {
                    live_at: Timestamp(now), moving_valid_time: moving,
                }) };
                complete(db.read(&[query], Some(cut.basis.position()), &scope, 1 << 20, Timestamp(now), None)).unwrap()
            };
            let before = read(5, if moving { ValidSelect::At(3) } else { ValidSelect::All });
            assert_eq!(before.result.answers[0].answer, Answer::Total { count: 1, sums: Vec::new() });
            let registration = db.register_witness(before.witnesses[0].as_ref().unwrap(), &scope).unwrap();
            assert_eq!(db.witness_changes(&registration, &scope, Timestamp(9)).unwrap(), None);

            let after = read(10, if moving { ValidSelect::At(8) } else { ValidSelect::All });
            assert_eq!(after.result.answers[0].answer, Answer::Total { count: 0, sums: Vec::new() });
            assert_eq!(db.cut(), cut);
            assert_eq!(db.witness_changes(&registration, &scope, Timestamp(10)).unwrap(), Some(Version(cut.basis.position())));
        }
    }

    #[test]
    fn a_moving_total_witness_and_answer_guard_net_handoffs() {
        let scope = ReaderScope::Unrestricted;
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.valid_time = true;
        def.indexes = vec![IndexDef { name: "total".into(), kind: IndexKind::Total {
            group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
            on_expire: Default::default(), bound: None,
        } }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let slice = |id, from, to| {
            let Mutation::Put { table, mut row } = put(id, "fox", b"subject") else { unreachable!() };
            row.valid_from = Some(rtdb_typed::submit::Instant::At(from));
            row.valid_to = Some(rtdb_typed::submit::Instant::At(to));
            Mutation::Put { table, row }
        };
        apply(&mut db, 2, vec![slice(1, 2, 8), slice(2, 8, 12)]);
        let mut query = text();
        query.predicate.valid = ValidSelect::At(3);
        query.shape = Shape::Total { index: "total".into(), group: Vec::new(), frame: Some(TotalFrame {
            live_at: Timestamp(5), moving_valid_time: true,
        }) };
        let fixed = Query {
            shape: Shape::Total { index: "total".into(), group: Vec::new(), frame: Some(TotalFrame {
                live_at: Timestamp(5), moving_valid_time: false,
            }) },
            ..query.clone()
        };
        let before = complete(db.read(&[query, fixed], None, &scope, 1 << 20, Timestamp(5), None)).unwrap();
        assert_eq!(before.result.answers[0].answer, Answer::Total { count: 1, sums: Vec::new() });
        assert_eq!(before.result.answers[1].answer, before.result.answers[0].answer);
        let registration = db.register_witness(before.witnesses[0].as_ref().unwrap(), &scope).unwrap();
        let check = |db: &mut MemoryDatabase, observation: usize, time: u8, key: u8| {
            let request = Submit { database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![key; 16],
                guards: vec![before.recorded_answers[observation].as_ref().unwrap().clone().guard()],
                ops: Vec::new(), alternative: None, within: None };
            db.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
        };
        assert_eq!(db.witness_changes(&registration, &scope, Timestamp(10)).unwrap(), Some(before.cut.basis.version()));
        assert!(matches!(check(&mut db, 0, 10, 10), Ok(Evidence::Validated { .. })));
        apply(&mut db, 14, vec![slice(3, 12, 16)]);
        assert!(db.witness_changes(&registration, &scope, Timestamp(14)).unwrap().is_some());
        let handoff = check(&mut db, 0, 15, 11);
        assert!(matches!(handoff, Ok(Evidence::Validated { .. })), "{handoff:?}");
        assert_eq!(db.witness_changes(&registration, &scope, Timestamp(18)).unwrap(), Some(db.cut().basis.version()));
        assert_eq!(check(&mut db, 0, 18, 12), Err(Refusal::AssertFailed { guard: 0 }));
        assert!(matches!(check(&mut db, 1, 18, 13), Ok(Evidence::Validated { .. })));
    }

    #[test]
    fn one_indexed_place_set_reads_and_watches_more_than_sixty_four_members() {
        use rtdb_typed::filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let scope = ReaderScope::Unrestricted;
        let Mutation::Define(mut data) = definition() else { unreachable!() };
        data.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } });
        let grants = TableName::new("app", "grants").unwrap();
        let catalog = TableDef {
            table: grants.clone(),
            columns: vec![
                ColumnDef { name: "group".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
                ColumnDef { name: "member".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
            ],
            indexes: vec![IndexDef { name: "by_group".into(), kind: IndexKind::Ordered { columns: vec!["group".into(), "member".into()] } }],
            valid_time: false, expires: false, place_by: None,
        };
        apply(&mut db, 1, vec![Mutation::Define(data), Mutation::Define(catalog)]);
        let member = |number| format!("tenant\0{number:03}").into_bytes();
        let data_row = |number| {
            let Mutation::Put { table, mut row } = put(number, "fox", b"public") else { unreachable!() };
            row.place = member(number);
            Mutation::Put { table, row }
        };
        let grant = |number, group: &str| Mutation::Put { table: grants.clone(), row: PutRow {
            id: format!("grant-{number}").into_bytes(), place: b"grant-index".to_vec(), units: BTreeSet::from([b"grants".to_vec()]),
            expires: None, valid_from: None, valid_to: None,
            columns: BTreeMap::from([
                ("group".into(), Term::Value(Value::Utf8(group.into()))),
                ("member".into(), Term::Value(Value::Binary(member(number)))),
            ]),
        } };
        apply(&mut db, 2, (0..70).map(data_row).chain((0..69).map(|id| grant(id, "cleared"))).collect());
        let query = Query {
            predicate: Predicate {
                table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"tenant".to_vec()]), valid: ValidSelect::All,
                filter: Some(Filter::PlaceSet { membership: IndexedMembership {
                    registry: MembershipRegistry {
                        table: grants.clone(), index: "by_group".into(), place: b"grant-index".to_vec(),
                        valid: None, member_column: "member".into(),
                    },
                    selector: MembershipSelector::Prefix(vec![Value::Utf8("cleared".into())]),
                }, residual: None }),
            },
            shape: Shape::Count, staged: Default::default(), section_after: None,
        };
        let read = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
        let initial = read(&db);
        assert_eq!(initial.result.answers[0].answer, Answer::Count(69));
        let sealed = initial.witnesses[0].as_ref().unwrap();
        let watch = db.register_witness(sealed, &scope).unwrap();
        let check_answer = |db: &mut MemoryDatabase, read: &MemoryRead, retry_key: u8, time: i64| {
            let submit = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![retry_key; 16],
                guards: vec![read.recorded_answers[0].as_ref().unwrap().clone().guard()],
                alternative: None, within: None, ops: Vec::new(),
            };
            db.submit(&submit, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(time))
        };

        apply(&mut db, 3, vec![grant(69, "other"), data_row(70)]);
        assert_eq!(db.witness_changes(&watch, &scope, Timestamp(3)).unwrap(), None);
        assert!(matches!(check_answer(&mut db, &initial, 93, 4), Ok(Evidence::Validated { .. })));

        apply(&mut db, 4, vec![grant(69, "cleared")]);
        assert_eq!(db.witness_changes(&watch, &scope, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
        let current = read(&db);
        assert_eq!(current.result.answers[0].answer, Answer::Count(70));
        let current_watch = db.register_witness(current.witnesses[0].as_ref().unwrap(), &scope).unwrap();
        let submit = Submit {
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![5; 16],
            guards: vec![Guard::Witnessed { sealed: sealed.clone() }], alternative: None, within: None, ops: Vec::new(),
        };
        assert_eq!(db.submit(&submit, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(5)), Err(Refusal::AssertFailed { guard: 0 }));
        assert_eq!(check_answer(&mut db, &initial, 95, 5), Err(Refusal::AssertFailed { guard: 0 }));

        apply(&mut db, 6, vec![grant(95, "cleared")]);
        assert_eq!(db.witness_changes(&current_watch, &scope, Timestamp(6)).unwrap(), Some(db.cut().basis.version()));
        assert_eq!(read(&db).result.answers[0].answer, Answer::Count(70));
        assert!(matches!(check_answer(&mut db, &current, 97, 7), Ok(Evidence::Validated { .. })));
    }

    #[test]
    fn indexed_place_set_range_uses_one_retained_cut_and_fixed_valid_window() {
        use rtdb_typed::filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector};
        use rtdb_typed::submit::Instant;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let scope = ReaderScope::Unrestricted;
        let Mutation::Define(mut data) = definition() else { unreachable!() };
        data.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } });
        let registry = TableName::new("app", "registry").unwrap();
        let definition = TableDef {
            table: registry.clone(),
            columns: vec![
                ColumnDef { name: "rank".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
                ColumnDef { name: "member".into(), ty: ColumnType::Id, nullable: false, backfill: None },
            ],
            indexes: vec![IndexDef { name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec!["rank".into(), "member".into()] } }],
            valid_time: true, expires: false, place_by: None,
        };
        apply(&mut db, 1, vec![Mutation::Define(data), Mutation::Define(definition)]);
        let grant = |id: &[u8], rank, from, to| Mutation::Put { table: registry.clone(), row: PutRow {
            id: [b"grant-".as_slice(), id].concat(), place: b"registry".to_vec(), units: BTreeSet::from([b"authority".to_vec()]),
            valid_from: Some(Instant::At(from)), valid_to: Some(Instant::At(to)), expires: None,
            columns: BTreeMap::from([
                ("rank".into(), Term::Value(Value::Int64(rank))),
                ("member".into(), Term::Value(Value::Id(id.to_vec()))),
            ]),
        } };
        let member = |id: u8, place: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, "note", b"data") else { unreachable!() };
            row.place = place.to_vec();
            Mutation::Put { table, row }
        };
        let a = b"tenant\0a";
        let b = b"tenant\0b";
        let c = b"tenant\0c";
        apply(&mut db, 2, vec![
            member(1, a), member(2, b), member(3, c),
            grant(a, 10, 0, 100), grant(b, 20, 0, 100), grant(c, 9, 0, 100),
        ]);
        let query = Query {
            predicate: Predicate {
                table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"tenant".to_vec()]), valid: ValidSelect::All,
                filter: Some(Filter::PlaceSet { membership: IndexedMembership {
                    registry: MembershipRegistry {
                        table: registry.clone(), index: "by_rank".into(), place: b"registry".to_vec(),
                        valid: Some(ValidSelect::At(25)), member_column: "member".into(),
                    },
                    selector: MembershipSelector::Range { lower: Some(vec![Value::Int64(10)]), upper: Some(vec![Value::Int64(20)]) },
                }, residual: None }),
            },
            shape: Shape::Count, staged: Default::default(), section_after: None,
        };
        let read = |db: &MemoryDatabase, at, query: &Query| complete(db.read(std::slice::from_ref(query), at, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
        let initial = read(&db, None, &query);
        assert_eq!(initial.result.answers[0].answer, Answer::Count(1));
        let seal = initial.witnesses[0].as_ref().unwrap();
        let watch = db.register_witness(seal, &scope).unwrap();
        apply(&mut db, 3, vec![grant(c, 11, 50, 80)]);
        assert_eq!(db.witness_changes(&watch, &scope, Timestamp(3)).unwrap(), None);
        apply(&mut db, 4, vec![grant(b, 19, 20, 30)]);
        assert_eq!(db.witness_changes(&watch, &scope, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
        assert_eq!(read(&db, None, &query).result.answers[0].answer, Answer::Count(2));
        assert_eq!(read(&db, Some(initial.cut.basis.position()), &query).result.answers[0].answer, Answer::Count(1));
        let check = |db: &mut MemoryDatabase, retry, guard| db.submit(&Submit {
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![retry; 16], guards: vec![guard],
            alternative: None, within: None, ops: Vec::new(),
        }, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(5));
        assert_eq!(check(&mut db, 5, Guard::Witnessed { sealed: seal.clone() }), Err(Refusal::AssertFailed { guard: 0 }));
        let recorded = initial.recorded_answers[0].as_ref().unwrap().clone();
        assert_eq!(check(&mut db, 6, recorded.guard()), Err(Refusal::AssertFailed { guard: 0 }));

        let mut prefix = query.clone();
        let Some(Filter::PlaceSet { membership, .. }) = &mut prefix.predicate.filter else { unreachable!() };
        membership.selector = MembershipSelector::Prefix(vec![Value::Int64(10)]);
        membership.registry.valid = None;
        assert_eq!(read(&db, None, &prefix).result.answers[0].answer, Answer::Count(1));
        let mut group = prefix;
        let Some(Filter::PlaceSet { membership, .. }) = &mut group.predicate.filter else { unreachable!() };
        membership.selector = MembershipSelector::Group(vec![Value::Int64(10), Value::Id(a.to_vec())]);
        assert_eq!(read(&db, None, &group).result.answers[0].answer, Answer::Count(1));
        for invalid_column in ["missing", "rank"] {
            let Some(Filter::PlaceSet { membership, .. }) = &mut group.predicate.filter else { unreachable!() };
            membership.registry.member_column = invalid_column.into();
            let refused = complete(db.read(&[group.clone()], None, &scope, 1 << 20, db.cut().system_time, None));
            assert_eq!(refused.err().unwrap().code, rtdb_typed::errors::INVALID_PREDICATE);
        }
    }

    #[test]
    fn a_place_set_union_deduplicates_before_count_and_witnesses_each_selector() {
        use rtdb_typed::filter::{Filter, MembershipInterval, MembershipIntervalSet, MembershipRegistry, PlaceSetSelector, PlaceSetUnion};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let scope = ReaderScope::Unrestricted;
        let Mutation::Define(mut data) = definition() else { unreachable!() };
        data.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } });
        let registry = TableName::new("app", "registry").unwrap();
        apply(&mut db, 1, vec![Mutation::Define(data), Mutation::Define(TableDef {
            table: registry.clone(),
            columns: vec![
                ColumnDef { name: "rank".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
                ColumnDef { name: "member".into(), ty: ColumnType::Id, nullable: false, backfill: None },
            ],
            indexes: vec![IndexDef { name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec!["rank".into(), "member".into()] } }],
            valid_time: true, expires: false, place_by: None,
        })]);
        let grant = |id, member: &[u8], rank, from| Mutation::Put { table: registry.clone(), row: PutRow {
            id: vec![id], place: b"registry".to_vec(), units: BTreeSet::from([b"authority".to_vec()]),
            valid_from: Some(Instant::At(from)), valid_to: Some(Instant::At(from + 10)), expires: None,
            columns: BTreeMap::from([
                ("rank".into(), Term::Value(Value::Int64(rank))),
                ("member".into(), Term::Value(Value::Id(member.to_vec()))),
            ]),
        } };
        let member = |id, place: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, "note", b"data") else { unreachable!() };
            row.place = place.to_vec();
            Mutation::Put { table, row }
        };
        let a = b"team\0a";
        let b = b"other\0b";
        let c = b"other\0c";
        let exact = b"direct\0compound\0destination";
        apply(&mut db, 2, vec![
            member(1, a), member(2, b), member(3, c), member(4, exact),
            grant(1, a, 10, 20), grant(2, a, 15, 20), grant(3, b, 40, 20),
        ]);
        let interval = |family: &[u8], lower, upper| MembershipInterval {
            family: family.to_vec(),
            lower: Some(vec![Value::Int64(lower)]),
            upper: Some(vec![Value::Int64(upper)]),
        };
        let selector = PlaceSetSelector::IndexedIntervals {
            registry: MembershipRegistry {
                table: registry.clone(), index: "by_rank".into(), place: b"registry".to_vec(),
                valid: Some(ValidSelect::At(25)), member_column: "member".into(),
            },
            intervals: MembershipIntervalSet::new(vec![
                interval(b"team", 10, 12), interval(b"team", 15, 17), interval(b"other", 40, 45),
            ]).unwrap(),
        };
        let query = Query {
            predicate: Predicate {
                table: table(), places: BTreeSet::new(), families: BTreeSet::new(), valid: ValidSelect::All,
                filter: Some(Filter::PlaceSetUnion {
                    union: PlaceSetUnion::new([
                        selector,
                        PlaceSetSelector::ExactDestination(exact.to_vec()),
                        PlaceSetSelector::ExactDestination(a.to_vec()),
                        PlaceSetSelector::ExactDestination(exact.to_vec()),
                    ]).unwrap(),
                    residual: None,
                }),
            },
            shape: Shape::Count, staged: Default::default(), section_after: None,
        };
        let unsigned = Query {
            shape: Shape::Rows { project: rtdb_typed::query::Projection::All, order: Vec::new(), limit: 10, after: None },
            ..query.clone()
        };
        let observed = complete(db.read(&[unsigned, query.clone()], None, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
        let Answer::Rows { rows, .. } = &observed.result.answers[0].answer else { panic!("expected decoded rows"); };
        assert_eq!(rows.iter().map(|(row, _)| row.place.clone()).collect::<BTreeSet<_>>(),
            BTreeSet::from([a.to_vec(), b.to_vec(), exact.to_vec()]));
        let unsigned_seal = observed.witnesses[0].as_ref().unwrap();
        let unsigned_watch = db.register_witness(unsigned_seal, &scope).unwrap();
        assert_eq!(unsigned_watch.0.evidence.footprint().row_scope().unwrap().0.len(), 3);
        let read = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
        let initial = read(&db);
        assert_eq!(initial.result.answers[0].answer, Answer::Count(3));
        let seal = initial.witnesses[0].as_ref().unwrap();
        let watch = db.register_witness(seal, &scope).unwrap();
        let recorded = initial.recorded_answers[0].as_ref().unwrap();
        let held = db.register_held_witness(&recorded.sealed, None, &scope, true).unwrap();
        let inline = db.register_positioned_witness(unsigned_seal, &scope).unwrap();
        assert_eq!(held.0.rows(), inline.0.rows());
        assert_eq!(watch.0.evidence.footprint().memberships().count(), 3);
        assert!(watch.0.evidence.selection().places.contains(exact.as_slice()));
        let direct = || IndexedSelection::new(Selection {
            table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: query.predicate.filter.clone(), ids_only: true,
        }).unwrap();
        let raw = complete(db.register_indexed_interest(direct(), ChangeCursor::Commit(Version(2)), &scope, 1 << 20, Timestamp(2))).unwrap();
        let rows = raw.0.rows().unwrap();
        assert_eq!(rows.places, BTreeSet::from([a.to_vec(), b.to_vec(), exact.to_vec()]));
        assert!(rows.ids_only);
        let predicate_guard = |db: &mut MemoryDatabase, time: u8, guard: Guard| db.submit(&Submit {
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
            guards: vec![guard], alternative: None, within: None, ops: Vec::new(),
        }, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)));
        let unchanged = Guard::Unchanged { predicate: query.predicate.clone(), since: 2 };
        let absent = Guard::Absent { predicate: query.predicate.clone() };
        assert_eq!(predicate_guard(&mut db, 20, absent), Err(Refusal::AssertFailed { guard: 0 }));

        apply(&mut db, 3, vec![grant(4, c, 39, 20), grant(5, c, 42, 0)]);
        assert!(matches!(predicate_guard(&mut db, 21, unchanged.clone()), Ok(Evidence::Validated { .. })));
        assert_eq!(db.witness_changes(&watch, &scope, Timestamp(3)).unwrap(), None);
        assert_eq!(db.witness_changes(&unsigned_watch, &scope, Timestamp(3)).unwrap(), None);
        assert_eq!(read(&db).result.answers[0].answer, Answer::Count(3));
        apply(&mut db, 4, vec![grant(6, c, 42, 20)]);
        assert_eq!(predicate_guard(&mut db, 22, unchanged), Err(Refusal::AssertFailed { guard: 0 }));
        assert_eq!(db.witness_changes(&watch, &scope, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
        assert_eq!(db.witness_changes(&unsigned_watch, &scope, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
        for interest in [&held, &inline, &raw] {
            let start = ChangeCursor::Commit(Version(3));
            let WitnessChanges::Page(Changes::Page { cursor, groups, .. }) = db.positioned_witness_changes(
                interest, start, ChangeLimits::default(), &scope, Timestamp(4),
            ).unwrap() else { panic!("registry-only changes drain without data rows") };
            assert!(groups.is_empty());
            assert_eq!(cursor, ChangeCursor::Commit(Version(4)));
            assert!(matches!(db.positioned_witness_changes(interest, cursor, ChangeLimits::default(), &scope, Timestamp(4)).unwrap(),
                WitnessChanges::Invalidated(Version(4))));
        }
        assert_eq!(read(&db).result.answers[0].answer, Answer::Count(4));
        for (retry, guard) in [
            (5, Guard::Witnessed { sealed: seal.clone() }),
            (6, recorded.clone().guard()),
            (7, Guard::Witnessed { sealed: unsigned_seal.clone() }),
        ] {
            let database_id = LogId::of(DatabaseId(db.id)).bytes();
            assert_eq!(db.submit(&Submit {
                database_id, retry_key: vec![retry; 16], guards: vec![guard], alternative: None, within: None, ops: Vec::new(),
            }, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(5)), Err(Refusal::AssertFailed { guard: 0 }));
        }
        let before = read(&db);
        let count = db.register_witness(before.witnesses[0].as_ref().unwrap(), &scope).unwrap();
        let raw = complete(db.register_indexed_interest(direct(), ChangeCursor::Commit(Version(4)), &scope, 1 << 20, Timestamp(4))).unwrap();
        apply(&mut db, 8, vec![Mutation::Delete { table: table(), place: a.to_vec(), id: vec![1] }, member(8, exact)]);
        let after = read(&db);
        assert_eq!(before.result.answers[0].answer, Answer::Count(4));
        assert_eq!(after.result.answers[0].answer, Answer::Count(4));
        assert_eq!(db.witness_changes(&count, &scope, Timestamp(8)).unwrap(), Some(db.cut().basis.version()));
        assert_eq!(db.witness_changes(&raw, &scope, Timestamp(8)).unwrap(), None);
        let WitnessChanges::Page(Changes::Page { groups, .. }) = db.positioned_witness_changes(
            &raw, ChangeCursor::Commit(Version(4)), ChangeLimits::default(), &scope, Timestamp(8),
        ).unwrap() else { panic!("expected row changes") };
        assert!(groups.iter().flat_map(|group| &group.events).any(|event| matches!(&event.change.action, ChangeAction::Touched)));

        db.seal().unwrap();
        let selection = direct();
        let sealed = |after, digest| complete(db.sealed_indexed_changes(
            after, None, ChangeLimits::default(), (7, &selection), &scope, 1 << 20, digest,
        ));
        let IndexedSealedChanges::RegistryChanged { prefix, registry_frontier, registry_pin } = sealed(2, None).unwrap()
            else { panic!("the first admitted registry change ends the sealed window") };
        let Changes::Page { through, groups, .. } = prefix else { unreachable!() };
        assert!(groups.is_empty());
        assert_eq!(registry_frontier.cut, through);
        assert_eq!(through.basis.version(), Version(3));
        assert_eq!(registry_pin.cut.basis.version(), Version(4));
        assert_ne!(registry_frontier.digest, registry_pin.digest);
        assert!(sealed(4, Some(registry_frontier.digest)).unwrap_err().is(&Kind::Incorrect(IncorrectKind::InvalidReadWitness)));
        let IndexedSealedChanges::Page { changes: Changes::Page { through, groups, .. }, registry_frontier } =
            sealed(4, Some(registry_pin.digest)).unwrap() else { panic!("the replacement window opens at the registry pin") };
        assert_eq!(through, db.cut());
        assert_eq!(registry_frontier.cut, through);
        assert_eq!(groups.len(), 1);
    }

    #[test]
    fn answer_guard_total_uses_current_membership_for_payload_free_carries() {
        use rtdb_typed::{filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector}, model::OnExpire};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut data) = definition() else { unreachable!() };
        data.expires = true;
        data.indexes.push(IndexDef { name: "events".into(), kind: IndexKind::Total {
            group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: OnExpire::Fold, bound: None,
        } });
        let grants = TableName::new("app", "grants").unwrap();
        apply(&mut db, 1, vec![Mutation::Define(data), Mutation::Define(TableDef {
            table: grants.clone(),
            columns: vec![
                ColumnDef { name: "group".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
                ColumnDef { name: "member".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
            ],
            indexes: vec![IndexDef { name: "by_group".into(), kind: IndexKind::Ordered { columns: vec!["group".into(), "member".into()] } }],
            valid_time: false, expires: false, place_by: None,
        })]);
        let grant = |place: &[u8], group: &str| Mutation::Put { table: grants.clone(), row: PutRow {
            id: [b"grant-".as_slice(), place].concat(), place: b"grant-index".to_vec(), units: BTreeSet::from([b"grants".to_vec()]),
            expires: None, valid_from: None, valid_to: None,
            columns: BTreeMap::from([
                ("group".into(), Term::Value(Value::Utf8(group.into()))),
                ("member".into(), Term::Value(Value::Binary(place.to_vec()))),
            ]),
        } };
        let member = b"tenant\0one";
        let empty = b"tenant\0empty";
        let Mutation::Put { table: event_table, mut row } = put(1, "event", b"subject") else { unreachable!() };
        row.place = member.to_vec();
        row.expires = Some(rtdb_typed::submit::Instant::At(3));
        apply(&mut db, 2, vec![Mutation::Put { table: event_table, row }, grant(member, "cleared")]);
        let basis = db.cut().basis.position();
        let entries = db.expired_keys(basis, Timestamp(3), None).unwrap();
        let database_id = LogId::of(DatabaseId(db.id)).bytes();
        let sweep = Submit::sweep(database_id, basis, entries);
        let visibility = DecisionVisibility::unrestricted();
        db.submit(&sweep, SWEEP_PRINCIPAL, &visibility, Timestamp(3)).unwrap();

        let query = Query {
            predicate: Predicate {
                table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"tenant".to_vec()]), valid: ValidSelect::All,
                filter: Some(Filter::PlaceSet { membership: IndexedMembership {
                    registry: MembershipRegistry {
                        table: grants.clone(), index: "by_group".into(), place: b"grant-index".to_vec(),
                        valid: None, member_column: "member".into(),
                    },
                    selector: MembershipSelector::Prefix(vec![Value::Utf8("cleared".into())]),
                }, residual: None }),
            },
            shape: Shape::Total { index: "events".into(), group: Vec::new(), frame: None },
            staged: Default::default(), section_after: None,
        };
        let read = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None, &ReaderScope::Unrestricted,
            1 << 20, db.cut().system_time, None)).unwrap();
        let initial = read(&db);
        assert_eq!(initial.result.answers[0].answer, Answer::Total { count: 1, sums: Vec::new() });
        let sealed = initial.recorded_answers.into_iter().next().flatten().unwrap();
        let check = |db: &mut MemoryDatabase, time: u8| {
            let request = Submit { database_id, retry_key: vec![time; 16], guards: vec![sealed.clone().guard()],
                ops: Vec::new(), alternative: None, within: None };
            db.submit(&request, [4; 32], &visibility, Timestamp(i64::from(time)))
        };

        apply(&mut db, 4, vec![grant(empty, "cleared")]);
        assert!(matches!(check(&mut db, 5), Ok(Evidence::Validated { .. })));
        apply(&mut db, 6, vec![grant(member, "other")]);
        assert_eq!(read(&db).result.answers[0].answer, Answer::Total { count: 0, sums: Vec::new() });
        assert_eq!(check(&mut db, 7), Err(Refusal::AssertFailed { guard: 0 }));
    }

    #[test]
    fn complete_summaries_keep_quiet_until_values_or_contributors_change() {
        use rtdb_typed::query::Measure;

        let scope = ReaderScope::Unrestricted;
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
        def.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into(), "n".into()] } });
        def.indexes.push(IndexDef { name: "total".into(), kind: IndexKind::Total {
            group_by: Vec::new(), sums: vec!["n".into()], keeps_erased: false, overflow: Default::default(),
            on_expire: Default::default(), bound: None,
        } });
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let put_n = |id, n, unit: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, "fox", unit) else { unreachable!() };
            row.columns.insert("n".into(), Term::Value(Value::Int64(n)));
            Mutation::Put { table, row }
        };
        apply(&mut db, 2, vec![put_n(1, 1, b"one"), put_n(2, 5, b"one"), put_n(3, 10, b"one")]);
        let queries = [
            Shape::Count,
            Shape::Total { index: "total".into(), group: Vec::new(), frame: None },
            Shape::Aggregate { group_by: vec!["body".into()], measures: vec![Measure::Min("n".into())] },
        ].map(|shape| Query { shape, ..text() });
        let read = complete(db.read(&queries, None, &scope, 1 << 20, Timestamp(2), None)).unwrap();
        let [count, total, groups] = read.witnesses.as_slice() else { panic!("three witnesses") };
        let register = |db: &MemoryDatabase, sealed: &Option<Vec<u8>>| db.register_witness(sealed.as_ref().unwrap(), &scope).unwrap();
        let [count, total, groups] = [count, total, groups].map(|sealed| register(&db, sealed));
        let held = read.recorded_answers[1].as_ref().unwrap();
        let held_total = db.register_held_witness(&held.sealed, Some(&held.recipe), &scope, true).unwrap();
        let registrations = [count, total, groups, held_total];

        let Mutation::Put { table, mut row } = put_n(4, 8, b"one") else { unreachable!() };
        row.place = b"outside".to_vec();
        apply(&mut db, 3, vec![Mutation::Put { table, row }]);
        for held in &registrations {
            assert_eq!(db.witness_changes(held, &scope, Timestamp(3)).unwrap(), None);
        }
        apply(&mut db, 4, vec![put_n(2, 5, b"new unit")]);
        for held in &registrations {
            assert_eq!(db.witness_changes(held, &scope, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
        }
        let reread = complete(db.read(&queries, None, &scope, 1 << 20, Timestamp(4), None)).unwrap();
        for (number, (before, after)) in read.result.answers.iter().zip(&reread.result.answers).enumerate() {
            assert_eq!(before.answer, after.answer);
            let digest = |answer: &read::TypedAnswer| {
                let footprint = answer.read_footprint().unwrap();
                footprint.count_contributor_digest.or(footprint.aggregate_contributor_digest).unwrap()
            };
            assert_ne!(digest(before), digest(after));
            assert!(reread.witnesses[number].is_some());
        }
        let total = register(&db, &reread.witnesses[1]);
        let groups = register(&db, &reread.witnesses[2]);
        apply(&mut db, 5, vec![put_n(1, 2, b"one")]);
        let changed = Some(db.cut().basis.version());
        assert_eq!(db.witness_changes(&total, &scope, Timestamp(5)).unwrap(), changed);
        assert_eq!(db.witness_changes(&groups, &scope, Timestamp(5)).unwrap(), changed);
    }

    #[test]
    fn a_group_witness_folds_all_expirations_and_same_time_writes_before_waking() {
        use rtdb_typed::query::Measure;
        use rtdb_typed::submit::Instant;

        let scope = ReaderScope::Unrestricted;
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = true;
        def.columns.push(ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
        def.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into(), "n".into()] } });
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let expiring = |id, n, expires| {
            let Mutation::Put { table, mut row } = put(id, "fox", b"one") else { unreachable!() };
            row.columns.insert("n".into(), Term::Value(Value::Int64(n)));
            row.expires = Some(Instant::At(expires));
            Mutation::Put { table, row }
        };
        apply(&mut db, 2, vec![expiring(1, 1, 8), expiring(2, 1, 8), expiring(3, 5, 20), expiring(4, 2, 5)]);
        let query = Query { shape: Shape::Aggregate {
            group_by: vec!["body".into()], measures: vec![Measure::Min("n".into())],
        }, ..text() };
        let read = complete(db.read(&[query], None, &scope, 1 << 20, Timestamp(2), None)).unwrap();
        let watch = db.register_witness(read.witnesses[0].as_ref().unwrap(), &scope).unwrap();
        assert_eq!(db.witness_changes(&watch, &scope, Timestamp(4)).unwrap(), None);
        assert_eq!(db.witness_changes(&watch, &scope, Timestamp(5)).unwrap(), Some(db.cut().basis.version()));

        let before_handoff = complete(db.read(&[Query { shape: Shape::Aggregate {
            group_by: vec!["body".into()], measures: vec![Measure::Min("n".into())],
        }, ..text() }], None, &scope, 1 << 20, Timestamp(7), None)).unwrap();
        let watch = db.register_witness(before_handoff.witnesses[0].as_ref().unwrap(), &scope).unwrap();
        apply(&mut db, 8, vec![expiring(5, 1, 12)]);
        assert!(db.witness_changes(&watch, &scope, Timestamp(8)).unwrap().is_some());
    }

    #[test]
    fn answer_guard_compares_a_total_after_replacements_and_elapsed_expiry() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = true;
        def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        def.indexes = vec![IndexDef { name: "total".into(), kind: IndexKind::Total {
            group_by: vec!["body".into()], sums: vec!["amount".into()], keeps_erased: false,
            overflow: Default::default(), on_expire: Default::default(), bound: None,
        } }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let event = |id, amount, expires| {
            let Mutation::Put { table, mut row } = put(id, "group", b"subject") else { unreachable!() };
            row.expires = Some(rtdb_typed::submit::Instant::At(expires));
            row.columns.insert("amount".into(), Term::Value(Value::Int64(amount)));
            Mutation::Put { table, row }
        };
        apply(&mut db, 2, vec![event(1, 2, 8), event(2, 3, 10)]);
        let query = Query { shape: Shape::Total {
            index: "total".into(), group: vec![Value::Utf8("group".into())], frame: None,
        }, ..text() };
        let scope = ReaderScope::Unrestricted;
        let observe = |db: &MemoryDatabase| {
            let answer = complete(db.read(std::slice::from_ref(&query), None, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
            assert_eq!(answer.result.answers[0].answer, Answer::Total { count: 2, sums: vec![5] });
            answer.recorded_answers.into_iter().next().flatten().unwrap()
        };
        let sealed = observe(&db);
        let check = |db: &mut MemoryDatabase, time: u8, sealed: AnswerObservation| {
            let submit = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16], ops: Vec::new(),
                guards: vec![sealed.guard()], alternative: None, within: None,
            };
            db.submit(&submit, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
        };
        apply(&mut db, 3, vec![event(1, 4, 8), event(2, 1, 10)]);
        assert!(matches!(check(&mut db, 4, sealed), Ok(Evidence::Validated { .. })));
        let sealed = observe(&db);
        assert_eq!(check(&mut db, 8, sealed), Err(Refusal::AssertFailed { guard: 0 }));
    }

    #[test]
    fn a_folding_total_is_constant_through_expiry_sweep_and_retry() {
        use rtdb_typed::model::OnExpire;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = true;
        def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
            group_by: Vec::new(), sums: Vec::new(), keeps_erased: true, overflow: Default::default(), on_expire: OnExpire::Fold, bound: None,
        } }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let Mutation::Put { table, mut row } = put(1, "event", b"subject") else { unreachable!() };
        row.expires = Some(rtdb_typed::submit::Instant::At(10));
        let Mutation::Put { row: mut sibling, .. } = put(2, "another event", b"subject") else { unreachable!() };
        sibling.expires = row.expires;
        apply(&mut db, 2, vec![Mutation::Put { table: table.clone(), row }, Mutation::Put { table, row: sibling }]);
        let basis = db.cut().basis.position();
        let total = |db: &MemoryDatabase, position, now| {
            let query = Query {
                shape: Shape::Total { index: "events".into(), group: Vec::new(), frame: Some(TotalFrame {
                    live_at: Timestamp(now), moving_valid_time: false,
                }) },
                ..text()
            };
            let read = complete(db.read(&[query], position, &ReaderScope::Unrestricted, 1 << 20, Timestamp(now), None)).unwrap();
            read.result.answers.into_iter().next().unwrap().answer
        };
        let expected = Answer::Total { count: 2, sums: Vec::new() };
        assert_eq!(total(&db, Some(basis), 9), expected);
        assert_eq!(total(&db, Some(basis), 10), expected);
        let query = Query { shape: Shape::Total { index: "events".into(), group: Vec::new(), frame: None }, ..text() };
        let scope = ReaderScope::Unrestricted;
        let read = complete(db.read(&[query], Some(basis), &scope, 1 << 20, Timestamp(9), None)).unwrap();
        let witness = db.register_witness(read.witnesses[0].as_ref().unwrap(), &scope).unwrap();
        let sealed = read.recorded_answers[0].as_ref().unwrap().clone();
        assert_eq!(db.witness_changes(&witness, &scope, Timestamp(10)).unwrap(), None);
        let entries = db.expired_keys(basis, Timestamp(10), None).unwrap();
        let sweep = Submit::sweep(LogId::of(DatabaseId(db.id)).bytes(), basis, entries);
        let visibility = DecisionVisibility::unrestricted();
        db.submit(&sweep, SWEEP_PRINCIPAL, &visibility, Timestamp(10)).unwrap();
        assert_eq!(db.witness_changes(&witness, &scope, Timestamp(10)).unwrap(), None);
        assert_eq!(total(&db, None, 10), expected);
        db.submit(&sweep, SWEEP_PRINCIPAL, &visibility, Timestamp(11)).unwrap();
        assert_eq!(db.witness_changes(&witness, &scope, Timestamp(11)).unwrap(), None);
        assert_eq!(total(&db, None, 11), expected);
        assert_eq!(total(&db, Some(basis), 9), expected);
        let submit = Submit {
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![43; 16], ops: Vec::new(),
            guards: vec![sealed.guard()], alternative: None, within: None,
        };
        assert!(matches!(db.submit(&submit, [4; 32], &visibility, Timestamp(11)), Ok(Evidence::Validated { .. })));
        let rows = Query { shape: Shape::Count, ..text() };
        let read = complete(db.read(&[rows], None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(11), None)).unwrap();
        assert_eq!(read.result.answers[0].answer, Answer::Count(0));
        let Mutation::Put { table, mut row } = put(3, "new event", b"subject") else { unreachable!() };
        row.expires = Some(rtdb_typed::submit::Instant::At(20));
        apply(&mut db, 12, vec![Mutation::Put { table, row }]);
        assert_eq!(db.witness_changes(&witness, &scope, Timestamp(12)).unwrap(), Some(db.cut().basis.version()));
    }

    #[test]
    fn inherited_grouped_carries_use_the_ancestor_clock_and_survive_purge() {
        let mut root = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = true;
        def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        def.indexes = [
            ("live", true, rtdb_typed::model::OnExpire::Drop),
            ("expiry", false, rtdb_typed::model::OnExpire::Fold),
            ("both", true, rtdb_typed::model::OnExpire::Fold),
        ].into_iter().map(|(name, keeps_erased, on_expire)| IndexDef { name: name.into(), kind: IndexKind::Total {
            group_by: vec!["body".into()], sums: vec!["amount".into()], keeps_erased, on_expire, overflow: Default::default(), bound: None,
        } }).collect();
        apply(&mut root, 1, vec![Mutation::DefineWithCoverage {
            def, visibility: None, uncovered_fields: ["body".into(), "amount".into()].into(),
        }]);
        let mut member = root.fork([2; 16], root.head, [8; 32], None).unwrap();
        let row = |id, group, amount, deadline, unit: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, group, unit) else { unreachable!() };
            row.expires = Some(Instant::At(deadline));
            row.columns.insert("amount".into(), Term::Value(Value::Int64(amount)));
            Mutation::Put { table, row }
        };
        apply(&mut member, 2, vec![row(1, "x", -7, 5, b"unit"), row(2, "x", 20, 9, b"unit")]);
        let older = member.head;
        apply(&mut member, 6, vec![row(2, "x", 11, 9, b"unit")]);
        apply(&mut member, 10, vec![row(3, "x", 100, 50, b"unit"), row(4, "other", 30, 50, b"open")]);
        let captured = member.head;
        apply(&mut root, 8, vec![Mutation::Erase(EraseUnits {
            units: [b"unit".to_vec()].into(), permit: [8; 32], hold: None,
        })]);

        let queries = ["live", "expiry", "both"].map(|index| Query {
            shape: Shape::Total { index: index.into(), group: vec![Value::Utf8("x".into())], frame: None },
            ..text()
        });
        let totals = |db: &MemoryDatabase, at| complete(db.read(&queries, at, &ReaderScope::Unrestricted, 1 << 20, Timestamp(20), None))
            .unwrap().result.answers.into_iter().map(|answer| answer.answer).collect::<Vec<_>>();
        let expected = [
            Answer::Total { count: 1, sums: vec![11] },
            Answer::Total { count: 1, sums: vec![-7] },
            Answer::Total { count: 2, sums: vec![4] },
        ];
        let zero = vec![Answer::Total { count: 0, sums: vec![0] }; 3];
        assert_eq!(totals(&member, None), expected);
        assert_eq!(totals(&member, Some(older)), zero);
        let scope = ReaderScope::Unrestricted;
        let read = complete(member.read(&queries, None, &scope, 1 << 20, Timestamp(10), None)).unwrap();
        let guard = read.recorded_answers.into_iter().last().flatten().unwrap().guard();
        let request = Submit {
            database_id: LogId::of(DatabaseId(member.id)).bytes(), retry_key: vec![11; 16],
            guards: vec![guard], ops: Vec::new(), alternative: None, within: None,
        };
        assert!(matches!(member.submit(&request, [4; 32], &scope.for_decision(), Timestamp(11)), Ok(Evidence::Validated { .. })));
        let early_fork = member.fork([3; 16], older, [7; 32], None).unwrap();
        assert_eq!(totals(&early_fork, None), zero);

        member.purge(Timestamp(14)).unwrap();
        assert_eq!(totals(&member, None), expected);
        assert_eq!(totals(&member, Some(captured)), expected);
        assert!(member.state.events().filter(|event| event.row.is_some()).all(|event| !event.erased(&[UnitDigest::of(b"unit")].into())));
        let descendant = member.fork([4; 16], member.head, [6; 32], None).unwrap();
        assert_eq!(totals(&descendant, None), expected);
        member.purge(Timestamp(15)).unwrap();
        assert_eq!(totals(&member, None), expected);
        member.restore(captured, Timestamp(16)).unwrap();
        assert_eq!(totals(&member, None), expected);
    }

    #[test]
    fn an_inherited_mask_does_not_repeat_a_group_already_transferred_by_a_sweep() {
        let mut root = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = true;
        def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
            group_by: vec!["body".into()], sums: vec![], keeps_erased: false, on_expire: rtdb_typed::model::OnExpire::Fold,
            overflow: Default::default(), bound: None,
        } }];
        apply(&mut root, 1, vec![Mutation::DefineWithCoverage { def, visibility: None, uncovered_fields: ["body".into()].into() }]);
        let mut member = root.fork([2; 16], root.head, [8; 32], None).unwrap();
        let Mutation::Put { table, mut row } = put(1, "x", b"subject") else { unreachable!() };
        row.expires = Some(Instant::At(6));
        apply(&mut member, 2, vec![Mutation::Put { table, row }]);
        let basis = member.head;
        let expired = member.expired_keys(basis, Timestamp(12), None).unwrap();
        let sweep = Submit::sweep(LogId::of(DatabaseId(member.id)).bytes(), basis, expired);
        member.submit(&sweep, SWEEP_PRINCIPAL, &DecisionVisibility::unrestricted(), Timestamp(12)).unwrap();
        apply(&mut root, 8, vec![Mutation::Erase(EraseUnits {
            units: [b"subject".to_vec()].into(), permit: [8; 32], hold: None,
        })]);
        let query = Query {
            shape: Shape::Total { index: "events".into(), group: vec![Value::Utf8("x".into())], frame: None },
            ..text()
        };
        let total = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(13), None))
            .unwrap().result.answers.into_iter().next().unwrap().answer;
        let expected = Answer::Total { count: 1, sums: vec![] };
        assert_eq!(total(&member), expected);
        member.purge(Timestamp(13)).unwrap();
        assert_eq!(total(&member), expected);
    }

    #[test]
    fn grouped_live_erase_keeps_the_uncovered_group_and_sum_once() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        def.indexes = vec![IndexDef { name: "kept".into(), kind: IndexKind::Total {
            group_by: vec!["body".into()], sums: vec!["amount".into()], keeps_erased: true,
            overflow: Default::default(), on_expire: Default::default(), bound: None,
        } }];
        apply(&mut db, 1, vec![Mutation::DefineWithCoverage {
            def, visibility: None, uncovered_fields: ["body".into(), "amount".into()].into(),
        }]);
        let row = |id, group, amount, unit: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, group, unit) else { unreachable!() };
            row.columns.insert("amount".into(), Term::Value(Value::Int64(amount)));
            Mutation::Put { table, row }
        };
        apply(&mut db, 2, vec![row(1, "a", -10, b"secret"), row(2, "b", 50, b"other")]);
        apply(&mut db, 3, vec![row(1, "a", -3, b"secret")]);
        let erase = Mutation::Erase(EraseUnits { units: [b"secret".to_vec()].into(), permit: [8; 32], hold: None });
        assert!(matches!(apply(&mut db, 4, vec![erase.clone()]), Evidence::Applied { .. }));
        apply(&mut db, 5, vec![erase]);
        let queries = ["a", "b"].map(|group| Query {
            shape: Shape::Total { index: "kept".into(), group: vec![Value::Utf8(group.into())], frame: None },
            ..text()
        });
        let read = complete(db.read(&queries, None, &ReaderScope::Unrestricted, 1 << 20, Timestamp(5), None)).unwrap();
        assert_eq!(read.result.answers[0].answer, Answer::Total { count: 1, sums: vec![-3] });
        assert_eq!(read.result.answers[1].answer, Answer::Total { count: 1, sums: vec![50] });
        assert!(!db.state.events().any(|event| event.erased(&[UnitDigest::of(b"secret")].into())));
    }

    #[test]
    fn grouped_expiry_uses_birth_coverage_and_keeps_each_group_through_sweep() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = true;
        def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
            group_by: vec!["body".into()], sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(),
            on_expire: rtdb_typed::model::OnExpire::Fold, bound: None,
        } }];
        let submit = |db: &mut MemoryDatabase, time: u8, ops| {
            let request = Submit {
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![time; 16],
                guards: Vec::new(), alternative: None, within: None, ops,
            };
            db.submit(&request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time)))
        };
        let declaration = |fields: &[&str]| Mutation::DefineWithCoverage {
            def: def.clone(), visibility: None, uncovered_fields: fields.iter().map(|name| (*name).to_owned()).collect(),
        };
        assert_eq!(submit(&mut db, 1, vec![declaration(&["body"])]), Err(Refusal::ErasedAggregateField));
        assert!(matches!(submit(&mut db, 2, vec![declaration(&["body", "amount"])]), Ok(Evidence::Applied { .. })));
        assert!(matches!(submit(&mut db, 3, vec![declaration(&["body"])]), Err(Refusal::IncompatibleDefinition { .. })));
        let row = |id, group, amount| {
            let Mutation::Put { table, mut row } = put(id, group, b"subject") else { unreachable!() };
            row.expires = Some(Instant::At(10));
            row.columns.insert("amount".into(), Term::Value(Value::Int64(amount)));
            Mutation::Put { table, row }
        };
        apply(&mut db, 4, vec![row(1, "one", 21), row(2, "one", -3), row(3, "two", 7)]);
        let scope = ReaderScope::Unrestricted;
        let queries = ["one", "two"].map(|group| Query {
            shape: Shape::Total { index: "events".into(), group: vec![Value::Utf8(group.into())], frame: None },
            ..text()
        });
        let expected = [Answer::Total { count: 2, sums: vec![18] }, Answer::Total { count: 1, sums: vec![7] }];
        let basis = db.cut().basis.position();
        let read = |db: &MemoryDatabase, at| complete(db.read(&queries, at, &scope, 1 << 20, Timestamp(10), None)).unwrap();
        let before = read(&db, Some(basis));
        let witness = db.register_witness(before.witnesses[0].as_ref().unwrap(), &scope).unwrap();
        let guard = before.recorded_answers.into_iter().next().unwrap().unwrap().guard();
        assert_eq!(before.result.answers.into_iter().map(|answer| answer.answer).collect::<Vec<_>>(), expected);
        let expired = db.expired_keys(basis, Timestamp(10), None).unwrap();
        assert_eq!(expired.len(), 3);
        let sweep = Submit::sweep(LogId::of(DatabaseId(db.id)).bytes(), basis, expired);
        let visibility = DecisionVisibility::unrestricted();
        db.submit(&sweep, SWEEP_PRINCIPAL, &visibility, Timestamp(10)).unwrap();
        db.submit(&sweep, SWEEP_PRINCIPAL, &visibility, Timestamp(11)).unwrap();
        for at in [Some(basis), None] {
            assert_eq!(read(&db, at).result.answers.into_iter().map(|answer| answer.answer).collect::<Vec<_>>(), expected);
        }
        assert_eq!(db.witness_changes(&witness, &scope, Timestamp(11)).unwrap(), None);
        let check = Submit {
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: vec![12; 16],
            guards: vec![guard], ops: Vec::new(), alternative: None, within: None,
        };
        assert!(matches!(db.submit(&check, [4; 32], &visibility, Timestamp(12)), Ok(Evidence::Validated { .. })));
    }

    #[test]
    fn a_sealed_witness_survives_elapsed_time_until_its_cut_is_retired() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let scope = ReaderScope::Unrestricted;
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "fox", b"one")]);
        let read = complete(db.read(&[text()], None, &scope, 1 << 20, Timestamp(2), None)).unwrap();
        let sealed = read.witnesses[0].as_ref().unwrap();
        let later = Timestamp(60 * 60 * 1_000_000);

        db.witness_time(later);
        let held = db.register_witness(sealed, &scope).unwrap();
        assert_eq!(db.witness_changes(&held, &scope, later).unwrap(), None);

        apply(&mut db, 3, vec![put(2, "owl", b"two")]);
        db.reclaim(db.cut().basis.version()).unwrap();
        assert_eq!(db.register_witness(sealed, &scope).err().unwrap().kind, DerivedReadToken::invalid().kind);
        assert_eq!(db.witness_changes(&held, &scope, later).unwrap_err().kind, DerivedReadToken::invalid().kind);
    }

    #[test]
    fn a_sealed_text_interest_ignores_score_drift_and_invalidates_on_a_new_hit() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let scope = ReaderScope::Unrestricted;
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, std::iter::once(put(1, "fox", b"one"))
            .chain((2..=101).map(|id| put(id, "owl", b"one"))).collect());
        let read = complete(db.read(&[text()], None, &scope, 1 << 20, Timestamp(2), None)).unwrap();
        let sealed = read.witnesses[0].as_ref().unwrap();
        let registration = db.register_witness(sealed, &scope).unwrap();
        let before = hits(&db, None);

        apply(&mut db, 3, vec![put(102, "owl", b"one")]);
        let after = hits(&db, None);
        assert_eq!(before[0].0, after[0].0);
        assert_ne!(before[0].1, after[0].1);
        assert_eq!(db.witness_changes(&registration, &scope, Timestamp(3)).unwrap(), None);

        apply(&mut db, 4, vec![put(103, "fox", b"one")]);
        assert_eq!(db.witness_changes(&registration, &scope, Timestamp(4)).unwrap(), Some(Version(db.cut().basis.position())));
    }
}
