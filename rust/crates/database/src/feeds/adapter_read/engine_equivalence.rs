//! Run identical typed operations through the embedded store and a seated writer on memory media.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, atomic::{AtomicI64, Ordering}}, time::Duration};

use rtdb_log::physical::{Next, SealEnvelope, Sealed};
use rtdb_budget::memory::MemoryBudget;
use rtdb_effects::{Effects, deterministic::{DeterministicEffects, FaultPlan, Seed}};
use rtdb_fold_persisted::durable_roots::{self, ColdImage};
use rtdb_index_witness::witness::WitnessEvidence;
use rtdb_log::{CellLimits, DatabaseLog, memory::KeeperCell};
use rtdb_typed::{
    changes::{ChangeAction, Replaced, RowChange, Selected},
    filter::{Column, Compare, Filter, Keyset, OrderKey, Predicate, ValidSelect, WitnessSelection},
    interest::{ChangeProjection, Selection},
    model::{ColumnDef, ColumnType, Defined, Row, TableDef, TableName, ValidTime, Value},
    query::{Answer, Projection, Query, Shape},
    read::AdapterRow,
    submit::{Alternative, Evidence, Guard, Instant, Mutation, PutRow, Refusal, Submit, Term},
    summary_witness::SummaryWitness,
};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{
    coord::{TimedCut, Version},
    timestamp::Timestamp,
    domain::{DomainDecl, DomainName},
    epochs::{DomainExpectation, EpochExpectation, EpochRefusal, ObservedEpochs},
    error::{ForbiddenKind, Kind, Result},
    scope::{DecisionScope, ScopeFilter},
    retry_identity::RetryIdentity,
};
use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerInterpreters, OpenerParts, PoolPorts, WriterHandle};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{AdapterReadEvidence, decode_wire_batch_to_rows};
use crate::{DatabaseHandle, feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest}, serving::{CommittedReadOutcome, HostedDatabase}};

const ID: Uuid = Uuid::from_bytes([7; 16]);
const PLACE: &[u8] = b"one";
const MEMORY: usize = 128 << 20;

struct NoCollection(rtdb_erasure::ByReachability);

impl rtdb_writer::reclaim::SuccessorSource for NoCollection {
    fn followed_successors(
        &self, store: Arc<UnitStore>, units: UnitStore, db: Uuid,
    ) -> Arc<dyn rtdb_fold_persisted::catalog::roots::FollowedSuccessors> {
        self.0.followed_successors(store, units, db)
    }

    fn successors_through(
        &self, store: Arc<UnitStore>, units: UnitStore, db: Uuid, chain: &[Uuid],
    ) -> Arc<dyn rtdb_catalog::Successors> {
        self.0.successors_through(store, units, db, chain)
    }
}

#[async_trait::async_trait]
impl rtdb_writer::reclaim::DomainReclaim for NoCollection {
    async fn admit_pending(&self, _: &rtdb_writer::ParkedFloor, _: Uuid, _: u64, _: [u8; 32]) -> Result<()> {
        // The writer registers every pending root, even on this non-retiring memory store.
        Ok(())
    }

    async fn collect(
        &self, _: &rtdb_writer::ParkedFloor, _: &DatabaseLog,
        _: &rtdb_log::physical::Versioned<rtdb_log::physical::Head>,
    ) -> Result<()> { Ok(()) }

    async fn run_erasures(&self, _: &rtdb_writer::ParkedFloor, _: &rtdb_log::KeeperTime, _: Uuid) -> Result<()> { Ok(()) }

    async fn owe_root(&self, _: &rtdb_writer::ParkedFloor, _: Uuid, _: Uuid, _: (u64, [u8; 32]), _: Option<u64>) -> Result<()> { Ok(()) }

    async fn page_kept_suspension(
        &self, _: &rtdb_writer::ParkedFloor, _: &rtdb_log::KeeperTime, _: Uuid, _: u64, _: rtdb_value::timestamp::Timestamp,
    ) {}
    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> { None }
    fn erasure_behind(&self, _: Uuid) -> Arc<rtdb_catalog::ErasureBehind> { Arc::default() }
    async fn dispose_ended(
        &self, _: &rtdb_writer::parked_floor::ParkedFloor, _: &rtdb_log::PoolLog, _: rtdb_log::ended::LogEnded,
    ) -> Result<rtdb_writer::reclaim::DisposalProgress> {
        Ok(rtdb_writer::reclaim::DisposalProgress::Pending)
    }
}

/// The comparison engine is supplied by the test assembly that owns both serving implementations.
pub trait Reference {
    /// An answer that the engine watches for its reader.
    type Watch;

    fn create(id: [u8; 16]) -> Self;
    fn cut(&self) -> TimedCut;
    fn observe(&self, request: rtdb_typed::replication::observation::Request)
        -> impl Future<Output = rtdb_typed::replication::observation::Observation>;
    fn control(&mut self, cut: TimedCut);
    fn submit(&mut self, request: &Submit, visibility: &DecisionScope, time: Timestamp) -> Evidence;
    fn epochs(&self, at: Option<Version>, expected: &EpochExpectation) -> std::result::Result<ObservedEpochs, EpochRefusal>;
    fn read(&self, query: &Query, at: Option<u64>, scope: &ScopeFilter, record: bool, max_bytes: Option<u64>)
        -> impl Future<Output = Result<Page>>;
    /// Restores the database to the commit `cap` by a commit at `time`.
    fn restore(&mut self, cap: u64, time: Timestamp);
    /// The next page of the feed after the commit `after`, as `scope` is given it.
    fn changes(&self, after: u64, selection: &Selection, scope: &ScopeFilter) -> Followed;
    /// Watches the recorded answer that `held` guards.
    fn watch(&self, held: &Guard, scope: &ScopeFilter) -> Self::Watch;
    /// The commit that ended a watched answer by `now`, or the first instant at which time alone can end it.
    fn verdict(&self, watch: &Self::Watch, scope: &ScopeFilter, now: Timestamp) -> std::result::Result<Option<Timestamp>, u64>;
}

pub struct Page {
    pub cut: TimedCut,
    pub answer: Answer<AdapterRow>,
    /// The guard over each recorded answer.
    pub recorded: Vec<Option<Guard>>,
}

/// One answer as a guard of each engine: each seals its own.
struct HeldAnswer {
    hosted: Guard,
    embedded: Guard,
}

/// One answer as each engine watches it.
struct Watched<W> {
    hosted: WitnessEvidence<WitnessSelection, SummaryWitness>,
    embedded: W,
}

struct InMemoryHostedHarness<R> {
    hosted: HostedDatabase,
    writer: Arc<WriterHandle>,
    keepers: KeeperCell,
    wall: Arc<AtomicI64>,
    embedded: R,
    serial: u8,
}

impl<R> InMemoryHostedHarness<R> {
    async fn open(embedded: R, effects: Effects) -> Self {
        let memory = MemoryBudget::new(MEMORY);
        let wall = Arc::new(AtomicI64::new(1));
        let settings = DatabaseSettings {
            staging_stock_bytes: 64 << 20,
            monotonic: effects.monotonic().clone(),
            wall: rtdb_effects::manual::SharedWall::over(wall.clone()),
            limits: rtdb_catalog::Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: Default::default(),
            flush_max_age: Duration::ZERO,
            cache_bytes: 8 << 20,
            memory: memory.clone(),
            buffer_bytes: 8 << 20,
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_lineage::lineage::fork_fence::FENCE_LEASE,
        };
        let units = rtdb_unit_store::memory::units();
        let domain = rtdb_keys::StorageDomain::new("domain").unwrap();
        let keepers = KeeperCell::simulated(
            CellLimits::TEST_DEFAULT.quiet(), rtdb_keys::memory::memory_segment_keys(domain.as_str()).unwrap(),
            effects.monotonic().clone(), effects.entropy().clone(),
        ).unwrap();
        keepers.set_time(1);
        let marks = rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            rtdb_log::terminal_register::Registers::in_memory(), domain.as_str().to_owned(), units.keys().clock().clone(),
        );
        let storage = DatabaseOpener::new(OpenerParts {
            replication: rtdb_log::physical::Replication::Standard,
            interpreters: OpenerInterpreters::aligned(),
            domain, units, settings,
            keys: Arc::new(rtdb_keys::memory::LocalKeyService::new(effects.entropy().clone())),
            parent_roots: Arc::new(durable_roots::ParentRoots::cached()),
            incidents: Arc::new(rtdb_observe::recording::IncidentRecorder::default()),
            reclaim: Arc::new(NoCollection(rtdb_erasure::ByReachability::without_retirement())),
            ports: PoolPorts { masking_marks: Some(marks), ..PoolPorts::isolated() },
        }).unwrap();
        let log = DatabaseLog::open(
            Arc::new(keepers.handle(1)), keepers.verifier(), CellLimits::TEST_DEFAULT, &keepers.scope(), ID,
        );
        let cold = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        durable_roots::put_birth_root(storage.store(), ID, &cold, None).await.unwrap();
        let current = log.create(cold.root.clone()).await.unwrap();
        let root = storage.parent_roots().image_of_head(&log.db, &current).await.unwrap().unwrap();
        let seal = SealEnvelope::new(&log.log_ref(), current.version, Next::Open { checkpoint: None, last_allowed: None });
        let Sealed::Hot { head, writer } = log.heads().seal(seal).await.unwrap() else { panic!("expected writer seat") };
        let won = rtdb_writer::recovery::Won {
            log, writer, version: head.version, root, tail: Vec::new(),
        };
        let writer = Arc::new(storage.writer_database(ID).await.unwrap());
        writer.open_writer(won).await.unwrap();
        let hosted = HostedDatabase::new(DatabaseHandle::open(writer.clone()), memory);
        Self { hosted, writer, keepers, wall, embedded, serial: 0 }
    }
}

fn run<R, F: Future<Output = ()>>(embedded: R, scenario: impl FnOnce(InMemoryHostedHarness<R>) -> F) {
    let runtime = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
    runtime.block_on(async {
        let pair = InMemoryHostedHarness::open(embedded, runtime.effects()).await;
        scenario(pair).await;
    });
}

#[cfg(test)]
#[test]
fn seated_writer_refuses_a_read_ahead_of_genesis() {
    run((), async |pair| {
        let head = pair.hosted.applied_head().await.unwrap().unmasked();
        assert_eq!(head.cut().basis.database_id(), *ID.as_bytes());
        let Err(error) = pair.hosted.adapter_read_columnar_bounded(
            vec![scan(1, None, false)], Some(u64::MAX), AdapterReadEvidence::None, &ScopeFilter::Unrestricted,
            &CancellationToken::new(), false, None, None, false,
        ).await else { panic!("read admitted ahead of genesis") };
        assert_eq!(error, rtdb_history::basis::basis_ahead());
    });
}

/// Unrun. An erase writes the copies of nine large rows in records of their own. Once it closed, a read of `sys.held` at each
/// position between them answers what the last position before them answers. No reader is refused, and the custodian of another
/// hold reads the same everywhere.
#[cfg(test)]
#[test]
fn a_read_of_the_held_copies_between_two_of_them_shows_none_and_is_not_refused() {
    use rtdb_typed::submit::{EraseUnits, HeldUnit, Hold, HoldAt};

    const ROWS: u8 = 9;
    const UNIT: &[u8] = b"unit/person";
    run((), async |mut pair| {
        let seat = pair.hosted.handle().adapter_writer().await.unwrap();
        let mut submit = async |ops: Vec<Mutation>| {
            pair.serial += 1;
            let time = i64::from(pair.serial) * 1_000_000;
            pair.keepers.set_time(time);
            pair.wall.store(time, Ordering::SeqCst);
            let request = Submit {
                database_id: seat.db_log.bytes(), retry_key: RetryIdentity::perpetual([pair.serial; 16]).unwrap(),
                ops, guards: vec![], alternative: None, within: None, fence_lineage: None, blinding: None,
            };
            let (receipt, _) = pair.hosted.handle().adapter_submit(
                seat.epoch, [4; 32], request, None, DecisionScope::unrestricted(),
            ).await.unwrap();
            assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{:?}", receipt.adapter);
            receipt.basis.position()
        };
        let mut before = submit(vec![Mutation::Define(TableDef {
            table: table(),
            columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Binary, nullable: false, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
        })]).await;
        for id in 0..ROWS {
            // Bytes that do not compress.
            let mut state = u64::from(id) + 1;
            let body = (0..1 << 19).map(|_| {
                state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                (state >> 56) as u8
            }).collect();
            before = submit(vec![Mutation::Put { table: table(), row: PutRow {
                id: vec![id], place: PLACE.to_vec(), units: [UNIT.to_vec()].into(), valid_from: None, valid_to: None,
                expires: None, bound_debits: Default::default(), columns: BTreeMap::from([("body".into(), Term::Value(Value::Binary(body)))]),
            } }]).await;
        }
        let closed = submit(vec![Mutation::Erase(EraseUnits {
            units: [UNIT.to_vec()].into(), permit: [8; 32], requested_at: None,
            hold: Some(Hold { id: b"hold".to_vec(), at: HoldAt::Place(PLACE.to_vec()), on: [(UNIT.to_vec(), HeldUnit::Stands)].into(), rows: [].into() }),
        })]).await;
        assert!(closed > before + 2, "copies lie in records of their own before the erase");

        let copies = async |scope: &ScopeFilter, at: u64| {
            let query = Query {
                predicate: Predicate {
                    table: rtdb_typed::model::retention_hold_definition().table, places: [PLACE.to_vec()].into(), families: BTreeSet::new(),
                    valid: ValidSelect::All, filter: None,
                },
                shape: Shape::PrimaryRows {
                    project: Projection::Columns(["source_id".into()].into()), limit: 100, after: None, include_system_from: false,
                },
                staged: Default::default(), section_after: None,
            };
            let CommittedReadOutcome::Read(mut read) = pair.hosted.adapter_read_columnar_bounded(
                vec![query], Some(at), AdapterReadEvidence::None, scope, &CancellationToken::new(), false, None, None, false,
            ).await.expect("no read is refused") else { panic!("unconditional read") };
            take_answer(&mut read.rows)
        };
        let count = |answer: &Answer<AdapterRow>| match answer { Answer::Rows { rows, .. } => rows.len(), other => panic!("rows, not {other:?}") };
        for (scope, kept) in [(ScopeFilter::Unrestricted, ROWS), (reader(&[b"hold"]), ROWS), (reader(&[b"other"]), 0)] {
            let earlier = copies(&scope, before).await;
            assert_eq!(count(&earlier), 0);
            for between in before + 1..closed { assert_eq!(copies(&scope, between).await, earlier, "at {between}"); }
            assert_eq!(count(&copies(&scope, closed).await), usize::from(kept));
        }
    });
}

impl<R: Reference> InMemoryHostedHarness<R> {
    async fn submit(&mut self, ops: Vec<Mutation>, guards: Vec<Guard>) -> Evidence {
        self.submit_as(&DecisionScope::unrestricted(), ops, guards, None).await
    }

    async fn submit_as(
        &mut self, visibility: &DecisionScope, ops: Vec<Mutation>, guards: Vec<Guard>, alternative: Option<Alternative>,
    ) -> Evidence {
        self.decide(visibility, ops, guards.clone(), guards, alternative).await
    }

    /// Whether the answer that `scope` holds still stands at the head.
    async fn stands(&mut self, scope: &ScopeFilter, held: &HeldAnswer) -> bool {
        let decided = self.decide(
            &scope.clone().for_decision(), vec![], vec![held.hosted.clone()], vec![held.embedded.clone()], None,
        ).await;
        match decided {
            Evidence::Validated { .. } => true,
            Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }) => false,
            decided => panic!("a guard alone holds or fails: {decided:?}"),
        }
    }

    fn tick(&mut self) -> Timestamp {
        self.serial += 1;
        let time = i64::from(self.serial) * 1_000_000;
        self.keepers.set_time(time);
        self.wall.store(time, Ordering::SeqCst);
        Timestamp(time)
    }

    /// Decides one submission of one caller on both engines, which must answer alike.
    async fn decide(
        &mut self, visibility: &DecisionScope, ops: Vec<Mutation>, guards: Vec<Guard>, embedded: Vec<Guard>,
        alternative: Option<Alternative>,
    ) -> Evidence {
        let Timestamp(time) = self.tick();
        let seat = self.hosted.handle().adapter_writer().await.unwrap();
        let mut key = [self.serial; 16];
        key[0] = 1;
        let request = Submit {
            database_id: seat.db_log.bytes(), retry_key: RetryIdentity::perpetual(key).unwrap(),
            ops, guards, alternative, within: None, fence_lineage: None, blinding: None,
        };
        let submitted = self.hosted.handle().adapter_submit(
            seat.epoch, [4; 32], request.clone(), None, visibility.clone(),
        ).await;
        let (actual, decided_at) = match submitted {
            Ok((receipt, _)) => (receipt.adapter.unwrap(), receipt.system_time),
            // The wire gives this error and the refusal one reason.
            Err(error) if error.is(&Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable)) =>
                (Evidence::Unrecorded(Refusal::ProtectedRowUnreadable), Timestamp(time)),
            Err(error) => panic!("submit {} {error:?}", self.serial),
        };
        let captured = self.hosted.applied_head().await.unwrap().unmasked();
        // A decision that is not recorded leaves no typed entry, but a flush can publish a control at the same time.
        let predecessor = match &actual {
            Evidence::Applied { head, .. } => head.cut.through.0 - 1,
            Evidence::Unrecorded(_) | Evidence::Validated { .. } => captured.cut().basis.position(),
            Evidence::Refused(_) => panic!("unexpected submit outcome {actual:?}"),
        };
        for position in self.embedded.cut().basis.position() + 1..=predecessor {
            let control = crate::ordered_reads::adapter_read_cut(&captured, self.hosted.files(), Some(position)).await.unwrap();
            self.embedded.control(control);
        }
        let judged_at = if matches!(actual, Evidence::Unrecorded(_) | Evidence::Validated { .. }) { Timestamp(time) } else { decided_at };
        let expected = self.embedded.submit(&Submit { guards: embedded, ..request }, visibility, judged_at);
        // The hosted digest commits to the encoded log frame, the embedded digest to the judged batch.
        let decision = |mut evidence: Evidence| {
            if let Evidence::Applied { batch_digest, .. } = &mut evidence { *batch_digest = [0; 32]; }
            evidence
        };
        assert_eq!(decision(actual.clone()), decision(expected));
        actual
    }

    async fn apply(&mut self, ops: Vec<Mutation>) -> u64 {
        assert!(self.submit(ops, vec![]).await.applied_primary());
        self.embedded.cut().basis.position()
    }

    async fn page(&self, query: Query, at: Option<u64>, record: bool) -> Result<Answer<AdapterRow>> {
        self.page_as(&ScopeFilter::Unrestricted, query, at, record).await.map(|(answer, _)| answer)
    }

    /// The answer at the head that `scope` reads, and a guard over it.
    async fn held(&self, scope: &ScopeFilter, query: &Query) -> (Answer<AdapterRow>, HeldAnswer) {
        let (answer, held) = self.page_as(scope, query.clone(), None, true).await.unwrap();
        (answer, held.expect("a recorded answer"))
    }

    /// The answer at the head that `scope` reads, watched from there on.
    async fn watched(&self, scope: &ScopeFilter, query: &Query) -> (Answer<AdapterRow>, Watched<R::Watch>) {
        let (answer, held) = self.held(scope, query).await;
        let Guard::Answer { sealed, recipe } = &held.hosted else { panic!("a guard over an answer") };
        let head = self.hosted.adapter_witness_head().await.unwrap();
        let mut charge = MemoryBudget::new(1 << 20).try_reserve(0).unwrap();
        let (hosted, _) = self.hosted.read_tokens().open_held_answer_witness(
            sealed, Some(recipe), &head, scope, Arc::get_mut(&mut charge).unwrap(),
        ).await.unwrap();
        (answer, Watched { hosted, embedded: self.embedded.watch(&held.embedded, scope) })
    }

    /// The commit that ended a watched answer, which both engines must name alike.
    async fn ended(&self, scope: &ScopeFilter, watched: &Watched<R::Watch>) -> Option<u64> {
        let [hosted, embedded] = self.verdicts(scope, watched, Timestamp(i64::from(self.serial) * 1_000_000)).await;
        assert_eq!(hosted.err(), embedded.err());
        hosted.err()
    }

    /// What each engine says at `now` of a watched answer.
    async fn verdicts(
        &self, scope: &ScopeFilter, watched: &Watched<R::Watch>, now: Timestamp,
    ) -> [std::result::Result<Option<Timestamp>, u64>; 2] {
        use rtdb_tx::transact::LiveWitness;

        let head = self.hosted.adapter_witness_head().await.unwrap();
        let (judged, _) = self.hosted.adapter_live_witness(&head, &watched.hosted, scope, now, &Default::default()).await.unwrap();
        let hosted = match judged {
            LiveWitness::Invalidated { at } => Err(at.0),
            LiveWitness::Stable { expiry } => Ok(expiry),
        };
        [hosted, self.embedded.verdict(&watched.embedded, scope, now)]
    }

    /// The hits of a text or a vector read and what the page says of them, which both engines must give `scope` alike.
    async fn ranked(&self, scope: &ScopeFilter, query: &Query) -> Ranking {
        let embedded = ranking(self.embedded.read(query, None, scope, false, None).await.unwrap().answer);
        let CommittedReadOutcome::Read(mut read) = self.hosted.adapter_read_columnar_bounded(
            vec![query.clone()], None, AdapterReadEvidence::None, scope, &CancellationToken::new(), false, None, None, false,
        ).await.unwrap() else { panic!("unconditional read") };
        assert_eq!(ranking(read.rows.answers.pop().unwrap().answer), embedded);
        embedded
    }

    /// The cut at which the hosted engine answers a reader that must see `position`.
    async fn at_least(&self, position: u64) -> Result<u64> {
        let min_cut = crate::MinCut { position, until: bijection_effects::Tick::from_std(std::time::Instant::now()) };
        let outcome = self.hosted.adapter_read_at_least_columnar_bounded(
            vec![scan(9, None, false)], min_cut, AdapterReadEvidence::None, &ScopeFilter::Unrestricted, &CancellationToken::new(),
            false, None, None, false,
        ).await?;
        let CommittedReadOutcome::Read(read) = outcome else { panic!("unconditional read") };
        Ok(read.rows.cut.basis.position())
    }

    /// Reads one page of one reader on both engines, which must answer alike.
    async fn page_as(
        &self, scope: &ScopeFilter, query: Query, at: Option<u64>, record: bool,
    ) -> Result<(Answer<AdapterRow>, Option<HeldAnswer>)> {
        let memory = self.embedded.read(&query, at, scope, record, None).await;
        let hosted = self.hosted.adapter_read_columnar_bounded(
            vec![query], at, AdapterReadEvidence::None, scope, &CancellationToken::new(), false, None, None, record,
        ).await;
        let mut memory = match memory {
            Ok(read) => read,
            Err(error) => {
                let Err(refusal) = hosted else { panic!("only embedded refused {:?}", error) };
                assert_eq!(refusal, error);
                return Err(refusal);
            }
        };
        let CommittedReadOutcome::Read(read) = hosted.expect("only hosted refused") else { panic!("unconditional read") };
        let mut rows = read.rows;
        assert_eq!(rows.cut, memory.cut);
        assert_eq!(memory.recorded.len(), usize::from(record));
        assert_eq!(rows.recorded_answers.len(), memory.recorded.len());
        assert_eq!(rows.recorded_answers.first().is_some_and(Option::is_some), record);
        assert_eq!(memory.recorded.first().is_some_and(Option::is_some), record);
        let held = match (rows.recorded_answers.first().cloned().flatten(), memory.recorded.pop().flatten()) {
            (Some(recorded), Some(embedded)) => {
                let tokens = self.hosted.read_tokens();
                let hosted = rows.hold_answer(&tokens, &recorded).await.unwrap().guard();
                rows.confirm_answers(&tokens).await.unwrap();
                Some(HeldAnswer { hosted, embedded })
            }
            _ => None,
        };
        let actual = take_answer(&mut rows);
        assert_eq!(actual, memory.answer);
        Ok((actual, held))
    }

    /// The changes of the place [`PLACE`] of `def` after `after`, which both engines must give `scope` alike.
    async fn followed(&self, def: &TableDef, after: u64, scope: &ScopeFilter) -> Vec<(u64, Selected)> {
        let defined = Definitions::from([(0, Some(def.clone()))]);
        let Followed::Page { changes: hosted, .. } = self.hosted_changes(&defined, after, scope).await else { panic!("an open feed") };
        let Followed::Page { changes: embedded, .. } = self.embedded.changes(after, &followed_place(), scope) else { panic!("an open feed") };
        assert_eq!(hosted, embedded);
        hosted
    }

    /// The next page of the hosted feed after `after`, as the adapter turns it into changes for its client.
    async fn hosted_changes(&self, defined: &Definitions, after: u64, scope: &ScopeFilter) -> Followed {
        use rtdb_value::{ordered::StructFields, place::{place_key_range, split_key}, time::Interval, value::Value as Cell};

        let selection = followed_place();
        let request = AdapterChangesRequest {
            columns: None, table: table().table_ref(), ranges: vec![place_key_range(PLACE).unwrap()], pinned_rows: BTreeMap::new(),
            after, after_event: None, scan_events: None, holds_nothing_at: None, through: None, scope: scope.clone(),
        };
        let (through, touches, times) = match self.hosted.adapter_changes(request, &CancellationToken::new()).await.unwrap() {
            AdapterChanges::Touches { through, touches, times, .. } => (through, touches, times),
            AdapterChanges::Restored { past, .. } => return Followed::Restored { cap: past.cap(), at: past.at() },
            AdapterChanges::Expired { .. } => return Followed::Ended,
        };
        let def = definition(defined, through);
        let rows = def.clone().map(Defined::fresh);
        let mut changes = Vec::new();
        // A page drops the touches that show this reader nothing.
        for mut touch in touches.into_iter().filter(|touch| !touch.withheld && (touch.visible || !touch.before.is_empty())) {
            if def.is_none() {
                // No row outlives the drop that ends the page.
                if matches!(touch.change, AdapterChange::Put { .. } | AdapterChange::Delete | AdapterChange::InstantSeries(_)
                    | AdapterChange::ErasedSample) { continue; }
                touch.before.clear();
            }
            let row = |valid: Interval, cells: &StructFields<Cell>| -> Row {
                let rows = rows.as_ref().expect("a defined table");
                rtdb_tx::typed::cells::projected_row(rows, &touch.key, valid, cells, None, |_| Ok(())).unwrap()
            };
            let action = match &touch.change {
                AdapterChange::Put { cells, valid } => ChangeAction::Put(row(*valid, cells)),
                AdapterChange::Delete => ChangeAction::Delete,
                AdapterChange::InstantSeries(edit) => ChangeAction::InstantSeries(edit.clone()),
                AdapterChange::ErasedImage | AdapterChange::ErasedRemoval => ChangeAction::Erased,
                AdapterChange::Erase { end } if end.as_deref().is_some_and(|end| end.strip_suffix(&[0]) == Some(touch.key.as_slice())) =>
                    ChangeAction::Erased,
                AdapterChange::Schema => ChangeAction::Schema,
                AdapterChange::Erase { .. } | AdapterChange::ErasedSample | AdapterChange::ErasedUnnamed => ChangeAction::ErasedAddress,
            };
            if matches!(action, ChangeAction::Schema | ChangeAction::ErasedAddress) {
                let change = RowChange { table: table(), place: Vec::new(), id: Vec::new(), before: Vec::new(), action };
                changes.push((touch.at, Selected { change, replaced: Replaced::NotStated }));
                continue;
            }
            let (place, id) = split_key(&touch.key).unwrap();
            let change = RowChange {
                table: table(), place: place.to_vec(), id: id.to_vec(), action,
                before: touch.before.iter().map(|(valid, cells)| row(*valid, cells)).collect(),
            };
            let selected = change.select_valid(
                &selection, ValidSelect::All, touch.visible, times[&touch.at].0, def.as_ref(), touch.origin, |row: Row| row,
            ).unwrap();
            changes.extend(selected.map(|selected| (touch.at, selected)));
        }
        Followed::Page { through, changes }
    }

    /// Gives the embedded engine the control entries that the hosted log holds through `through`.
    fn mirror_controls(&mut self, through: u64) {
        let now = Timestamp(i64::from(self.serial) * 1_000_000);
        for position in self.embedded.cut().basis.position() + 1..=through {
            let system_time = now.max(self.embedded.cut().system_time);
            self.embedded.control(TimedCut { basis: rtdb_value::coord::Cut::new(*ID.as_bytes(), position), system_time });
        }
    }

    /// Restores both engines to the commit `cap` and answers the version of the restore.
    async fn restore(&mut self, cap: u64) -> u64 {
        let captured = self.hosted.applied_head().await.unwrap().unmasked();
        let to = crate::ordered_reads::adapter_read_cut(&captured, self.hosted.files(), Some(cap)).await.unwrap().system_time;
        let now = self.tick();
        self.writer.restore_to(to).await.unwrap();
        let at = self.writer.applied_head().await.unwrap().meta.restores().last().unwrap().at;
        self.mirror_controls(at - 1);
        self.embedded.restore(cap, now);
        assert_eq!(self.embedded.cut().basis.position(), at);
        at
    }

    /// What a read of `engine` at `at` shows `scope` of the followed place.
    async fn held_at(&self, engine: Engine, defined: &Definitions, at: u64, scope: &ScopeFilter) -> Held {
        let Some(def) = definition(defined, at) else { return Held::new() };
        let mut query = scan(100, None, false);
        if def.instant_series() {
            query.shape = Shape::InstantSeries { reduction: None, direction: rtdb_typed::query::SeriesDirection::Ascending, ids: [vec![7]].into(), prefix: None, limit: 100, after: None };
        }
        let answer = match engine {
            Engine::Embedded => self.embedded.read(&query, Some(at), scope, false, None).await.unwrap().answer,
            Engine::Hosted => {
                let CommittedReadOutcome::Read(mut read) = self.hosted.adapter_read_columnar_bounded(
                    vec![query], Some(at), AdapterReadEvidence::None, scope, &CancellationToken::new(), false, None, None, false,
                ).await.unwrap() else { panic!("unconditional read") };
                take_answer(&mut read.rows)
            }
        };
        let Answer::Rows { rows, resume: None } = answer else { panic!("one whole page") };
        rows.iter().map(|(row, _)| shown(row)).collect()
    }

    /// Takes the pages of the reader's engine up to the head, as the spec tells a follower to.
    async fn catch_up(&self, defined: &Definitions, reader: &mut Follower) {
        let head = self.embedded.cut().basis.position();
        while reader.cursor < head {
            let before = reader.cursor;
            let page = match reader.engine {
                Engine::Hosted => self.hosted_changes(defined, before, &reader.scope).await,
                Engine::Embedded => self.embedded.changes(before, &followed_place(), &reader.scope),
            };
            let again = match page {
                Followed::Page { through, changes } => {
                    reader.cursor = through;
                    let mut unnamed = false;
                    for (_, selected) in &changes { unnamed |= take_change(&mut reader.held, &selected.change); }
                    unnamed
                }
                Followed::Restored { cap, at } => {
                    reader.cursor = at;
                    before > cap
                }
                Followed::Ended => {
                    reader.cursor = head;
                    true
                }
            };
            assert!(reader.cursor > before, "a page advances its reader: {reader:?}");
            if again {
                reader.held = self.held_at(reader.engine, defined, reader.cursor, &reader.scope).await;
                reader.read_again += 1;
            }
        }
    }

    /// Runs `script` on both engines. A reader of each scope starts at each of its commits on each engine, and one more follows
    /// from the start and reads after every commit. At the end each must hold what a read of either engine shows him.
    async fn follow_script(&mut self, scopes: &[ScopeFilter], flushed: bool, script: Vec<Step>) -> (Vec<u64>, Vec<Follower>) {
        let mut defined = Definitions::from([(0, None)]);
        let mut cuts: Vec<u64> = Vec::new();
        let mut readers: Vec<Follower> = Vec::new();
        let born = |since, engine, scope: &ScopeFilter, held| Follower {
            engine, scope: scope.clone(), since, cursor: since, held, read_again: 0,
        };
        let mut live: Vec<_> = scopes.iter().flat_map(|scope| Engine::BOTH.map(|engine| born(0, engine, scope, Held::new()))).collect();
        readers.extend(scopes.iter().flat_map(|scope| Engine::BOTH.map(|engine| born(0, engine, scope, Held::new()))));
        for step in script {
            let (at, def) = match step {
                Step::Write(ops) => {
                    let def = ops.iter().fold(definition(&defined, u64::MAX), |def, op| match op {
                        Mutation::Define(next) | Mutation::DefineGoverned { def: next, .. } => Some(next.clone()),
                        Mutation::DropTable { .. } => None,
                        _ => def,
                    });
                    (self.apply(ops).await, def)
                }
                Step::RestoreTo(step) => (self.restore(cuts[step]).await, definition(&defined, cuts[step])),
            };
            defined.insert(at, def);
            cuts.push(at);
            if flushed { self.writer.flush().await.unwrap(); }
            let head = self.hosted.applied_head().await.unwrap().unmasked().cut().basis.position();
            self.mirror_controls(head);
            for reader in &mut live { self.catch_up(&defined, reader).await; }
            for scope in scopes {
                for engine in Engine::BOTH {
                    let held = self.held_at(engine, &defined, at, scope).await;
                    readers.push(born(at, engine, scope, held));
                }
            }
        }
        readers.append(&mut live);
        let head = self.embedded.cut().basis.position();
        for reader in &mut readers {
            self.catch_up(&defined, reader).await;
            for engine in Engine::BOTH {
                assert_eq!(reader.held, self.held_at(engine, &defined, head, &reader.scope).await, "read by {engine:?}, flushed {flushed}: {reader:?}");
            }
        }
        (cuts, readers)
    }
}

/// One answer of a feed, as its reader acts on it.
#[derive(Debug)]
pub enum Followed {
    /// The changes through a version, each at its position.
    Page { through: u64, changes: Vec<(u64, Selected)> },
    /// The state at `at` is the one at `cap`. A reader who stands at the cap keeps what he holds, and any other reads again at `at`.
    Restored { cap: u64, at: u64 },
    /// The reader reads again.
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Engine { Hosted, Embedded }

impl Engine {
    const BOTH: [Self; 2] = [Self::Hosted, Self::Embedded];
}

enum Step {
    Write(Vec<Mutation>),
    /// Restores to the commit of this step.
    RestoreTo(usize),
}

/// The definition of the followed table from each version on, `None` where there is no table.
type Definitions = BTreeMap<u64, Option<TableDef>>;

fn definition(defined: &Definitions, at: u64) -> Option<TableDef> {
    defined.range(..=at).next_back().and_then(|(_, def)| def.clone())
}

/// What a reader holds of the followed place: the sequence of each row by its id, or the value of each sample by its instant.
type Held = BTreeMap<i64, i64>;

#[derive(Debug)]
struct Follower {
    engine: Engine,
    scope: ScopeFilter,
    /// The version of the read that he started from.
    since: u64,
    cursor: u64,
    held: Held,
    read_again: usize,
}

fn followed_place() -> Selection {
    Selection {
        table: table(), places: [PLACE.to_vec()].into(), families: BTreeSet::new(), filter: None, projection: ChangeProjection::Full,
    }
}

fn row_number(id: &[u8]) -> i64 { u32::from_be_bytes(id.try_into().unwrap()).into() }

fn shown(row: &Row) -> (i64, i64) {
    match (row.columns.get("seq"), row.columns.get("value")) {
        (Some(Value::Int64(seq)), None) => (row_number(&row.id), *seq),
        (None, Some(Value::Binary(value))) => (row.valid.from, value[0].into()),
        _ => panic!("a row or a sample: {row:?}"),
    }
}

/// Applies one change to what a reader holds. True if it names no row, so that he reads again.
fn take_change(held: &mut Held, change: &RowChange) -> bool {
    use rtdb_typed::instant::Op;

    match &change.action {
        ChangeAction::Put(row) => { held.extend([shown(row)]); }
        ChangeAction::Delete | ChangeAction::Erased => { held.remove(&row_number(&change.id)); }
        ChangeAction::InstantSeries(edit) => match &edit.op {
            Op::Put(sample) => { held.insert(sample.at_micros, sample.value[0].into()); }
            op => held.retain(|at, _| !op.covers(*at)),
        },
        ChangeAction::Schema | ChangeAction::ErasedAddress => return true,
        ChangeAction::Touched => panic!("a page of images"),
    }
    false
}

fn take_answer(rows: &mut super::AdapterRows) -> Answer<AdapterRow> {
    let answer = rows.answers.pop().unwrap();
    match rows.columnar_answers.remove(&0) {
        Some(page) => {
            let rows = decode_wire_batch_to_rows(&answer.def, &page.batch).unwrap();
            Answer::Rows { rows, resume: page.resume }
        }
        None => answer.answer,
    }
}

/// What a ranked page tells its reader.
#[derive(Debug, PartialEq)]
struct Ranking {
    hits: Vec<(u32, rtdb_typed::model::F64)>,
    more: bool,
    scores_may_be_sampled: bool,
    /// Whether a vector page left out no row, and how many rows it examined.
    served: Option<(bool, u64)>,
}

fn ranking(answer: Answer<AdapterRow>) -> Ranking {
    let (page, served) = match answer {
        Answer::Ranked(page) => (page, None),
        Answer::Nearest { page, served } => (page, Some((served.exact, served.examined))),
        answer => panic!("a ranked page: {answer:?}"),
    };
    Ranking {
        hits: page.rows.into_iter().map(|((row, _), score)| (u32::from_be_bytes(row.id.try_into().unwrap()), score)).collect(),
        more: page.resume.is_some(), scores_may_be_sampled: page.footprint.text_scores_may_be_sampled, served,
    }
}

fn reader(labels: &[&[u8]]) -> ScopeFilter {
    let labels: BTreeSet<Vec<u8>> = labels.iter().map(|label| label.to_vec()).collect();
    ScopeFilter::scoped(rtdb_value::scope::ScopeGrant { read: labels.clone(), write: labels })
}

/// [`define`] with a label in each row, which decides who may read it.
fn labelled() -> TableDef {
    let Mutation::Define(mut def) = define(false) else { unreachable!() };
    def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    def
}

fn governed(def: TableDef, column: &str) -> Mutation {
    Mutation::DefineGoverned { def, visibility: rtdb_value::scope::ScopeTagColumn { column: column.into() } }
}

fn put_labelled(id: u32, seq: i64, label: &[u8]) -> Mutation {
    let Mutation::Put { table, mut row } = put(id, seq, None) else { unreachable!() };
    row.columns.insert("label".into(), Term::Value(Value::Binary(label.to_vec())));
    Mutation::Put { table, row }
}

fn table() -> TableName { TableName::new("app", "records").unwrap() }

/// A second restore goes further back than the first and undoes it.
pub fn an_at_least_read_never_answers_a_cut_that_a_restore_undid<R: Reference>() {
    run(R::create(*ID.as_bytes()), async |mut pair| {
        pair.submit(vec![define(false)], vec![]).await;
        let mut cuts = Vec::new();
        for id in 1..=3 {
            pair.submit(vec![put(id, i64::from(id), None)], vec![]).await;
            cuts.push(pair.embedded.cut().basis.position());
        }
        for cap in [cuts[1], cuts[0]] {
            let marker = pair.restore(cap).await;
            for position in cap..=marker {
                if position == cap || position == marker {
                    assert!(pair.at_least(position).await.unwrap() >= position, "{position} stands");
                    continue;
                }
                let refusal = pair.at_least(position).await.unwrap_err();
                assert_eq!(refusal.code.name, rtdb_value::error::CUT_UNDONE, "{position} is undone");
                let named = |key| refusal.context.get(key).and_then(|value| value.as_u64());
                assert_eq!((named("cap-position"), named("restored-marker")), (Some(cap), Some(marker)));
            }
            pair.submit(vec![put(9, 9, None)], vec![]).await;
        }
    });
}

fn define(valid_time: bool) -> Mutation {
    Mutation::Define(TableDef {
        table: table(),
        columns: vec![ColumnDef { name: "seq".into(), ty: ColumnType::Int64, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: valid_time.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
    })
}

fn put(id: u32, seq: i64, valid: Option<(i64, i64)>) -> Mutation {
    Mutation::Put { table: table(), row: PutRow {
        id: id.to_be_bytes().to_vec(), place: PLACE.to_vec(), units: BTreeSet::new(),
        valid_from: valid.map(|(from, _)| Instant::At(from)), valid_to: valid.map(|(_, to)| Instant::At(to)),
        expires: None, bound_debits: Default::default(),
        columns: BTreeMap::from([("seq".into(), Term::Value(Value::Int64(seq)))]),
    }}
}

fn scan(limit: u32, after: Option<Keyset>, descending: bool) -> Query {
    let shape = if descending {
        Shape::Rows { project: Projection::All, order: vec![OrderKey { column: Column::Id, descending }], limit, after }
    } else {
        Shape::PrimaryRows { project: Projection::All, limit, after, include_system_from: false }
    };
    Query {
        predicate: Predicate {
            table: table(), places: BTreeSet::from([PLACE.to_vec()]), families: BTreeSet::new(),
            valid: ValidSelect::All, filter: None,
        },
        shape, staged: Default::default(), section_after: None,
    }
}

fn point(id: u32) -> Query {
    let mut query = scan(1, None, false);
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Id, op: Compare::Eq, value: Value::Id(id.to_be_bytes().to_vec()),
    });
    query
}

pub fn transition_observations<R: Reference>() {
    use rtdb_typed::replication::{Continuation, observation::{self, Observation, Request}};
    use rtdb_typed::submit::EraseUnits;

    async fn hosted(db: &HostedDatabase, request: Request) -> Observation {
        let cancel = CancellationToken::new();
        let body = observation::encode(&request).unwrap();
        let request = observation::from_wire(&body).unwrap();
        let reading = db.observe_transitions(&request, &ScopeFilter::Unrestricted, &cancel).await.unwrap();
        let encoded = reading.render(|answer| observation::encode(&answer)).unwrap();
        let (bytes, _grants) = encoded.clear(&cancel).await.unwrap().into_parts();
        let captured = observation::from_wire::<observation::HostedCapture>(&bytes).unwrap();
        assert_eq!(captured.capture.head.basis.database_id(), *ID.as_bytes());
        captured.check(&request).unwrap();
        captured.capture.observation
    }

    run(R::create(*ID.as_bytes()), async |mut pair| {
        pair.hosted = pair.hosted.with_capability_scope("pool".into(), ID.as_bytes().to_vec());
        let Mutation::Define(def) = define(false) else { unreachable!() };
        pair.apply(vec![governed(def, rtdb_typed::model::PLACE)]).await;
        let Mutation::Put { table: name, mut row } = put(1, 10, None) else { unreachable!() };
        row.units.insert(b"unit/gone".to_vec());
        pair.apply(vec![Mutation::Put { table: name, row }]).await;
        assert!(matches!(hosted(&pair.hosted, Request::Standing).await, Observation::Standing));
        assert!(matches!(pair.embedded.observe(Request::Standing).await, Observation::Standing));
        let baseline = Request::Baseline {
            relations: vec![observation::relation(&table(), PLACE)], dependencies: BTreeSet::new(),
        };
        assert!(pair.hosted.observe_transitions(&baseline, &reader(&[PLACE]), &CancellationToken::new()).await.is_err());
        let Observation::Baseline { tip: remote, baseline: rows } = hosted(&pair.hosted, baseline.clone()).await
            else { panic!("hosted baseline") };
        let Observation::Baseline { tip: local, baseline: expected } = pair.embedded.observe(baseline).await
            else { panic!("embedded baseline") };
        assert_eq!(rows.records.len(), 1);
        assert_eq!(observation::encode(&rows).unwrap(), observation::encode(&expected).unwrap());
        assert_eq!(remote.dependencies, local.dependencies);
        assert_eq!(remote.position, local.position);
        let resume = |prior| Request::Resume { prior, through: None };
        let mut malformed = remote.clone();
        malformed.digest[0] ^= 1;
        assert!(pair.hosted.observe_transitions(
            &resume(malformed), &ScopeFilter::Unrestricted, &CancellationToken::new(),
        ).await.is_err());
        assert!(matches!(hosted(&pair.hosted, resume(remote.clone())).await, Observation::Resumed(Continuation::Current(_))));
        assert!(matches!(pair.embedded.observe(resume(local.clone())).await, Observation::Resumed(Continuation::Current(_))));
        pair.apply(vec![put(2, 20, None)]).await;
        let Observation::Resumed(Continuation::Changes((remote, edits))) = hosted(&pair.hosted, resume(remote)).await
            else { panic!("hosted suffix") };
        let Observation::Resumed(Continuation::Changes((local, expected))) = pair.embedded.observe(resume(local)).await
            else { panic!("embedded suffix") };
        assert!(edits.iter().any(|turn| !turn.edits.is_empty()));
        assert_eq!(observation::encode(&edits).unwrap(), observation::encode(&expected).unwrap());
        pair.apply(vec![Mutation::Erase(EraseUnits {
            units: [b"unit/gone".to_vec()].into(), permit: [8; 32], hold: None, requested_at: None,
        })]).await;
        let affected = BTreeSet::from([observation::unit_id(b"unit/gone")]);
        for answer in [
            hosted(&pair.hosted, resume(remote.clone())).await,
            pair.embedded.observe(resume(local.clone())).await,
        ] {
            assert!(matches!(answer, Observation::Resumed(Continuation::Invalidated { closed }) if closed == affected));
        }
        let page = |tip| Request::ReconcilePage(observation::ClosurePage {
            basis: observation::ClosureBasis::new(tip), manifest: [1; 32], ordinal: 0, terminal: true,
            dependencies: affected.clone(),
        });
        for answer in [
            hosted(&pair.hosted, page(&remote)).await,
            pair.embedded.observe(page(&local)).await,
        ] {
            assert!(matches!(answer, Observation::ReconciledPage { closed, .. } if closed == affected));
        }
        let Observation::ReconciledPage { revision, coverage, .. } = hosted(&pair.hosted, page(&remote)).await
            else { panic!("hosted closure page") };
        let scope = observation::ClosureBasis::new(&remote);
        let unrelated = (0..256).map(|id| format!("outside/{id}").into_bytes())
            .find(|unit| !scope.scope().contains(&observation::unit_id(unit))).unwrap();
        pair.apply(vec![Mutation::Erase(EraseUnits {
            units: [unrelated].into(), permit: [9; 32], hold: None, requested_at: None,
        })]).await;
        let Observation::ReconciledPage { revision: changed, coverage: retained, closed, .. } =
            hosted(&pair.hosted, page(&remote)).await else { panic!("lost inventory") };
        assert_ne!(revision, changed);
        assert_eq!(coverage, retained);
        assert_eq!(closed, affected);
        for answer in [
            hosted(&pair.hosted, Request::Reconcile { prior: remote }).await,
            pair.embedded.observe(Request::Reconcile { prior: local }).await,
        ] {
            assert!(matches!(answer, Observation::Reconciled { closed, .. } if closed == affected));
        }
    });
}

pub fn primary_pages_and_invalid_cursors<R: Reference>() {
    run(R::create(*ID.as_bytes()), async |mut pair| {
        pair.apply(vec![define(false)]).await;
        let cut = pair.apply((1..=7).map(|id| put(id, id.into(), None)).collect()).await;
        for max_page_bytes in [0, 1] {
            let query = scan(2, None, false);
            let scope = ScopeFilter::Unrestricted;
            let Err(memory) = pair.embedded.read(&query, None, &scope, true, Some(max_page_bytes)).await
                else { panic!("embedded read exceeded its page ceiling") };
            let Err(hosted) = pair.hosted.adapter_read_columnar_bounded(
                vec![query], None, AdapterReadEvidence::None, &scope, &CancellationToken::new(), false, Some(max_page_bytes), None, true,
            ).await else { panic!("hosted read exceeded its page ceiling") };
            assert_eq!(hosted, memory);
        }
        for reverse in [false, true] {
            let mut after = None;
            let mut ids = Vec::new();
            for n in 0..4 {
                let query = scan(2, after.take(), reverse);
                let Answer::Rows { rows, resume } = pair.page(query, Some(cut), n % 2 == 0).await.unwrap() else { panic!() };
                ids.extend(rows.into_iter().map(|(row, _)| u32::from_be_bytes(row.id.try_into().unwrap())));
                assert_eq!(resume.is_some(), n < 3);
                after = resume;
            }
            let mut expected = (1..=7).collect::<Vec<_>>();
            if reverse { expected.reverse(); }
            assert_eq!(ids, expected);
            for bad in [
                Value::Id(vec![1]), Value::Binary(vec![]), Value::Binary(rtdb_value::place::row_key(b"outside", &[1])),
            ] {
                let query = scan(2, Some(Keyset(vec![bad])), reverse);
                assert_eq!(pair.page(query, None, false).await.unwrap_err().code, rtdb_typed::errors::INVALID_PREDICATE);
            }
        }
    });
}

pub fn flushed_multi_page_points_with_and_without_recording<R: Reference>() {
    run(R::create(*ID.as_bytes()), async |mut pair| {
        pair.apply(vec![define(false)]).await;
        for start in (0..2560).step_by(256) {
            pair.apply((start..start + 256).map(|id| put(id, id.into(), None)).collect()).await;
        }
        let cut = pair.embedded.cut().basis.position();
        assert!(pair.writer.flush().await.unwrap().is_some());
        let head = pair.hosted.applied_head().await.unwrap().unmasked();
        let (_, stats) = super::read_typed_columnar_with_zone_map_stats(
            &head, pair.hosted.files(), &[scan(2560, None, false)], Some(cut), &ScopeFilter::Unrestricted, false, false,
        ).await.unwrap();
        assert!(stats.pages_decoded > 1, "the fixture must span persisted leaves");
        for id in [0, 1, 255, 512, 1023, 1024, 1793, 2048, 2559, 2560] {
            for record in [false, true] {
                let Answer::Rows { rows, .. } = pair.page(point(id), Some(cut), record).await.unwrap() else { panic!() };
                assert_eq!(rows.len(), usize::from(id < 2560));
                if let Some((row, _)) = rows.first() { assert_eq!(row.id, id.to_be_bytes()); }
            }
        }
    });
}

pub fn valid_slices_and_transaction_cuts<R: Reference>() {
    run(R::create(*ID.as_bytes()), async |mut pair| {
        pair.apply(vec![define(true)]).await;
        let before = pair.apply(vec![put(1, 1, Some((0, 30)))]).await;
        let after_write = pair.apply(vec![put(1, 2, Some((10, 20)))]).await;
        for cut in [before, after_write] {
            for (valid, count) in [
                (ValidSelect::All, if cut == before { 1 } else { 3 }),
                (ValidSelect::At(10), 1), (ValidSelect::At(20), 1), (ValidSelect::At(30), 0),
                (ValidSelect::Overlaps(ValidTime::new(9, Some(21)).unwrap()), if cut == before { 1 } else { 3 }),
            ] {
                let mut query = scan(5, None, false);
                query.predicate.valid = valid;
                let Answer::Rows { rows, .. } = pair.page(query, Some(cut), false).await.unwrap() else { panic!() };
                assert_eq!(rows.len(), count);
            }
        }
        let mut after = None;
        for start in [0, 10, 20] {
            let Answer::Rows { rows, resume } = pair.page(scan(1, after, false), None, true).await.unwrap() else { panic!() };
            assert_eq!(rows[0].0.valid.from, start);
            after = resume;
        }
        assert!(after.is_none());
    });
}

/// A NaN equals nothing, and a row that holds one is written, read and erased all the same, also where a count keeps what is
/// erased.
pub fn a_row_that_holds_a_nan_is_written_read_and_erased<R: Reference>() {
    use rtdb_typed::{model::{F32, F64, IndexDef, IndexKind}, submit::EraseUnits};

    run(R::create(*ID.as_bytes()), async |mut pair| {
        let Mutation::Define(mut def) = define(false) else { unreachable!() };
        for (name, ty) in [("reading", ColumnType::Float64), ("embedding", ColumnType::Vector { dims: 2 })] {
            def.columns.push(ColumnDef { name: name.into(), ty, nullable: false, backfill: None });
        }
        def.indexes = vec![IndexDef { name: "total".into(), kind: IndexKind::Total {
            group_by: vec![], sums: vec![], keeps_erased: true, overflow: Default::default(), on_expire: Default::default(), bound: None,
        } }];
        pair.apply(vec![Mutation::Define(def)]).await;
        let Mutation::Put { table, mut row } = put(1, 1, None) else { unreachable!() };
        row.units = [b"unit/gone".to_vec()].into();
        row.columns.insert("reading".into(), Term::Value(Value::Float64(F64(f64::NAN))));
        row.columns.insert("embedding".into(), Term::Value(Value::Vector(vec![F32(f32::NAN), F32(1.0)])));
        pair.apply(vec![Mutation::Put { table, row }]).await;
        let Answer::Rows { rows, .. } = pair.page(scan(5, None, false), None, false).await.unwrap() else { panic!() };
        assert_eq!(rows[0].0.columns["reading"], Value::Float64(F64(f64::NAN)));
        pair.apply(vec![Mutation::Erase(EraseUnits {
            units: [b"unit/gone".to_vec()].into(), permit: [8; 32], hold: None, requested_at: None,
        })]).await;
        let Answer::Rows { rows, .. } = pair.page(scan(5, None, false), None, false).await.unwrap() else { panic!() };
        assert!(rows.is_empty());
    });
}

/// One commit drops the table and defines it again, so the drop, the definition and a new row hold one position. Every plan
/// shows the old rows at a cut before that commit, and only the new table's rows at that commit and after it.
pub fn a_table_defined_again_in_the_commit_of_its_drop_shows_no_old_row<R: Reference>() {
    for (valid_time, flushed, written_again) in [
        (false, false, false), (false, false, true), (false, true, false), (false, true, true), (true, false, true), (true, true, true),
    ] {
        run(R::create(*ID.as_bytes()), async |mut pair| {
            let valid = |from, to| valid_time.then_some((from, to));
            let Mutation::Define(mut def) = define(valid_time) else { unreachable!() };
            def.indexes = vec![rtdb_typed::model::IndexDef {
                name: "by_seq".into(), kind: rtdb_typed::model::IndexKind::Ordered { columns: vec!["seq".into()] },
            }];
            pair.apply(vec![Mutation::Define(def.clone())]).await;
            let old = pair.apply((1..=3).map(|id| put(id, i64::from(id) * 10, valid(0, 30))).collect()).await;
            if flushed { assert!(pair.writer.flush().await.unwrap().is_some()); }

            let mut again = vec![Mutation::DropTable { table: table(), permit: [7; 32] }, Mutation::Define(def)];
            if written_again { again.push(put(1, 11, valid(10, 20))); }
            let dropped = pair.apply(again).await;
            let later = pair.apply(vec![put(4, 40, valid(0, 30))]).await;
            let new: Vec<(u32, i64)> = written_again.then_some((1, 11)).into_iter().collect();
            let after = new.iter().copied().chain([(4, 40)]).collect::<Vec<_>>();

            let mut by_seq = scan(10, None, false);
            by_seq.shape = Shape::Rows {
                project: Projection::All, limit: 10, after: None,
                order: [Column::Field("seq".into()), Column::Id].into_iter().map(|column| OrderKey { column, descending: false }).collect(),
            };
            by_seq.predicate.filter = Some(Filter::Compare {
                column: Column::Field("seq".into()), op: Compare::Ge, value: Value::Int64(0),
            });
            let mut count = scan(1, None, false);
            count.shape = Shape::Count;
            let ids = |rows: &[AdapterRow]| rows.iter().map(|(row, _)| {
                let Value::Int64(seq) = row.columns["seq"] else { panic!("a sequence") };
                (u32::from_be_bytes(row.id.clone().try_into().unwrap()), seq)
            }).collect::<Vec<_>>();
            let whole = |id: u32| id.to_be_bytes().to_vec();

            for (cut, expected) in [(old, vec![(1, 10), (2, 20), (3, 30)]), (dropped, new), (later, after)] {
                for query in [scan(10, None, false), scan(10, None, true), by_seq.clone()] {
                    let mut wanted = expected.clone();
                    if matches!(&query.shape, Shape::Rows { order, .. } if order[0].descending) { wanted.reverse(); }
                    let Answer::Rows { rows, resume } = pair.page(query.clone(), Some(cut), false).await.unwrap() else { panic!("rows") };
                    assert_eq!((ids(&rows), resume), (wanted, None), "{query:?} at {cut}");
                    let (mut by_row, _) = pair.hosted.adapter_read(
                        vec![query], Some(cut), AdapterReadEvidence::None, &ScopeFilter::Unrestricted, &CancellationToken::new(), false,
                    ).await.unwrap();
                    assert_eq!(by_row.answers.pop().unwrap().answer, Answer::Rows { rows, resume: None }, "the row path at {cut}");
                }
                pair.page(count.clone(), Some(cut), false).await.unwrap();

                // A page of one row passes the rows of the old table and still ends.
                let (mut after, mut seen) = (None, Vec::new());
                loop {
                    let Answer::Rows { rows, resume } = pair.page(scan(1, after, false), Some(cut), false).await.unwrap() else { panic!("rows") };
                    seen.extend(ids(&rows));
                    after = resume;
                    if after.is_none() { break; }
                }
                assert_eq!(seen, expected, "pages at {cut}");

                let head = pair.hosted.applied_head().await.unwrap().unmasked();
                let at = crate::ordered_reads::adapter_read_cut(&head, pair.hosted.files(), Some(cut)).await.unwrap();
                for id in 1..=4 {
                    let shown = expected.iter().filter(|(shown, _)| *shown == id).copied().collect::<Vec<_>>();
                    let Answer::Rows { rows, .. } = pair.page(point(id), Some(cut), false).await.unwrap() else { panic!("rows") };
                    assert_eq!(ids(&rows), shown, "row {id} at {cut}");
                    let lo = rtdb_value::place::row_key(PLACE, &whole(id));
                    let hi = [lo.as_slice(), &[0]].concat();
                    let mut budget = crate::read_files::ReadBudget::new(1 << 20).unwrap();
                    let histories = pair.hosted.files().range_histories(
                        &head, at, &table().table_ref(), &[(lo.clone(), Some(hi.clone()))], &mut budget,
                    ).await.unwrap();
                    let puts = histories.range(&table().table_ref(), &lo, &hi).unwrap().iter().flat_map(|(_, events)| events)
                        .filter(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Put(_))).count();
                    assert_eq!(puts, shown.len(), "the history that a deadline judges, row {id} at {cut}");
                }
            }
        });
    }
}

pub fn epochs_are_checked_at_the_requested_cut_before_scanning<R: Reference>() {
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let Mutation::Define(mut first) = define(false) else { unreachable!() };
        let domain = DomainName::new("notes").unwrap();
        first.domain = Some(DomainDecl { name: domain.clone(), partition: None });
        let first_cut = pair.apply(vec![Mutation::Define(first)]).await;
        let Mutation::Define(mut second) = define(false) else { unreachable!() };
        second.table = TableName::new("app", "second").unwrap();
        let second_cut = pair.apply(vec![Mutation::Define(second)]).await;
        let latest = pair.apply(vec![put(1, 1, None)]).await;
        for (at, catalog, epoch) in [
            (Some(first_cut), 1, 1), (Some(first_cut), 2, 1), (Some(second_cut), 2, 1),
            (None, 1, 2), (None, 2, 1), (None, 2, 2), (Some(latest + 100), 2, 2),
        ] {
            let expected = EpochExpectation::new(Some(catalog), Some(0), vec![
                DomainExpectation { domain: domain.clone(), bucket: None, epoch: Some(epoch) },
            ]).unwrap();
            let memory = pair.embedded.epochs(at.map(Version), &expected);
            let invalid = Keyset(vec![Value::Id(vec![])]);
            let query = scan(1, memory.is_err().then_some(invalid), false);
            let hosted = pair.hosted.adapter_read_columnar_bounded(
                vec![query], at, AdapterReadEvidence::None, &ScopeFilter::Unrestricted,
                &CancellationToken::new(), false, None, Some(&expected), false,
            ).await;
            let (cut, actual) = match hosted {
                Ok(CommittedReadOutcome::Read(read)) => (read.rows.cut, Ok(read.observed_epochs.unwrap())),
                Ok(CommittedReadOutcome::EpochMismatch { cut, mismatch, .. }) => (cut, Err(EpochRefusal::Mismatch(mismatch))),
                Ok(CommittedReadOutcome::EpochRefused { cut, refusal, .. }) => (cut, Err(EpochRefusal::Refused(refusal))),
                Err(error) => {
                    let Err(EpochRefusal::Refused(reason)) = memory else { panic!("unexpected refusal {error:?}") };
                    assert_eq!(at, Some(latest + 100));
                    assert_eq!(error, reason);
                    continue;
                }
            };
            assert_eq!(cut.basis.position(), at.unwrap_or(latest));
            assert_eq!(actual, memory);
        }
    });
}

pub fn unchanged_guards_distinguish_disjoint_writes_from_conflicts<R: Reference>() {
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let since = pair.apply(vec![define(false)]).await;
        let guard = Guard::Unchanged { predicate: point(1).predicate, since };
        pair.apply(vec![put(2, 2, None)]).await;
        assert!(pair.submit(vec![put(1, 1, None)], vec![guard.clone()]).await.applied_primary());
        let refused = pair.submit(vec![put(3, 3, None)], vec![guard]).await;
        assert!(matches!(refused, Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
        let after_conflict = pair.embedded.cut().basis.position();
        let Answer::Rows { rows, .. } = pair.page(point(3), Some(after_conflict), false).await.unwrap() else { panic!() };
        assert!(rows.is_empty());
    });
}

/// Each engine reads the predecessor by its own means, and one judge decides over what they answer.
pub fn callers_limited_to_labels_get_one_decision<R: Reference>() {
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::{IndexDef, IndexKind, PLACE as BY_PLACE, ValidMode}, submit::UniqueCondition};
    use rtdb_value::scope::{ScopeGrant, ScopeTagColumn, WriteLabels};

    const FOREVER: i64 = 1 << 50;
    const OTHER: &[u8] = b"two";
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let caller = |labels: &[&[u8]]| {
            let labels: BTreeSet<Vec<u8>> = labels.iter().map(|label| label.to_vec()).collect();
            ScopeFilter::scoped(ScopeGrant { read: labels.clone(), write: labels }).for_decision()
        };
        let (one, two, both) = (caller(&[PLACE]), caller(&[OTHER]), caller(&[PLACE, OTHER]));
        let every = DecisionScope::unrestricted();
        let reads_every = every.clone().with_write_labels(WriteLabels::Only([PLACE.to_vec()].into()));
        let governed = |def: TableDef, column: &str| Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: column.into() } };
        let Mutation::Define(mut records) = define(true) else { unreachable!() };
        records.indexes = vec![IndexDef { name: "by_seq".into(), kind: IndexKind::Ordered { columns: vec!["seq".into()] } }];
        let samples = TableName::new("app", "samples").unwrap();
        let series = TableDef {
            table: samples.clone(), valid_mode: ValidMode::Instant, indexes: vec![], domain: None, rewind_exempt: false, place_by: None, expires: false,
            columns: ["value", "label"].map(|name| ColumnDef {
                name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
            }).into(),
        };
        pair.apply(vec![governed(records, BY_PLACE), governed(series, "label")]).await;
        pair.apply(vec![put(1, 10, Some((0, FOREVER)))]).await;

        let retract = |id: u32| Mutation::Retract {
            table: table(), place: PLACE.to_vec(), id: id.to_be_bytes().to_vec(),
            from: Some(Instant::At(20)), to: Some(Instant::At(30)), units: BTreeSet::new(),
        };
        let unique = || Mutation::RequireUnique(UniqueCondition {
            table: table(), index: "by_seq".into(), place: PLACE.to_vec(), values: vec![Value::Int64(10)],
        });
        let edit = |label: &[u8], op| Mutation::InstantSeries(Edit {
            table: samples.clone(), place: PLACE.to_vec(), series_id: vec![7], key_payload: vec![7], label: label.to_vec(), op,
        });
        let sample = |label: &[u8], at_micros| edit(label, Op::Put(Sample {
            at_micros, value: vec![1], label: label.to_vec(), units: Default::default(),
            expires_micros: None, expires_after_micros: None, accepted_micros: None,
        }));
        let global = || Mutation::SetGlobal { key: b"release".to_vec(), value_digest: [8; 32] };
        let drop = || Mutation::DropTable { table: table(), permit: [7; 32] };

        let protected = || Refusal::ProtectedRowUnreadable;
        let duplicate = Refusal::Duplicate { table: table(), index: "by_seq".into(), mutation: Some(0) };
        let steps: Vec<(&DecisionScope, Vec<Mutation>, Option<Refusal>)> = vec![
            // A missing row and a stored one answer alike.
            (&two, vec![retract(1)], Some(protected())),
            (&two, vec![retract(2)], Some(protected())),
            (&two, vec![put(2, 20, Some((0, FOREVER)))], Some(protected())),
            (&two, vec![unique()], Some(Refusal::ConstraintAboveWriter)),
            (&one, vec![unique(), put(2, 10, Some((0, FOREVER)))], Some(duplicate)),
            (&one, vec![drop()], Some(protected())),
            (&one, vec![retract(1)], None),
            (&one, vec![global()], Some(Refusal::Unauthorized)),
            (&reads_every, vec![global()], Some(Refusal::Unauthorized)),
            (&every, vec![global()], None),
            (&one, vec![sample(PLACE, 10)], None),
            (&one, vec![sample(OTHER, 20)], Some(protected())),
            (&two, vec![sample(OTHER, 10)], Some(protected())),
            (&two, vec![edit(OTHER, Op::Span { from: 0, to: Some(50) })], Some(protected())),
            (&both, vec![sample(OTHER, 10)], Some(protected())),
            (&two, vec![sample(OTHER, 20)], None),
            (&both, vec![edit(PLACE, Op::Point(10)), sample(OTHER, 10)], None),
            (&one, vec![edit(PLACE, Op::Point(10))], Some(protected())),
        ];
        for (at, (caller, ops, refusal)) in steps.into_iter().enumerate() {
            let answer = pair.submit_as(caller, ops, vec![], None).await;
            match refusal {
                Some(refusal) => assert_eq!(answer, Evidence::Unrecorded(refusal), "step {at}"),
                None => assert!(answer.applied_primary(), "step {at}: {answer:?}"),
            }
        }

        let since = pair.embedded.cut().basis.position();
        let guard = Guard::Unchanged { predicate: scan(1, None, false).predicate, since };
        assert_eq!(pair.submit_as(&two, vec![sample(OTHER, 30)], vec![guard], None).await, Evidence::Unrecorded(protected()));
    });
}

/// The total counts what a reader of one place may see, also after it expires, and only a write that it may see ends the answer.
pub fn a_folding_total_tells_a_reader_of_labels_nothing_of_another_place<R: Reference>() {
    use rtdb_typed::model::{IndexDef, IndexKind, OnExpire, PLACE as BY_PLACE};

    const OTHER: &[u8] = b"two";
    // Each submission takes one second, and the eighth is the first after this.
    const SOON: i64 = 7_500_000;
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let Mutation::Define(mut def) = define(false) else { unreachable!() };
        def.expires = true;
        def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
            group_by: vec![], sums: vec![], keeps_erased: true, overflow: Default::default(), on_expire: OnExpire::Fold, bound: None,
        } }];
        let event = |id, place: &[u8], expires| {
            let Mutation::Put { table, mut row } = put(id, 0, None) else { unreachable!() };
            row.place = place.to_vec();
            row.expires = Some(Instant::At(expires));
            Mutation::Put { table, row }
        };
        pair.apply(vec![governed(def, BY_PLACE)]).await;
        pair.apply(vec![event(1, PLACE, SOON), event(2, PLACE, SOON), event(3, OTHER, SOON)]).await;

        let mut query = scan(1, None, false);
        query.predicate.places.insert(OTHER.to_vec());
        query.shape = Shape::Total { index: "events".into(), group: vec![], frame: None };
        let total = |count| Answer::Total { count, sums: vec![] };
        let one = reader(&[PLACE]);
        let (answer, held) = pair.held(&one, &query).await;
        assert_eq!(answer, total(2));
        pair.apply(vec![event(4, OTHER, SOON)]).await;
        assert!(pair.stands(&one, &held).await, "a hidden event does not end the answer");
        pair.apply(vec![event(5, PLACE, SOON)]).await;
        assert!(!pair.stands(&one, &held).await);

        let (answer, held) = pair.held(&one, &query).await;
        assert_eq!(answer, total(3));
        pair.apply(vec![event(6, OTHER, SOON)]).await;
        assert!(pair.stands(&one, &held).await, "the total keeps what expires");
        pair.apply(vec![event(7, OTHER, 10 * SOON)]).await;
        let (every, _) = pair.held(&ScopeFilter::Unrestricted, &query).await;
        assert_eq!((pair.held(&one, &query).await.0, every), (total(3), total(7)));
    });
}

/// A guard that could tell of a hidden row is refused whether the row is there or not. Only at a key that the caller writes does the
/// refusal say that an unreadable row is there, and the write alone says the same.
pub fn a_guard_tells_a_reader_of_labels_nothing_of_a_hidden_row<R: Reference>() {
    const OTHER: &[u8] = b"two";
    const HIDDEN: u32 = 1;
    const MISSING: u32 = 9;
    run(R::create(*ID.as_bytes()), async |mut pair| {
        pair.apply(vec![governed(labelled(), "label")]).await;
        let since = pair.apply(vec![put_labelled(HIDDEN, 10, OTHER), put_labelled(2, 20, PLACE)]).await;
        let one = reader(&[PLACE]);
        let caller = one.clone().for_decision();
        let absent = |id| Guard::Absent { predicate: point(id).predicate };
        let protected = || Evidence::Unrecorded(Refusal::ProtectedRowUnreadable);
        for id in [HIDDEN, MISSING] {
            for guard in [absent(id), Guard::Unchanged { predicate: point(id).predicate, since }] {
                assert_eq!(pair.submit_as(&caller, vec![], vec![guard.clone()], None).await, protected(), "row {id}: {guard:?}");
            }
        }
        for guards in [vec![], vec![absent(HIDDEN)]] {
            assert_eq!(pair.submit_as(&caller, vec![put_labelled(HIDDEN, 11, PLACE)], guards, None).await, protected());
        }
        let written = pair.submit_as(&caller, vec![put_labelled(MISSING, 90, PLACE)], vec![absent(MISSING)], None).await;
        assert!(written.applied_primary(), "{written:?}");

        let page = scan(10, None, false);
        let ids = |answer: Answer<AdapterRow>| {
            let Answer::Rows { rows, .. } = answer else { panic!("rows") };
            rows.into_iter().map(|(row, _)| u32::from_be_bytes(row.id.try_into().unwrap())).collect::<Vec<_>>()
        };
        let (answer, held) = pair.held(&one, &page).await;
        assert_eq!(ids(answer), [2, MISSING]);
        pair.apply(vec![put_labelled(HIDDEN, 11, OTHER), put_labelled(3, 30, OTHER)]).await;
        assert!(pair.stands(&one, &held).await, "hidden writes do not end the answer");
        pair.apply(vec![put_labelled(2, 20, OTHER)]).await;
        assert!(!pair.stands(&one, &held).await, "a row left the answer");

        let (answer, held) = pair.held(&one, &page).await;
        assert_eq!(ids(answer), [MISSING]);
        pair.apply(vec![put_labelled(3, 30, PLACE)]).await;
        assert!(!pair.stands(&one, &held).await, "a row came into the answer");
        assert_eq!(ids(pair.held(&one, &page).await.0), [3, MISSING]);
    });
}

/// A row that loses the label of its reader ends there as a delete, and one that gains it begins as a put. Neither names the image
/// that the reader may not see.
pub fn a_feed_follows_a_row_through_a_change_of_its_label<R: Reference>() {
    const OTHER: &[u8] = b"two";
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let def = labelled();
        let delete = |id: u32| Mutation::Delete {
            table: table(), place: PLACE.to_vec(), id: id.to_be_bytes().to_vec(), units: BTreeSet::new(),
        };
        let start = pair.apply(vec![governed(def.clone(), "label")]).await;
        let mut at = Vec::new();
        for change in [
            put_labelled(1, 10, PLACE), put_labelled(1, 11, OTHER), put_labelled(1, 12, OTHER), put_labelled(1, 13, PLACE), delete(1),
            put_labelled(2, 20, OTHER), delete(2),
        ] {
            at.push(pair.apply(vec![change]).await);
        }
        let whole = vec![
            (at[0], None, Some(10)), (at[1], Some(10), Some(11)), (at[2], Some(11), Some(12)), (at[3], Some(12), Some(13)),
            (at[4], Some(13), None), (at[5], None, Some(20)), (at[6], Some(20), None),
        ];
        let seq = |row: &Row| {
            let Value::Int64(seq) = row.columns["seq"] else { panic!("a sequence") };
            seq
        };
        for flushed in [false, true] {
            if flushed { assert!(pair.writer.flush().await.unwrap().is_some()); }
            for (scope, expected) in [
                (reader(&[PLACE]), vec![
                    (at[0], None, Some(10)), (at[1], Some(10), None), (at[3], None, Some(13)), (at[4], Some(13), None),
                ]),
                (reader(&[OTHER]), vec![
                    (at[1], None, Some(11)), (at[2], Some(11), Some(12)), (at[3], Some(12), None),
                    (at[5], None, Some(20)), (at[6], Some(20), None),
                ]),
                (reader(&[PLACE, OTHER]), whole.clone()),
                (reader(&[b"three"]), vec![]),
                (ScopeFilter::PublicOnly, vec![]),
                (ScopeFilter::Unrestricted, whole.clone()),
            ] {
                let followed = pair.followed(&def, start, &scope).await;
                let shown = followed.iter().map(|(at, Selected { change, .. })| {
                    assert!(change.before.len() <= 1);
                    let put = match &change.action { ChangeAction::Put(row) => Some(seq(row)), _ => None };
                    (*at, change.before.first().map(seq), put)
                }).collect::<Vec<_>>();
                assert_eq!(shown, expected, "{scope:?}, flushed {flushed}");
                assert!(scope == ScopeFilter::Unrestricted || followed.iter().all(|(_, change)| change.replaced == Replaced::NotStated),
                    "a reader of labels is not told whether it sees every image");
            }
        }
    });
}

/// A reader who follows either feed holds at the end what the table shows him, wherever he started. No row changes in silence as it
/// moves from one label to another, so he follows without a second read.
pub fn a_follower_keeps_an_exact_copy_through_changes_of_labels<R: Reference>() {
    const OTHER: &[u8] = b"two";
    for flushed in [false, true] {
        run(R::create(*ID.as_bytes()), async |mut pair| {
            let write = |op| Step::Write(vec![op]);
            let delete = |id: u32| Mutation::Delete {
                table: table(), place: PLACE.to_vec(), id: id.to_be_bytes().to_vec(), units: BTreeSet::new(),
            };
            let script = vec![
                write(governed(labelled(), "label")), write(put_labelled(1, 10, PLACE)), write(put_labelled(2, 20, PLACE)),
                write(put_labelled(1, 11, OTHER)), write(put_labelled(2, 21, PLACE)), write(put_labelled(1, 12, PLACE)), write(delete(2)),
                write(put_labelled(2, 22, OTHER)), write(put_labelled(1, 13, OTHER)),
            ];
            let scopes = [reader(&[PLACE]), reader(&[OTHER]), reader(&[PLACE, OTHER]), reader(&[b"three"]), ScopeFilter::Unrestricted];
            let (cuts, readers) = pair.follow_script(&scopes, flushed, script).await;
            for reader in readers.iter().filter(|reader| reader.since >= cuts[0]) { assert_eq!(reader.read_again, 0, "{reader:?}"); }
        });
    }
}

/// An erase by unit takes the newest image of one row and the only one of another.
pub fn a_follower_keeps_an_exact_copy_through_an_erase<R: Reference>() {
    use rtdb_typed::submit::EraseUnits;

    const OTHER: &[u8] = b"two";
    for flushed in [false, true] {
        run(R::create(*ID.as_bytes()), async |mut pair| {
            let held = |id, seq, label: &[u8]| {
                let Mutation::Put { table, mut row } = put_labelled(id, seq, label) else { unreachable!() };
                row.units = [b"unit/gone".to_vec()].into();
                Mutation::Put { table, row }
            };
            let erase = Mutation::Erase(EraseUnits { units: [b"unit/gone".to_vec()].into(), permit: [8; 32], hold: None, requested_at: None });
            let script = vec![
                Step::Write(vec![governed(labelled(), "label")]), Step::Write(vec![put_labelled(1, 10, PLACE), put_labelled(3, 30, OTHER)]),
                Step::Write(vec![held(1, 11, PLACE), held(2, 20, OTHER)]), Step::Write(vec![put_labelled(4, 40, PLACE)]),
                Step::Write(vec![erase]), Step::Write(vec![put_labelled(2, 21, PLACE)]),
            ];
            let scopes = [reader(&[PLACE]), reader(&[OTHER]), reader(&[PLACE, OTHER]), ScopeFilter::Unrestricted];
            pair.follow_script(&scopes, flushed, script).await;
        });
    }
}

/// A table is dropped and defined again, first by two commits and then by one.
pub fn a_follower_keeps_an_exact_copy_through_a_drop<R: Reference>() {
    for flushed in [false, true] {
        run(R::create(*ID.as_bytes()), async |mut pair| {
            let drop = || Mutation::DropTable { table: table(), permit: [7; 32] };
            let script = vec![
                Step::Write(vec![define(false)]), Step::Write(vec![put(1, 10, None), put(2, 20, None)]), Step::Write(vec![drop()]),
                Step::Write(vec![define(false)]), Step::Write(vec![put(1, 11, None)]),
                Step::Write(vec![drop(), define(false), put(3, 30, None)]), Step::Write(vec![put(4, 40, None)]),
            ];
            pair.follow_script(&[ScopeFilter::Unrestricted], flushed, script).await;
        });
    }
}

/// A reader at the cap of a restore keeps what he holds, unless an erase that the restore keeps took a row of it. A reader of an
/// undone commit reads again.
pub fn a_follower_keeps_an_exact_copy_through_a_restore<R: Reference>() {
    use rtdb_typed::submit::EraseUnits;

    for (flushed, erased) in [(false, false), (false, true), (true, false), (true, true)] {
        run(R::create(*ID.as_bytes()), async |mut pair| {
            let Mutation::Put { table: name, mut row } = put(2, 20, None) else { unreachable!() };
            row.units = [b"unit/gone".to_vec()].into();
            let undone = if erased {
                Mutation::Erase(EraseUnits { units: [b"unit/gone".to_vec()].into(), permit: [8; 32], hold: None, requested_at: None })
            } else {
                Mutation::Delete { table: table(), place: PLACE.to_vec(), id: 2_u32.to_be_bytes().to_vec(), units: BTreeSet::new() }
            };
            let script = vec![
                Step::Write(vec![define(false)]), Step::Write(vec![put(1, 10, None), Mutation::Put { table: name, row }]),
                Step::Write(vec![put(3, 30, None)]), Step::Write(vec![put(1, 11, None), put(4, 40, None)]), Step::Write(vec![undone]),
                Step::RestoreTo(2), Step::Write(vec![put(5, 50, None)]),
            ];
            let (cuts, readers) = pair.follow_script(&[ScopeFilter::Unrestricted], flushed, script).await;
            for reader in readers.iter().filter(|reader| reader.since == cuts[2]) {
                assert_eq!(reader.read_again > 0, erased, "{reader:?}");
            }
            for reader in readers.iter().filter(|reader| cuts[2] < reader.since && reader.since < cuts[5]) {
                assert!(reader.read_again > 0, "{reader:?}");
            }
        });
    }
}

/// An erase takes a sample that stands and one that an edit had removed before. A restore can undo its commit.
pub fn a_follower_keeps_an_exact_copy_of_a_series_through_an_erase<R: Reference>() {
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::ValidMode, submit::EraseUnits};

    for (flushed, restored) in [(false, false), (false, true), (true, false), (true, true)] {
        run(R::create(*ID.as_bytes()), async |mut pair| {
            let def = TableDef {
                table: table(), valid_mode: ValidMode::Instant, indexes: vec![], domain: None, rewind_exempt: false, place_by: None, expires: false,
                columns: ["value", "label"].map(|name| ColumnDef {
                    name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
                }).into(),
            };
            let edit = |op| Mutation::InstantSeries(Edit {
                table: table(), place: PLACE.to_vec(), series_id: vec![7], key_payload: vec![7], label: PLACE.to_vec(), op,
            });
            let put = |at_micros, value, unit: &[u8]| edit(Op::Put(Sample {
                at_micros, value: vec![value], label: PLACE.to_vec(), units: [unit.to_vec()].into(),
                expires_micros: None, expires_after_micros: None, accepted_micros: None,
            }));
            let erase = Mutation::Erase(EraseUnits { units: [b"unit/gone".to_vec()].into(), permit: [8; 32], hold: None, requested_at: None });
            let mut script = vec![
                Step::Write(vec![Mutation::Define(def)]),
                Step::Write(vec![put(10, 1, b"unit/kept"), put(20, 2, b"unit/gone"), put(30, 3, b"unit/gone")]),
                Step::Write(vec![edit(Op::Point(30))]), Step::Write(vec![put(40, 4, b"unit/kept"), put(50, 5, b"unit/kept")]),
                Step::Write(vec![erase]), Step::Write(vec![put(20, 6, b"unit/kept"), edit(Op::Span { from: 45, to: None })]),
            ];
            if restored { script.extend([Step::RestoreTo(3), Step::Write(vec![put(60, 7, b"unit/kept")])]); }
            let (cuts, readers) = pair.follow_script(&[ScopeFilter::Unrestricted], flushed, script).await;
            // The mark of an erase that a restore undid stays, so a reader of an undone commit reads again.
            for reader in readers.iter().filter(|reader| !restored && reader.since >= cuts[4]) {
                assert_eq!(reader.read_again, 0, "{reader:?}");
            }
        });
    }
}

/// A claim over a tuple that a hidden row may hold is refused whether one holds it or not. A tuple that names a label of the
/// caller is decided by the rows of that label alone.
pub fn a_unique_claim_tells_nothing_of_a_hidden_holder<R: Reference>() {
    use rtdb_typed::{model::{IndexDef, IndexKind}, submit::UniqueCondition};

    const OTHER: &[u8] = b"two";
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let mut def = labelled();
        def.indexes = [("by_seq", vec!["seq"]), ("by_label", vec!["label", "seq"])].into_iter().map(|(name, columns)| IndexDef {
            name: name.into(), kind: IndexKind::Ordered { columns: columns.into_iter().map(str::to_owned).collect() },
        }).collect();
        pair.apply(vec![governed(def, "label")]).await;
        pair.apply(vec![put_labelled(1, 10, OTHER), put_labelled(2, 20, PLACE)]).await;
        let caller = reader(&[PLACE]).for_decision();
        let unique = |index: &str, values| Mutation::RequireUnique(UniqueCondition {
            table: table(), index: index.into(), place: PLACE.to_vec(), values,
        });
        let seq = |seq| vec![Value::Int64(seq)];
        let label = |label: &[u8], seq| vec![Value::Binary(label.to_vec()), Value::Int64(seq)];
        for (index, values) in [
            ("by_seq", seq(10)), ("by_seq", seq(20)), ("by_seq", seq(99)), ("by_label", label(OTHER, 10)), ("by_label", label(OTHER, 99)),
        ] {
            let answer = pair.submit_as(&caller, vec![unique(index, values.clone())], vec![], None).await;
            assert_eq!(answer, Evidence::Unrecorded(Refusal::ConstraintAboveWriter), "{index} {values:?}");
        }
        let claim = |value| vec![unique("by_label", label(PLACE, value)), put_labelled(3, value, PLACE)];
        assert_eq!(pair.submit_as(&caller, claim(20), vec![], None).await,
            Evidence::Unrecorded(Refusal::Duplicate { table: table(), index: "by_label".into(), mutation: Some(0) }));
        let claimed = pair.submit_as(&caller, claim(10), vec![], None).await;
        assert!(claimed.applied_primary(), "{claimed:?}");
    });
}

/// Only a commit that changes a row under a label of its reader ends a watched answer. Later commits of a row that the reader has
/// lost are hidden too.
pub fn a_watched_answer_tells_nothing_of_a_hidden_row<R: Reference>() {
    const OTHER: &[u8] = b"two";
    run(R::create(*ID.as_bytes()), async |mut pair| {
        pair.apply(vec![governed(labelled(), "label")]).await;
        pair.apply(vec![put_labelled(1, 10, PLACE), put_labelled(2, 20, PLACE), put_labelled(3, 30, OTHER)]).await;
        let (one, page) = (reader(&[PLACE]), scan(10, None, false));
        let (_, first) = pair.watched(&one, &page).await;
        pair.apply(vec![put_labelled(3, 31, OTHER), put_labelled(4, 40, OTHER)]).await;
        assert_eq!(pair.ended(&one, &first).await, None, "hidden writes");
        let left = pair.apply(vec![put_labelled(2, 21, OTHER)]).await;
        assert_eq!(pair.ended(&one, &first).await, Some(left), "a row left the reader");

        let (_, second) = pair.watched(&one, &page).await;
        pair.apply(vec![put_labelled(2, 22, OTHER)]).await;
        assert_eq!(pair.ended(&one, &second).await, None, "a commit of the row that the reader lost");
        assert_eq!(pair.ended(&one, &first).await, Some(left));
        let came = pair.apply(vec![put_labelled(4, 41, PLACE)]).await;
        assert_eq!(pair.ended(&one, &second).await, Some(came), "a row came to the reader");
    });
}

/// A hidden row, in a known place of the family or in a new one, does not end a watched total. A new place of the reader does.
pub fn a_watched_family_tells_nothing_of_a_hidden_place<R: Reference>() {
    use rtdb_typed::model::{IndexDef, IndexKind, PLACE as BY_PLACE};

    run(R::create(*ID.as_bytes()), async |mut pair| {
        let Mutation::Define(mut def) = define(false) else { unreachable!() };
        def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
            group_by: vec![], sums: vec![], keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None,
        } }];
        let event = |id, place: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, 0, None) else { unreachable!() };
            row.place = place.to_vec();
            Mutation::Put { table, row }
        };
        pair.apply(vec![governed(def, BY_PLACE)]).await;
        pair.apply(vec![event(1, b"team\0a"), event(2, b"team\0b")]).await;

        let mut query = scan(1, None, false);
        query.predicate.places.clear();
        query.predicate.families.insert(b"team".to_vec());
        query.shape = Shape::Total { index: "events".into(), group: vec![], frame: None };
        let scope = reader(&[b"team\0a", b"team\0c"]);
        let (answer, watched) = pair.watched(&scope, &query).await;
        assert_eq!(answer, Answer::Total { count: 1, sums: vec![] });
        for (id, place) in [(3, b"team\0b"), (4, b"team\0d")] {
            pair.apply(vec![event(id, place)]).await;
            assert_eq!(pair.ended(&scope, &watched).await, None, "a hidden row in {place:?}");
        }
        let came = pair.apply(vec![event(5, b"team\0c")]).await;
        assert_eq!(pair.ended(&scope, &watched).await, Some(came));
    });
}

/// A row in a new place of the family ends a watched total only where the total reads its valid time.
pub fn a_new_place_outside_the_valid_time_ends_nothing<R: Reference>() {
    use rtdb_typed::model::{IndexDef, IndexKind};

    run(R::create(*ID.as_bytes()), async |mut pair| {
        let Mutation::Define(mut def) = define(true) else { unreachable!() };
        def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
            group_by: vec![], sums: vec![], keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None,
        } }];
        let event = |id, place: &[u8], valid| {
            let Mutation::Put { table, mut row } = put(id, 0, Some(valid)) else { unreachable!() };
            row.place = place.to_vec();
            Mutation::Put { table, row }
        };
        pair.apply(vec![Mutation::Define(def)]).await;
        pair.apply(vec![event(1, b"team\0a", (10, 20))]).await;

        let mut query = scan(1, None, false);
        query.predicate.places.clear();
        query.predicate.families.insert(b"team".to_vec());
        query.predicate.valid = ValidSelect::At(15);
        query.shape = Shape::Total { index: "events".into(), group: vec![], frame: None };
        let scope = ScopeFilter::Unrestricted;
        let (answer, watched) = pair.watched(&scope, &query).await;
        assert_eq!(answer, Answer::Total { count: 1, sums: vec![] });
        pair.apply(vec![event(2, b"team\0b", (30, 40))]).await;
        assert_eq!(pair.ended(&scope, &watched).await, None);
        let came = pair.apply(vec![event(3, b"team\0b", (10, 20))]).await;
        assert_eq!(pair.ended(&scope, &watched).await, Some(came));
    });
}

/// An erase of a row in a place that the reader does not read ends no watched answer. One of a row that it read does.
pub fn an_erase_tells_nothing_of_a_hidden_place<R: Reference>() {
    use rtdb_typed::{model::{IndexDef, IndexKind, PLACE as BY_PLACE}, submit::EraseUnits};

    const OTHER: &[u8] = b"two";
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let Mutation::Define(mut def) = define(false) else { unreachable!() };
        def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
            group_by: vec![], sums: vec![], keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None,
        } }];
        let event = |id, place: &[u8], unit: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, 0, None) else { unreachable!() };
            row.place = place.to_vec();
            row.units = [unit.to_vec()].into();
            Mutation::Put { table, row }
        };
        let erase = |unit: &[u8]| Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [8; 32], hold: None, requested_at: None });
        pair.apply(vec![governed(def, BY_PLACE)]).await;
        pair.apply(vec![event(1, PLACE, b"unit/kept"), event(2, PLACE, b"unit/shown"), event(3, OTHER, b"unit/hidden")]).await;

        let mut query = scan(1, None, false);
        query.predicate.places.insert(OTHER.to_vec());
        query.shape = Shape::Total { index: "events".into(), group: vec![], frame: None };
        let one = reader(&[PLACE]);
        let (answer, watched) = pair.watched(&one, &query).await;
        assert_eq!(answer, Answer::Total { count: 2, sums: vec![] });
        pair.apply(vec![erase(b"unit/hidden")]).await;
        assert_eq!(pair.ended(&one, &watched).await, None, "the reader never held the row");
        let erased = pair.apply(vec![erase(b"unit/shown")]).await;
        assert_eq!(pair.ended(&one, &watched).await, Some(erased));
        assert_eq!(pair.watched(&one, &query).await.0, Answer::Total { count: 1, sums: vec![] });
    });
}

/// An erase in a place that no grant of a membership read named ends no watched answer, although the place is of the family
/// that the read selects from. An erase in a granted place does.
pub fn an_erase_tells_nothing_of_a_place_without_a_grant<R: Reference>() {
    use rtdb_typed::{filter::{IndexedMembership, MembershipRegistry, MembershipSelector}, model::{IndexDef, IndexKind}, submit::EraseUnits};

    const GRANTED: &[u8] = b"tenant\0one";
    const WITHHELD: &[u8] = b"tenant\0two";
    const REGISTRY: &[u8] = b"registry";
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let grants = TableName::new("app", "grants").unwrap();
        let ordered = |name: &str, columns: &[&str]| IndexDef {
            name: name.into(), kind: IndexKind::Ordered { columns: columns.iter().map(|&column| column.into()).collect() },
        };
        let Mutation::Define(mut data) = define(false) else { unreachable!() };
        data.indexes = vec![ordered("by_seq", &["seq"])];
        let registry = TableDef {
            table: grants.clone(),
            columns: [("seq", ColumnType::Int64), ("member", ColumnType::Binary)].map(|(name, ty)| ColumnDef {
                name: name.into(), ty, nullable: false, backfill: None,
            }).into(),
            indexes: vec![ordered("by_group", &["seq", "member"])], valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
        };
        let row = |id, place: &[u8], unit: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, i64::from(id), None) else { unreachable!() };
            row.place = place.to_vec();
            row.units = [unit.to_vec()].into();
            Mutation::Put { table, row }
        };
        let grant = |member: &[u8]| {
            let Mutation::Put { mut row, .. } = put(1, 0, None) else { unreachable!() };
            row.place = REGISTRY.to_vec();
            row.columns.insert("member".into(), Term::Value(Value::Binary(member.to_vec())));
            Mutation::Put { table: grants.clone(), row }
        };
        let erase = |unit: &[u8]| Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [8; 32], hold: None, requested_at: None });
        pair.apply(vec![Mutation::Define(data), Mutation::Define(registry)]).await;
        pair.apply(vec![
            row(1, GRANTED, b"unit/kept"), row(2, GRANTED, b"unit/shown"), row(3, WITHHELD, b"unit/hidden"), grant(GRANTED),
        ]).await;

        let mut count = scan(10, None, false);
        count.predicate.places.clear();
        count.predicate.families = BTreeSet::from([b"tenant".to_vec()]);
        count.predicate.filter = Some(Filter::PlaceSet {
            membership: IndexedMembership {
                registry: MembershipRegistry {
                    table: grants.clone(), index: "by_group".into(), place: REGISTRY.to_vec(), valid: None, member_column: "member".into(),
                },
                selector: MembershipSelector::Prefix(vec![Value::Int64(0)]),
            },
            residual: None,
        });
        count.shape = Shape::Count;
        let mut ordered = count.clone();
        ordered.shape = Shape::Rows {
            project: Projection::All, order: vec![OrderKey { column: Column::Field("seq".into()), descending: false }], limit: 10, after: None,
        };
        let all = ScopeFilter::Unrestricted;
        let (answer, counted) = pair.watched(&all, &count).await;
        assert_eq!(answer, Answer::Count(2));
        let (_, listed) = pair.watched(&all, &ordered).await;
        pair.apply(vec![erase(b"unit/hidden")]).await;
        for watched in [&counted, &listed] {
            assert_eq!(pair.ended(&all, watched).await, None, "no grant named the place");
        }
        let shown = pair.apply(vec![erase(b"unit/shown")]).await;
        for watched in [&counted, &listed] {
            assert_eq!(pair.ended(&all, watched).await, Some(shown));
        }
        assert_eq!(pair.watched(&all, &count).await.0, Answer::Count(1));
    });
}

/// An erase of a row under a label that the reader does not read ends no answer of it, also in a place that it reads. A flush
/// moves the labels of the erase to a file.
pub fn an_erase_tells_nothing_of_a_hidden_label<R: Reference>() {
    use rtdb_typed::submit::EraseUnits;

    const OTHER: &[u8] = b"two";
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let row = |id, label: &[u8], unit: &[u8]| {
            let Mutation::Put { table, mut row } = put_labelled(id, 0, label) else { unreachable!() };
            row.units = [unit.to_vec()].into();
            Mutation::Put { table, row }
        };
        let erase = |unit: &[u8]| Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [8; 32], hold: None, requested_at: None });
        pair.apply(vec![governed(labelled(), "label")]).await;
        pair.apply(vec![
            row(1, PLACE, b"unit/kept"), row(2, PLACE, b"unit/shown"), row(3, OTHER, b"unit/hidden"), row(4, OTHER, b"unit/later"),
        ]).await;

        let page = scan(10, None, false);
        let (one, two) = (reader(&[PLACE]), reader(&[OTHER]));
        let (_, watched) = pair.watched(&one, &page).await;
        let (_, other) = pair.watched(&two, &page).await;
        let hidden = pair.apply(vec![erase(b"unit/hidden")]).await;
        assert_eq!(pair.ended(&one, &watched).await, None, "the erase took no label of the reader");
        assert_eq!(pair.ended(&two, &other).await, Some(hidden));
        assert!(pair.writer.flush().await.unwrap().is_some());
        assert_eq!(pair.ended(&one, &watched).await, None, "the file names the labels of the erase");
        assert_eq!(pair.ended(&two, &other).await, Some(hidden));
        pair.apply(vec![erase(b"unit/later")]).await;
        assert_eq!(pair.ended(&one, &watched).await, None);
        let shown = pair.apply(vec![erase(b"unit/shown")]).await;
        assert_eq!(pair.ended(&one, &watched).await, Some(shown));
    });
}

/// Hidden documents change neither the hits of a reader of labels, nor their scores, nor what the page says of its exactness and work.
pub fn a_ranked_page_tells_nothing_of_a_hidden_row<R: Reference>() {
    use rtdb_typed::model::{F32, IndexDef, IndexKind};

    const OTHER: &[u8] = b"two";
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let mut def = labelled();
        def.columns.extend([
            ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
            ColumnDef { name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None },
        ]);
        def.indexes = vec![
            IndexDef { name: "body".into(), kind: IndexKind::Text { column: "body".into(), analyzer: Default::default(), filter_fields: vec![] } },
            IndexDef { name: "by_embedding".into(), kind: IndexKind::Vector {
                column: "embedding".into(), filter_fields: vec![], recall: None, model: None, router: Default::default(),
            } },
        ];
        let document = |id, label: &[u8], body: &str, x: f32, y: f32| {
            let Mutation::Put { table, mut row } = put_labelled(id, 0, label) else { unreachable!() };
            row.columns.insert("body".into(), Term::Value(Value::Utf8(body.into())));
            row.columns.insert("embedding".into(), Term::Value(Value::Vector(vec![F32(x), F32(y)])));
            Mutation::Put { table, row }
        };
        pair.apply(vec![governed(def, "label")]).await;
        pair.apply(vec![document(1, PLACE, "fox", 1.0, 0.0), document(2, PLACE, "fox fox owl", 1.0, 1.0), document(3, PLACE, "owl wren", 0.0, 1.0)]).await;

        let ranked = |shape| Query { shape, ..scan(2, None, false) };
        let queries = [
            ranked(Shape::Text { index: "body".into(), query: "fox".into(), project: Projection::All, limit: 2, after: None }),
            ranked(Shape::Vector {
                index: "by_embedding".into(), vector: vec![F32(1.0), F32(0.0)], near: None, project: Projection::All, limit: 2, after: None, within: None,
            }),
        ];
        let one = reader(&[PLACE]);
        let mut before = Vec::new();
        for query in &queries { before.push(pair.ranked(&one, query).await); }
        assert!(before.iter().all(|page| page.hits.len() == 2), "{before:?}");
        pair.apply(vec![document(4, OTHER, "fox fox fox", 1.0, 0.0), document(5, OTHER, "fox wren", 1.0, 0.1)]).await;
        for (query, before) in queries.iter().zip(&before) {
            assert_eq!(pair.ranked(&one, query).await, *before);
            assert_ne!(pair.ranked(&reader(&[PLACE, OTHER]), query).await, *before, "a reader of both labels sees the documents");
        }
    });
}

pub fn scoped_uniqueness_gets_one_decision<R: Reference>() {
    use rtdb_typed::{
        model::{IndexDef, IndexKind, PLACE as BY_PLACE},
        submit::{Branch, Condition, ScopedFinalHolder, ScopedHolder, ScopedTuple, ScopedUnique, SubmitSite},
    };
    use rtdb_value::{coord::{DatabaseId, LogCut, LogId}, scope::{ScopeGrant, ScopeTagColumn}};

    run(R::create(*ID.as_bytes()), async |mut pair| {
        let claims = TableName::new("sys", "family_claim_registry").unwrap();
        let Mutation::Define(mut def) = define(false) else { unreachable!() };
        def.table = claims.clone();
        def.indexes = vec![IndexDef { name: "by_seq".into(), kind: IndexKind::Ordered { columns: vec!["seq".into()] } }];
        let claim = |id, seq| {
            let Mutation::Put { row, .. } = put(id, seq, None) else { unreachable!() };
            Mutation::Put { table: claims.clone(), row }
        };
        pair.apply(vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: BY_PLACE.into() } }]).await;
        let first = pair.apply(vec![claim(1, 10)]).await;
        let current = pair.apply(vec![claim(1, 10)]).await;

        let custody = ScopedHolder::custody_digest([]);
        let id = |id: u32| id.to_be_bytes().to_vec();
        let held = |through, holder: Option<u64>, finals: &[u32], seq| Condition::ScopedUnique(ScopedUnique::new(
            claims.clone(), "by_seq".into(), PLACE.to_vec(),
            LogCut { log: LogId::of(DatabaseId(*ID.as_bytes())), through: Version(through) },
            vec![ScopedTuple {
                values: vec![Value::Int64(seq)],
                holders: holder.map(|position| ScopedHolder {
                    id: id(1), database: *ID.as_bytes(), position, valid_from: i64::MIN, valid_to: None, custody,
                }).into_iter().collect(),
                final_holders: finals.iter().map(|holder| ScopedFinalHolder { id: id(*holder), custody }).collect(),
            }],
        ).unwrap());
        let awaiting = Condition::ScopedUnique(ScopedUnique::awaiting(claims.clone(), "by_seq".into(), PLACE.to_vec()).unwrap());
        let stranger = ScopeFilter::scoped(ScopeGrant { read: [b"two".to_vec()].into(), write: [PLACE.to_vec()].into() }).for_decision();
        let every = DecisionScope::unrestricted();
        let moved = || Err(Refusal::ScopedEvidenceMoved.at(SubmitSite::Condition));
        for (caller, condition, seq, expected) in [
            (&every, awaiting, 20, moved()),
            (&every, held(current, Some(first), &[1, 2], 10), 10, moved()),
            (&every, held(current, None, &[2], 10), 10, moved()),
            (&every, held(current, Some(current), &[2], 10), 10, moved()),
            (&stranger, held(current, Some(current), &[1, 2], 10), 10, Err(Refusal::ConstraintAboveWriter.at(SubmitSite::Condition))),
            (&every, held(current, Some(current), &[1, 2], 10), 10, Ok(Branch::Alternative)),
            (&every, held(current, None, &[2], 20), 20, Ok(Branch::Primary)),
        ] {
            let alternative = Alternative { condition, on_false: vec![claim(3, 30)] };
            let answer = pair.submit_as(caller, vec![claim(2, seq)], vec![], Some(alternative)).await;
            match (answer, expected) {
                (Evidence::Applied { branch, .. }, Ok(expected)) => assert_eq!(branch, expected),
                (answer, Err(refusal)) => assert_eq!(answer, Evidence::Unrecorded(refusal)),
                (answer, expected) => panic!("expected {expected:?}, received {answer:?}"),
            }
        }
    });
}

/// A document is put again with an expiry after the read. The same words keep the answer until the document ends, and no sweep
/// and no other commit tells of its end.
pub fn a_text_answer_ends_with_a_document_put_again_since_the_read<R: Reference>() {
    use rtdb_typed::model::{IndexDef, IndexKind};

    // Each submission takes one second, and the fifth is the first after this.
    const END: i64 = 4_500_000;
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let mut def = labelled();
        def.expires = true;
        def.columns.push(ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None });
        def.indexes = vec![IndexDef { name: "body".into(), kind: IndexKind::Text {
            column: "body".into(), analyzer: Default::default(), filter_fields: vec![],
        } }];
        let document = |id, body: &str, expires: Option<i64>| {
            let Mutation::Put { table, mut row } = put_labelled(id, 0, PLACE) else { unreachable!() };
            row.columns.insert("body".into(), Term::Value(Value::Utf8(body.into())));
            row.expires = expires.map(Instant::At);
            Mutation::Put { table, row }
        };
        pair.apply(vec![governed(def, "label")]).await;
        pair.apply(vec![document(1, "fox", None), document(2, "owl wren", None)]).await;

        let query = Query {
            shape: Shape::Text { index: "body".into(), query: "fox".into(), project: Projection::All, limit: 2, after: None },
            ..scan(2, None, false)
        };
        let one = reader(&[PLACE]);
        let (_, held) = pair.held(&one, &query).await;
        pair.apply(vec![document(2, "owl wren", Some(END))]).await;
        assert!(pair.stands(&one, &held).await, "the document has the same words");
        assert!(!pair.stands(&one, &held).await, "the scores no longer count the document");
    });
}

const END: i64 = 4_500_000;
const LATER: i64 = 60_000_000;

/// The database stands at `head`. The first row of `query` expires at [`END`] and the next at [`LATER`]. A reader told of the
/// first expiry gets the same cut again. Only a read of the rows live at that instant is not told of it a second time.
/// Gives that read, and one whose instant lies ahead of the clock that judges.
async fn stands_past_the_expiry_it_was_told_of<R: Reference>(
    pair: &InMemoryHostedHarness<R>, head: u64, query: &Query,
) -> [Watched<R::Watch>; 2] {
    let all = ScopeFilter::Unrestricted;
    let live = |at| {
        let mut query = query.clone();
        if let Some(Filter::PlaceSet { residual, .. }) = &mut query.predicate.filter {
            *residual = Some(Box::new(Filter::live_at(at)));
        } else {
            query.predicate = query.predicate.and(Filter::live_at(at));
        }
        query
    };
    let says = |verdict: std::result::Result<Option<Timestamp>, u64>| [verdict; 2];

    let (_, first) = pair.watched(&all, query).await;
    assert_eq!(pair.verdicts(&all, &first, Timestamp(END - 1)).await, says(Ok(Some(Timestamp(END)))), "{:?}", query.shape);
    assert_eq!(pair.verdicts(&all, &first, Timestamp(END)).await, says(Err(head)), "{:?}", query.shape);
    let (_, same) = pair.watched(&all, query).await;
    assert_eq!(pair.verdicts(&all, &same, Timestamp(END)).await, says(Err(head)), "the cut still holds the row: {:?}", query.shape);

    let (_, again) = pair.watched(&all, &live(END)).await;
    assert_eq!(pair.verdicts(&all, &again, Timestamp(END)).await, says(Ok(Some(Timestamp(LATER)))), "{:?}", query.shape);
    assert_eq!(pair.verdicts(&all, &again, Timestamp(LATER)).await, says(Err(head)), "{:?}", query.shape);

    let (_, ahead) = pair.watched(&all, &live(LATER)).await;
    assert_eq!(pair.verdicts(&all, &ahead, Timestamp(END)).await, says(Ok(None)), "{:?}", query.shape);
    [again, ahead]
}

/// The rows come from the places that a registry grants. A row that expires sooner, in a place without a grant, is of no
/// answer and names no expiry.
pub fn a_membership_read_past_an_expiry_is_not_ended_by_it_again<R: Reference>() {
    use rtdb_typed::{filter::{IndexedMembership, MembershipRegistry, MembershipSelector}, model::{IndexDef, IndexKind}};

    const GRANTED: &[u8] = b"tenant\0one";
    const WITHHELD: &[u8] = b"tenant\0two";
    const REGISTRY: &[u8] = b"registry";
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let grants = TableName::new("app", "grants").unwrap();
        let ordered = |name: &str, columns: &[&str]| IndexDef {
            name: name.into(), kind: IndexKind::Ordered { columns: columns.iter().map(|&column| column.into()).collect() },
        };
        let Mutation::Define(mut data) = define(false) else { unreachable!() };
        data.expires = true;
        data.indexes = vec![ordered("by_seq", &["seq"])];
        let registry = TableDef {
            table: grants.clone(),
            columns: [("seq", ColumnType::Int64), ("member", ColumnType::Binary)].map(|(name, ty)| ColumnDef {
                name: name.into(), ty, nullable: false, backfill: None,
            }).into(),
            indexes: vec![ordered("by_group", &["seq", "member"])], valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
        };
        let row = |id: u32, place: &[u8], expires: Option<i64>| {
            let Mutation::Put { table, mut row } = put(id, i64::from(id), None) else { unreachable!() };
            row.place = place.to_vec();
            row.expires = expires.map(Instant::At);
            Mutation::Put { table, row }
        };
        let grant = {
            let Mutation::Put { mut row, .. } = put(1, 0, None) else { unreachable!() };
            row.place = REGISTRY.to_vec();
            row.columns.insert("member".into(), Term::Value(Value::Binary(GRANTED.to_vec())));
            Mutation::Put { table: grants.clone(), row }
        };
        pair.apply(vec![Mutation::Define(data), Mutation::Define(registry)]).await;
        let head = pair.apply(vec![
            row(1, GRANTED, None), row(2, GRANTED, Some(END)), row(3, GRANTED, Some(LATER)), row(4, WITHHELD, Some(END - 1_000_000)), grant,
        ]).await;

        let mut query = scan(10, None, false);
        query.predicate.places.clear();
        query.predicate.families = BTreeSet::from([b"tenant".to_vec()]);
        query.predicate.filter = Some(Filter::PlaceSet {
            membership: IndexedMembership {
                registry: MembershipRegistry {
                    table: grants.clone(), index: "by_group".into(), place: REGISTRY.to_vec(), valid: None, member_column: "member".into(),
                },
                selector: MembershipSelector::Prefix(vec![Value::Int64(0)]),
            },
            residual: None,
        });
        let by_seq = Shape::Rows {
            project: Projection::All, order: vec![OrderKey { column: Column::Field("seq".into()), descending: false }], limit: 10, after: None,
        };
        let mut standing = Vec::new();
        for shape in [query.shape.clone(), by_seq, Shape::Count] {
            standing.extend(stands_past_the_expiry_it_was_told_of(&pair, head, &Query { shape, ..query.clone() }).await);
        }
        pair.apply(vec![row(5, GRANTED, None)]).await;
        for watched in &standing {
            assert!(pair.ended(&ScopeFilter::Unrestricted, watched).await.is_some(), "a row that both readers see is put");
        }
    });
}

/// Row 2 expires at 4.5 s and row 3 at 60 s, and no commit follows the one at 2 s until the last.
pub fn a_read_past_an_expiry_is_not_ended_by_it_again<R: Reference>() {
    use rtdb_typed::model::{F32, IndexDef, IndexKind};

    run(R::create(*ID.as_bytes()), async |mut pair| {
        let Mutation::Define(mut def) = define(false) else { unreachable!() };
        def.expires = true;
        def.columns.push(ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None });
        def.columns.push(ColumnDef { name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None });
        def.indexes = vec![
            IndexDef { name: "by_seq".into(), kind: IndexKind::Ordered { columns: vec!["seq".into()] } },
            IndexDef { name: "by_body".into(), kind: IndexKind::Text { column: "body".into(), analyzer: Default::default(), filter_fields: vec![] } },
            IndexDef { name: "by_embedding".into(), kind: IndexKind::Vector {
                column: "embedding".into(), filter_fields: vec![], model: None, recall: None, router: Default::default(),
            } },
        ];
        let row = |id: u32, expires: Option<i64>| {
            let Mutation::Put { table, mut row } = put(id, i64::from(id), None) else { unreachable!() };
            row.columns.insert("body".into(), Term::Value(Value::Utf8("fox".into())));
            row.columns.insert("embedding".into(), Term::Value(Value::Vector(vec![F32(1.0), F32(id as f32)])));
            row.expires = expires.map(Instant::At);
            Mutation::Put { table, row }
        };
        pair.apply(vec![Mutation::Define(def)]).await;
        let head = pair.apply(vec![row(1, None), row(2, Some(END)), row(3, Some(LATER))]).await;

        let all = ScopeFilter::Unrestricted;
        let shapes = [
            scan(10, None, false).shape,
            Shape::Rows {
                project: Projection::All, order: vec![OrderKey { column: Column::Field("seq".into()), descending: false }], limit: 10, after: None,
            },
            Shape::Count,
            Shape::Text { index: "by_body".into(), query: "fox".into(), project: Projection::All, limit: 10, after: None },
            Shape::Vector {
                index: "by_embedding".into(), vector: vec![F32(1.0), F32(0.0)], near: None, project: Projection::All, limit: 10, after: None, within: None,
            },
        ];
        let mut standing = Vec::new();
        for shape in shapes {
            let query = Query { shape, ..scan(10, None, false) };
            standing.extend(stands_past_the_expiry_it_was_told_of(&pair, head, &query).await);
        }
        pair.apply(vec![row(1, None), row(4, None)]).await;
        for watched in &standing { assert!(pair.ended(&all, watched).await.is_some(), "a row that both readers see is put"); }
    });
}

/// One document expires at 3 s and no commit follows the one at 2 s. The published statistics still count it, so a reader at
/// 3 s must sum the live postings instead, as the embedded engine always does.
pub fn a_text_read_past_an_expiry_leaves_the_published_epochs<R: Reference>() {
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let Mutation::Define(mut def) = define(false) else { unreachable!() };
        def.expires = true;
        def.columns = vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }];
        def.indexes = vec![rtdb_typed::model::IndexDef { name: "body".into(), kind: rtdb_typed::model::IndexKind::Text {
            column: "body".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        } }];
        let key = rtdb_typed::index_projection::section_key(&def, "body", 0).unwrap();
        let expiry = Timestamp(3_000_000);
        let document = |id, body: &str, expires: Option<i64>| {
            let Mutation::Put { table, mut row } = put(id, 0, None) else { unreachable!() };
            row.columns = BTreeMap::from([("body".into(), Term::Value(Value::Utf8(body.into())))]);
            row.expires = expires.map(Instant::At);
            Mutation::Put { table, row }
        };
        pair.apply(vec![Mutation::Define(def)]).await;
        pair.apply(vec![
            document(1, "fox", None), document(2, "fox fox owl", Some(expiry.0)), document(3, "owl wren", None),
        ]).await;

        let head = pair.hosted.applied_head().await.unwrap().unmasked();
        let published = |live_at| crate::ordered_reads::text_statistics(
            head.fold(), head.fold().snapshot().lineage_erasures(), head.cut(), &key, PLACE, &[b"fox".as_slice()],
            rtdb_value::scope::RowAccess::All, live_at, 16,
        ).unwrap().is_some();
        assert!(published(Timestamp(expiry.0 - 1)));
        assert!(!published(expiry));

        let mut scores = Vec::new();
        for live_at in [None, Some(expiry.0)] {
            let mut query = scan(10, None, false);
            query.shape = Shape::Text { index: "body".into(), query: "fox".into(), project: Projection::All, limit: 10, after: None };
            query.predicate.filter = live_at.map(Filter::live_at);
            let ranked = |answer: Answer<rtdb_typed::read::AdapterRow>| {
                let Answer::Ranked(page) = answer else { panic!("ranked page") };
                page.rows.into_iter().map(|((row, _), score)| (row.id, score)).collect::<Vec<_>>()
            };
            let embedded = ranked(pair.embedded.read(&query, None, &ScopeFilter::Unrestricted, false, None).await.unwrap().answer);
            let CommittedReadOutcome::Read(mut read) = pair.hosted.adapter_read_columnar_bounded(
                vec![query], None, AdapterReadEvidence::None, &ScopeFilter::Unrestricted, &CancellationToken::new(), false, None, None, false,
            ).await.unwrap() else { panic!("unconditional read") };
            assert_eq!(ranked(read.rows.answers.pop().unwrap().answer), embedded);
            scores.push(embedded);
        }
        assert_eq!(scores[1].iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(), [1u32.to_be_bytes().to_vec()]);
        assert!(scores[0].iter().all(|hit| *hit != scores[1][0]), "the expired document no longer moves the score");
    });
}

#[test]
fn instant_series_writer_cuts_and_compacted_blocks_agree() {
    use rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey;
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::ValidMode};

    run((), async |pair| {
        let key = InstantSeriesKey::new(table().table_ref(), PLACE.to_vec(), vec![7]);
        let def = TableDef {
            table: table(), valid_mode: ValidMode::Instant, indexes: vec![], domain: None, rewind_exempt: false, place_by: None, expires: false,
            columns: ["value", "label"].map(|name| ColumnDef {
                name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
            }).into(),
        };
        let edit = |op| Mutation::InstantSeries(Edit {
            table: table(), place: PLACE.to_vec(), series_id: vec![7], key_payload: vec![7], label: PLACE.to_vec(), op,
        });
        let put = |at_micros| edit(Op::Put(Sample {
            at_micros, value: vec![at_micros as u8], label: PLACE.to_vec(), units: Default::default(),
            expires_micros: None, expires_after_micros: None, accepted_micros: None,
        }));
        let mut cuts = Vec::new();
        for (i, ops) in [
            vec![Mutation::Define(def), put(10), put(30), put(40)],
            vec![put(20)],
            vec![edit(Op::Point(30))],
            vec![edit(Op::Span { from: 10, to: Some(20) })],
        ].into_iter().enumerate() {
            let time = (i as i64 + 1) * 1_000_000;
            pair.keepers.set_time(time);
            pair.wall.store(time, Ordering::SeqCst);
            let seat = pair.hosted.handle().adapter_writer().await.unwrap();
            let request = Submit {
                database_id: seat.db_log.bytes(), retry_key: RetryIdentity::perpetual([i as u8 + 1; 16]).unwrap(),
                ops, guards: vec![], alternative: None, within: None, fence_lineage: None, blinding: None,
            };
            let (receipt, _) = pair.hosted.handle().adapter_submit(
                seat.epoch, [4; 32], request, None, DecisionScope::unrestricted(),
            ).await.unwrap();
            assert!(receipt.adapter.as_ref().unwrap().applied_primary(), "{:?}", receipt.adapter);
            cuts.push(receipt.basis.version());
        }
        pair.writer.flush().await.unwrap();
        let head = pair.hosted.applied_head().await.unwrap().unmasked();
        let series = head.fold().meta.instant_series().series_store(&key).unwrap();
        assert_eq!(series.blocks().len(), 2);
        for (&cut, expected) in cuts.iter().zip([vec![10, 30, 40], vec![10, 20, 30, 40], vec![10, 20, 40], vec![20, 40]]) {
            let query = Query {
                predicate: Predicate { table: table(), places: [PLACE.to_vec()].into(), families: Default::default(),
                    valid: ValidSelect::Overlaps(ValidTime { from: 10, to: Some(41) }), filter: None },
                shape: Shape::InstantSeries { reduction: None, direction: rtdb_typed::query::SeriesDirection::Ascending, ids: [vec![7]].into(), prefix: None, limit: 10, after: None },
                staged: Default::default(), section_after: None,
            };
            let page = pair.hosted.adapter_read_columnar(vec![query], Some(cut.0), AdapterReadEvidence::None,
                &ScopeFilter::Unrestricted, &CancellationToken::new(), false).await.unwrap();
            let rows = decode_wire_batch_to_rows(&page.rows.answers[0].def, &page.rows.columnar_answers[&0].batch).unwrap();
            assert_eq!(rows.iter().map(|(row, _)| row.valid.from).collect::<Vec<_>>(), expected);
        }
        use rtdb_fold_persisted::history::InstantSeriesManifest;
        use rtdb_typed::{read::series::Purpose, workspace::Workspace};
        use rtdb_value::scope::RowAccess;
        let basis = cuts[2];
        let source = head.fold().meta.instant_series();
        let mut packed = source.clone();
        packed.compact_through(basis).unwrap();
        let reopened = InstantSeriesManifest::decode_standalone(&packed.encode_standalone().unwrap()).unwrap();
        let mut after = None;
        for start in [10, 20, 40] {
            let query = Query {
                predicate: Predicate { table: table(), places: [PLACE.to_vec()].into(), families: Default::default(),
                    valid: ValidSelect::All, filter: None },
                shape: Shape::InstantSeries { reduction: None, direction: rtdb_typed::query::SeriesDirection::Ascending, ids: [vec![7]].into(), prefix: None, limit: 1, after },
                staged: Default::default(), section_after: None,
            };
            let page = pair.hosted.adapter_read_columnar(vec![query.clone()], Some(basis.0), AdapterReadEvidence::None,
                &ScopeFilter::Unrestricted, &CancellationToken::new(), false).await.unwrap();
            let delivered = &page.rows.columnar_answers[&0];
            let rows = decode_wire_batch_to_rows(&page.rows.answers[0].def, &delivered.batch).unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].0.valid.from, start);
            let read = |manifest: &InstantSeriesManifest, purpose| manifest.select_samples(
                &query, basis, page.rows.cut.system_time, RowAccess::All, None, |_| false,
                &mut Workspace::unlimited(), purpose).unwrap();
            let issued = read(source, Purpose::Record);
            assert_eq!(read(&reopened, Purpose::Record), issued);
            assert_eq!(read(&reopened, Purpose::Page), read(source, Purpose::Page));
            let replay = read(&reopened, Purpose::Replay);
            assert_eq!(replay.digest, issued.digest);
            assert_eq!(replay.erasure, issued.erasure);
            after = delivered.resume.clone();
            assert_eq!(after.is_some(), start != 40);
        }
        let merged = series.merge_settled(cuts[2]).unwrap();
        assert_eq!(merged.blocks().len(), 1);
        assert!(merged.blocks()[0].retractions.base().contains(2));
        assert_eq!(merged.blocks()[0].retractions.deltas().len(), 1);
        let scan = |cut| {
            let block = &merged.blocks()[0];
            let hidden = block.retractions.at(merged.admit(cut).unwrap());
            block.versioned_samples(|_| Ok(())).unwrap().into_iter().enumerate()
                .filter(|(slot, (_, row))| (10..=39).contains(&row.at_micros) && !hidden.hides(*slot as u32))
                .map(|(_, (origin, row))| (row.at_micros, origin)).collect::<Vec<_>>()
        };
        assert_eq!(scan(cuts[2]), [(10, cuts[0]), (20, cuts[1])]);
        assert_eq!(scan(cuts[3]), [(20, cuts[1])]);
    });
}

pub fn hot_delta_ordered_cuts<R: Reference>() {
    run(R::create(*ID.as_bytes()), async |mut pair| {
        pair.apply(vec![define(false)]).await;
        let seed = pair.apply(vec![put(1, 48, None)]).await;
        let delta = |amount| Mutation::Delta(rtdb_typed::submit::FieldDelta {
            table: table(), place: PLACE.to_vec(), id: 1u32.to_be_bytes().to_vec(), column: "seq".into(),
            delta: amount, min_bound: Some(0), max_bound: None,
        });
        assert_eq!(pair.submit(vec![delta(-1), delta(-48)], vec![]).await,
            Evidence::Unrecorded(Refusal::CounterBound { mutation: 1 }));
        let mut cuts = vec![(seed, 48)];
        for i in 0..64 {
            if i < 48 {
                cuts.push((pair.apply(vec![delta(-1)]).await, 47 - i));
            } else {
                assert_eq!(pair.submit(vec![delta(-1)], vec![]).await,
                    Evidence::Unrecorded(Refusal::CounterBound { mutation: 0 }));
            }
        }
        let guard = Guard::Unchanged { predicate: point(1).predicate, since: seed };
        assert!(matches!(pair.submit(vec![put(1, 47, None)], vec![guard]).await,
            Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. })));
        pair.apply(vec![put(1, 7, None)]).await;
        cuts.push((pair.apply(vec![delta(1)]).await, 8));
        pair.apply(vec![Mutation::Delete {
            table: table(), place: PLACE.to_vec(), id: 1u32.to_be_bytes().to_vec(), units: Default::default(),
        }]).await;
        assert_eq!(pair.submit(vec![delta(1)], vec![]).await,
            Evidence::Unrecorded(Refusal::CounterBound { mutation: 0 }));
        for (cut, balance) in cuts {
            let Answer::Rows { rows, .. } = pair.page(point(1), Some(cut), false).await.unwrap() else { panic!("rows") };
            assert_eq!(rows[0].0.columns["seq"], Value::Int64(balance));
        }
    });
}

/// Rows with few different values are written again, moved and deleted at random, and the commits go to several files. Every page
/// in the order of the index is the page of the engine that reads its whole ranges at once, also before and after a restore.
pub fn ordered_pages_over_rewritten_rows<R: Reference>(valid_time: bool) {
    use rtdb_typed::model::{IndexDef, IndexKind};

    const ROWS: u64 = 260;
    let noted = |id: u32, seq: i64, note: i64, valid| {
        let Mutation::Put { table, mut row } = put(id, seq, valid) else { unreachable!() };
        row.columns.insert("note".into(), Term::Value(Value::Int64(note)));
        Mutation::Put { table, row }
    };
    let page = |descending: bool, limit, project, kept: bool| {
        let mut query = scan(limit, None, false);
        let mut order = vec![OrderKey { column: Column::Field("seq".into()), descending }];
        if descending { order.push(OrderKey { column: Column::Id, descending }); }
        query.shape = Shape::Rows { project, order, limit, after: None };
        query.predicate.filter = kept.then(|| Filter::Compare {
            column: Column::Field("note".into()), op: Compare::Eq, value: Value::Int64(3),
        });
        query
    };
    run(R::create(*ID.as_bytes()), async |mut pair| {
        let Mutation::Define(mut def) = define(valid_time) else { unreachable!() };
        def.columns.push(ColumnDef { name: "note".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        def.indexes.push(IndexDef { name: "by_seq".into(), kind: IndexKind::Ordered { columns: vec!["seq".into()] } });
        pair.apply(vec![Mutation::Define(def)]).await;
        let mut state = 3u64;
        let mut next = |below: u64| {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % below
        };
        let mut standing = BTreeSet::new();
        let mut cuts = Vec::new();
        for round in 0..18 {
            let first = next(ROWS);
            let ops: Vec<_> = (0..90).filter_map(|step| {
                let id = u32::try_from((first + step * 7) % ROWS).unwrap();
                if next(5) == 0 {
                    return standing.remove(&id).then(|| Mutation::Delete {
                        table: table(), place: PLACE.to_vec(), id: id.to_be_bytes().to_vec(), units: Default::default(),
                    });
                }
                standing.insert(id);
                let from = i64::try_from(next(40)).unwrap();
                let valid = valid_time.then_some((from, from + 1 + i64::try_from(next(40)).unwrap()));
                Some(noted(id, i64::try_from(next(6)).unwrap(), i64::try_from(next(10)).unwrap(), valid))
            }).collect();
            let cut = pair.apply(ops).await;
            if round % 9 == 8 { cuts.push(cut); }
            if round % 5 == 4 { pair.writer.flush().await.unwrap(); }
        }

        let walk = async |pair: &InMemoryHostedHarness<R>, cut| {
            let index_only = Projection::Columns(BTreeSet::from(["seq".into()]));
            for (descending, limit, project, kept) in [
                (false, 110, Projection::All, false), (true, 110, Projection::All, false), (false, 110, index_only.clone(), false),
                (true, 110, index_only, false), (false, 9, Projection::All, true), (true, 9, Projection::All, true),
            ] {
                let mut query = page(descending, limit, project, kept);
                for number in 0.. {
                    let answer = pair.page(query.clone(), Some(cut), number % 2 == 0).await.unwrap();
                    let more = match answer {
                        Answer::Rows { resume: Some(resume), .. } => {
                            let Shape::Rows { after, .. } = &mut query.shape else { unreachable!() };
                            *after = Some(resume);
                            query.section_after = None;
                            true
                        }
                        Answer::SectionRows { resume, .. } => {
                            query.section_after = Some(resume);
                            true
                        }
                        _ => false,
                    };
                    if !more {
                        assert!(kept || number > 0, "the rows fill more than one page");
                        break;
                    }
                }
            }
        };
        for cut in &cuts { walk(&pair, *cut).await; }

        let scope = ScopeFilter::Unrestricted;
        for descending in [false, true] {
            let (answer, held) = pair.held(&scope, &page(descending, 110, Projection::All, false)).await;
            assert!(pair.stands(&scope, &held).await, "the judge reads the page that was served");
            let Answer::Rows { rows, .. } = answer else { panic!("a page of rows") };
            let id = u32::from_be_bytes(rows[50].0.id.as_slice().try_into().unwrap());
            pair.apply(vec![noted(id, 7, 7, valid_time.then_some((0, 90)))]).await;
            assert!(!pair.stands(&scope, &held).await, "a row of the page moved");
        }

        let restored = pair.restore(cuts[0]).await;
        walk(&pair, restored).await;
        pair.writer.flush().await.unwrap();
        walk(&pair, restored).await;
    });
}

pub fn primary_rows_empty_window_and_system_from_parity<R: Reference>() {
    use arrow_array::{Array as _, TimestampMicrosecondArray};

    run(R::create(*ID.as_bytes()), async |mut pair| {
        pair.apply(vec![define(true)]).await;
        pair.apply(vec![
            put(1, 10, Some((0, 100))),
            put(2, 20, Some((0, 100))),
        ]).await;
        let cut = pair.apply(vec![put(3, 30, Some((50, 150)))]).await;
        let expected_sf = pair.embedded.cut().system_time.0;

        let filter = Some(Filter::Compare {
            column: Column::Field("seq".into()),
            op: Compare::Eq,
            value: Value::Int64(30),
        });
        let make_query = |after: Option<Keyset>| Query {
            predicate: Predicate {
                table: table(),
                places: BTreeSet::from([PLACE.to_vec()]),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: filter.clone(),
            },
            shape: Shape::PrimaryRows {
                project: Projection::All,
                limit: 1,
                after,
                include_system_from: true,
            },
            staged: Default::default(),
            section_after: None,
        };

        let Answer::Rows { rows, resume } = pair.page(make_query(None), Some(cut), false).await.unwrap() else { panic!("rows") };
        assert!(rows.is_empty() && resume.is_some(), "an empty page with a cursor is not the last one");

        let mut after = None;
        let mut pages = 0usize;
        let mut seen_ids = Vec::new();
        let mut seen_sf = Vec::new();
        loop {
            let query = make_query(after.take());
            let scope = ScopeFilter::Unrestricted;
            let memory = pair.embedded.read(&query, Some(cut), &scope, false, None).await.unwrap();
            let CommittedReadOutcome::Read(hosted) = pair.hosted.adapter_read_columnar_bounded(
                vec![query],
                Some(cut),
                AdapterReadEvidence::None,
                &scope,
                &CancellationToken::new(),
                false,
                None,
                None,
                false,
            ).await.unwrap() else { panic!("unconditional read") };
            let mut rows = hosted.rows;
            let answer = rows.answers.pop().unwrap();
            let col = rows.columnar_answers.remove(&0).expect("hosted columnar primary fast path");
            let sf_col = col
                .batch
                .column_by_name(rtdb_typed::read::ARROW_SYSTEM_FROM)
                .and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>())
                .expect("hosted batch carries _system_from");
            for i in 0..sf_col.len() {
                seen_sf.push((!sf_col.is_null(i)).then(|| sf_col.value(i)));
            }
            let decoded = decode_wire_batch_to_rows(&answer.def, &col.batch).unwrap();
            let hosted_answer = Answer::Rows { rows: decoded, resume: col.resume };
            assert_eq!(hosted_answer, memory.answer);
            let Answer::Rows { rows, resume } = hosted_answer else { unreachable!() };
            seen_ids.extend(rows.into_iter().map(|(row, _)| u32::from_be_bytes(row.id.try_into().unwrap())));
            pages += 1;
            after = resume;
            if after.is_none() { break; }
            assert!(pages <= 4);
        }
        assert!(pages >= 2);
        assert_eq!(seen_ids, vec![3]);
        assert_eq!(seen_sf, vec![Some(expected_sf)]);
    });
}
