use std::sync::Arc;

use rtdb_cell_due::{due_queue::{DueKind, DueMarker}, due_runner::{CellDueReporter, row_deadlines::fire_due}};
use rtdb_cell_records::records::NamedRecord;
use rtdb_fold_persisted::durable_roots::birth_object;
use rtdb_index::lifecycle::StageLease;
use rtdb_history::{
    lineage::{Audience, AudienceSalt, BirthStatement, BirthTerms, ForkPoint},
    row_deadline::{Armed, Edit, RowAddress, Slot, continued_deadline_event_id},
};
use rtdb_dr_recovery::family_head::recovery::RecoveryImage as _;
use rtdb_recovery_proof::replaced::{ReplacedRegion, ReplacedRegions};
use rtdb_keys::keyrings::{Key32, LineageKey};
use rtdb_row_deadlines::RowDeadlineTimer;
use rtdb_attachment::timer::{EventTimer, TimerId};
use rtdb_store::register::{CasOutcome, Cell, NodeId};
use rtdb_typed::{
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName, Value},
    submit::{self as adapter, Evidence, Key, Mutation, PutRow, Submit, Term, interest::{ChangeInterest, InterestEdit, Rearm}},
};
use rtdb_value::{coord::Version, timestamp::Timestamp};
use rtdb_writer::WriterHandle;
use uuid::Uuid;

use super::*;
use crate::databases::WriterDatabases;
use crate::lifecycle::{
    acts::{BirthAdmission, BirthPlan},
    region_recovery::{history::ReplacementRoot, installer::ReplacementBirth, root::{ImportedRoots, tests::{SOURCE, certified}}},
    seats::{Seats, SeatsParts},
};
use crate::residency::Residency;
use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};

const REPLACEMENT: Uuid = Uuid::from_u128(42);
const SUCCESSOR: Uuid = Uuid::from_u128(43);

struct Databases {
    opener: rtdb_writer::DatabaseOpener,
    collection: Arc<rtdb_collection::DomainCollection>,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
}

#[async_trait::async_trait]
impl WriterDatabases for Databases {
    async fn writer_database(&self, db: rtdb_value::coord::DatabaseId) -> Result<WriterHandle> { self.opener.writer_database(db.uuid()).await }
    async fn reader_database(&self, db: rtdb_value::coord::DatabaseId) -> Result<WriterHandle> { self.opener.reader_database(db.uuid()).await }
    fn opener(&self) -> &rtdb_writer::DatabaseOpener { &self.opener }
    fn collection(&self) -> &rtdb_collection::DomainCollection { &self.collection }
    fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
    fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { None }
}

/// A Cell whose databases keep their deadline slots in the registers its pool arms timers in.
struct Timed {
    cell: HostedCell,
    logs: CellLogs,
    registers: DueStore,
    pool: Pool,
}

impl Timed {
    fn new() -> Self {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10))).with_scoped_heads();
        let registers = DueStore::in_memory();
        let pool = Pool::new(cell.logs().observer_pool().scope.pool.name.as_str());
        let storage = cell.storage().reattached(|ports| {
            ports.due_reporter = Some(CellDueReporter::new(registers.clone(), rtdb_store::register::Cell::new("cell"), pool.clone(), "node-1"));
            ports.row_deadline_store = Some(registers.deadlines().clone());
            ports.census_fence_reader = Some(Arc::new(rtdb_cell_bridge::writer_ports::WriterPorts::new(registers.control_records())));
        });
        let logs = cell.logs().with_storage(storage);
        Self { cell, logs, registers, pool }
    }

    fn databases(&self) -> Arc<dyn WriterDatabases> {
        Arc::new(Databases {
            opener: self.logs.storage().clone(), collection: Arc::clone(self.cell.collection()), jobs: Arc::clone(self.logs.jobs()),
        })
    }

    /// Gives birth to the successor that a declared loss of `lost` names, as the loss does before it seals.
    async fn succeed(&self, lost: Uuid, terms: BirthTerms) {
        let records = self.registers.control_records();
        let named = NamedRecord::at_birth(None, Some(BirthStatement::new([0x5a; 32]).unwrap()));
        assert!(matches!(records.create_named(&Cell::new("cell"), Db(lost), &named).await.unwrap(), CasOutcome::Applied(_)));
        let lost = records.require_rebuildable(&Cell::new("cell"), Db(lost)).await.unwrap();
        let seats = Seats::new(SeatsParts {
            cell: Cell::new("cell"), pool: self.pool.clone(), node: NodeId::new("node-2"), me: [2; 32],
            own: self.logs.observer_pool(), databases: self.databases(), registers: self.registers.clone(),
            residency: Arc::new(Residency::new(8, 4)),
        });
        let evidence = crate::decide::LossEvidence {
            keepers: vec![1, 2], replaced: Vec::new(), terminated: vec!["i-1".into()], statement: "terminated".into(), confirmed: true,
        };
        let plan = BirthPlan::LossSuccessor { lost, evidence, window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, custody_edep: None };
        seats.birth(Db(SUCCESSOR), &plan, terms, BirthAdmission::Fresh).await.unwrap();
    }

    async fn slot(&self, db: Uuid, role: &str) -> Option<Slot> {
        let log = self.logs.observer(db);
        let head = log.head().await.unwrap();
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&head).await.unwrap() else { panic!("the head is open") };
        RowDeadlineIndex::new(self.registers.deadlines(), &self.cell.memory, "cell", Db(db)).slots(roots, &row()).await.unwrap().get(role)
    }

    /// The names of the timers armed for `db`.
    async fn timers(&self, db: Uuid) -> Vec<TimerId> {
        let mut names = Vec::new();
        for (marker, _) in self.registers.timers().row_deadline_markers_of(&self.pool, Db(db)).await.unwrap() {
            let payload = self.registers.timers().marker_name(&marker).await.unwrap().expect("a deadline marker has a payload");
            names.push(serde_json::from_str::<EventTimer>(&payload).unwrap().id);
        }
        names
    }

    /// `db` holds the deadline that `armed` continues, armed at `at_micros` under an event of its own, and it fires.
    async fn fires(&self, db: Uuid, armed: Uuid, at_micros: i64) {
        let root = birth_object(self.cell.store().as_ref(), db).await.unwrap().unwrap();
        let event_id = continued_deadline_event_id(armed, db, logkeeper_contract::root_digest(&root.root));
        assert_eq!(self.slot(db, "kept").await, Some(Slot::Armed(Armed { at_micros, event_id })));
        let row = row();
        let timer = RowDeadlineTimer {
            target: rtdb_attachment::timer::DueTarget::Unsharded,
            table: row.table, row_key: row.row_key, role: "kept".into(), at_micros, event_id,
        };
        let timer = self.registers.deadlines().timer_names("cell", Db(db)).await.unwrap().timer(&timer);
        assert_eq!(self.timers(db).await, vec![timer.id], "the birth arms the timer of each deadline it holds, and no other");
        self.cell.set_keeper_interval(100_000, 100_001);
        assert!(fire_due(&self.registers, &self.logs.observer_pool(), &self.pool, Db(db), &timer, &self.cell.memory).await.unwrap());
        assert!(matches!(self.slot(db, "kept").await, Some(Slot::FiredPending(fired)) if fired.armed.event_id == event_id));
    }
}

fn terms() -> BirthTerms { BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32])) }

fn table() -> TableName { TableName::new("app", "bytes").unwrap() }

fn row() -> RowAddress { RowAddress { table: table().table_ref(), row_key: rtdb_value::place::row_key(b"home", b"seat") } }

/// The deadline of an interest on [`row`].
fn followed() -> adapter::RowDeadlineAddress {
    let row = row();
    adapter::RowDeadlineAddress { key: Key { table: row.table, bytes: Bytes::from(row.row_key) }, role: "follow".into() }
}

/// Arms `role` at `at_micros` and answers the event the source armed it under. The first submission makes the row.
async fn arm_role(writer: &WriterHandle, db: Uuid, key: u8, role: &str, at_micros: i64) -> Uuid {
    let mut ops = Vec::new();
    if key == 1 {
        ops.push(Mutation::Define(TableDef {
            table: table(),
            columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
            indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None,
        }));
        ops.push(Mutation::Put { table: table(), row: PutRow {
            bound_debits: Default::default(), id: b"seat".to_vec(), place: b"home".to_vec(), units: Default::default(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("value".into(), Term::Value(Value::Binary(b"standing".to_vec())))].into(),
        } });
    }
    let row = row();
    ops.push(Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: Key { table: row.table, bytes: Bytes::from(row.row_key) }, role: role.into() },
        edit: Edit::Set { at_micros },
    }));
    let applied = submit_ops(writer, db, key, ops).await;
    let Evidence::Applied { row_deadlines, .. } = &applied else { unreachable!() };
    row_deadlines[0].armed.unwrap().event_id
}

/// Submits `ops` under the retry key `key` and answers what they applied.
async fn submit_ops(writer: &WriterHandle, db: Uuid, key: u8, ops: Vec<Mutation>) -> Evidence {
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let (receipt, _) = writer.adapter_submit(epoch, [4; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.as_bytes())).bytes(),
        within: None, retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap(), guards: vec![],
        alternative: None, ops,
    }, None, rtdb_domain::scope::DecisionScope::unrestricted()).await.unwrap();
    let applied = receipt.adapter.clone().expect("a submission has evidence");
    assert!(matches!(applied, Evidence::Applied { .. }), "the edit applies: {applied:?}");
    applied
}

#[tokio::test]
async fn the_successor_of_a_lost_log_fires_the_deadlines_its_durable_point_covers() {
    // The annex settles an edit's slots with the next one. Without a later edit the last slots stay reserved in the lost
    // segment, at a position the root covers; with one, the reservation lies above the root and goes with the segment.
    for lost_edit in [false, true] {
        let timed = Timed::new();
        timed.logs.create(SOURCE).await.unwrap();
        let writer = timed.logs.writer(SOURCE, 1).await.unwrap();
        let event = arm_role(&writer, SOURCE, 1, "kept", 20_000).await;
        writer.retained_root(None).await.unwrap();
        if lost_edit { arm_role(&writer, SOURCE, 2, "lost", 30_000).await; }
        drop(writer);

        timed.succeed(SOURCE, terms()).await;
        assert_eq!(timed.slot(SUCCESSOR, "lost").await, None, "a write above the durable point is lost with its deadline");
        timed.fires(SUCCESSOR, event, 20_000).await;
    }
}

#[tokio::test]
async fn the_successor_of_a_lost_log_arms_the_interests_of_its_durable_point() {
    for lost_edit in [false, true] {
        let timed = Timed::new();
        timed.logs.create(SOURCE).await.unwrap();
        let writer = timed.logs.writer(SOURCE, 1).await.unwrap();
        arm_role(&writer, SOURCE, 1, "kept", 20_000).await;
        submit_ops(&writer, SOURCE, 2, vec![Mutation::Interest(InterestEdit::Declare(ChangeInterest {
            deadline: followed(), table: table(), places: None,
        }))]).await;
        writer.retained_root(None).await.unwrap();
        if lost_edit {
            submit_ops(&writer, SOURCE, 3, vec![Mutation::Interest(InterestEdit::Withdraw { deadline: followed() })]).await;
        }
        assert_eq!(timed.slot(SOURCE, "follow").await, None);
        drop(writer);

        timed.succeed(SOURCE, terms()).await;
        let root = birth_object(timed.cell.store().as_ref(), SUCCESSOR).await.unwrap().unwrap();
        let event_id = Rearm::Birth(logkeeper_contract::root_digest(&root.root)).event(&followed());
        assert!(matches!(timed.slot(SUCCESSOR, "follow").await, Some(Slot::Armed(armed)) if armed.event_id == event_id));
        let names = timed.registers.deadlines().timer_names("cell", Db(SUCCESSOR)).await.unwrap();
        assert!(timed.timers(SUCCESSOR).await.contains(&names.id(&row(), "follow", event_id)));
    }
}

#[tokio::test]
async fn the_successor_of_a_lost_database_is_woken_for_its_expiring_rows_and_ends_its_index_stage() {
    let timed = Timed::new();
    timed.logs.create(SOURCE).await.unwrap();
    let writer = timed.logs.writer(SOURCE, 1).await.unwrap();
    let table = TableDef {
        table: table(),
        columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(), valid_mode: false.into(), expires: true, place_by: None,
    };
    let mut indexed = table.clone();
    indexed.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
    submit_ops(&writer, SOURCE, 1, vec![Mutation::Define(table.clone()), Mutation::Put { table: table.table.clone(), row: PutRow {
        bound_debits: Default::default(), id: b"seat".to_vec(), place: b"home".to_vec(), units: Default::default(),
        valid_from: None, valid_to: None, expires: Some(adapter::Instant::At(20_000)),
        columns: [("value".into(), Term::Value(Value::Binary(b"standing".to_vec())))].into(),
    } }]).await;
    submit_ops(&writer, SOURCE, 2, vec![Mutation::PrepareIndex {
        def: indexed, lease: StageLease { owner: b"build".to_vec(), expires_at_micros: 30_000 },
    }]).await;
    writer.retained_root(None).await.unwrap();
    drop(writer);

    timed.succeed(SOURCE, terms()).await;
    let timers = timed.registers.timers();
    let general = timers.markers_of(&timed.pool, &Db(SUCCESSOR).to_string()).await.unwrap();
    assert!(general.iter().any(|marker| marker.kind == DueKind::RowExpiry), "a writer has to name the first row that expires");
    let storage = timed.logs.storage();
    let reader = storage.reader_database(SUCCESSOR).await.unwrap();
    reader.load_newest_root().await.unwrap();
    let stages = reader.applied_index_stages(&storage.buffers(), &storage.settings().memory).await.unwrap();
    let [stage] = stages.as_slice() else { panic!("the successor holds the one stage: {stages:?}") };
    assert_eq!(stage.expires_at_micros, 30_000);
    let marker = DueMarker::index_expiry(timed.pool.clone(), Db(SUCCESSOR), stage);
    assert!(timers.armed(&marker).await.unwrap(), "nobody else ends the stage that the lost database prepared");
}

#[tokio::test]
async fn a_replacement_and_its_unflushed_successor_keep_the_deadlines_of_the_certified_image() {
    let source = Timed::new();
    source.logs.create(SOURCE).await.unwrap();
    let writer = source.logs.writer(SOURCE, 1).await.unwrap();
    arm_role(&writer, SOURCE, 1, "flushed", 15_000).await;
    writer.retained_root(None).await.unwrap();
    // Above the image's base, so its suffix holds the deadline and the slots stand at the cut.
    let event = arm_role(&writer, SOURCE, 2, "kept", 20_000).await;
    let image = certified(&source.logs).await;
    let cut = image.cut().1;
    let at = InheritedDeadlines::decode(&image.base().deadlines).unwrap().at();
    assert_eq!(at, Version(cut.basis.version().0), "the slots are those of the certified version");

    let partner = Timed::new();
    let storage = partner.logs.storage();
    let lineage = LineageKey::new(SOURCE, Key32::new([6; 32]));
    storage.units().keys().lineages().adopt_recovered(&lineage).await.unwrap();
    let lost = ReplacedRegion::new("source", Uuid::from_u128(0xe1), "east", cut.system_time, cut.system_time).unwrap();
    let regions = ReplacedRegions::default().followed_by(lost.clone()).unwrap();
    rtdb_lineage::birth_records::inherit_birth(partner.cell.store().as_ref(), REPLACEMENT, SOURCE, &regions).await.unwrap();
    let roots = ImportedRoots::new(
        Cell::new("cell"), partner.databases(), partner.logs.observer_pool(), partner.registers.clone(), "node-1".into(),
    );
    let birth = ReplacementBirth {
        source: SOURCE, lost: &lost, replacement: REPLACEMENT, point: ForkPoint { cut, filter: None }, binding: image.binding([9; 32]),
        image: &image, lineage: &lineage,
    };
    let first = roots.bear(&birth).await.unwrap();
    assert_eq!(roots.bear(&birth).await.unwrap(), first);
    let born = birth_object(partner.cell.store().as_ref(), REPLACEMENT).await.unwrap().unwrap();
    let own = |armed| continued_deadline_event_id(armed, REPLACEMENT, first);
    assert_eq!(partner.slot(REPLACEMENT, "kept").await, Some(Slot::Armed(Armed { at_micros: 20_000, event_id: own(event) })));
    let armed = partner.timers(REPLACEMENT).await;
    assert_eq!(armed.len(), 2, "a retry arms no second timer");
    let names = partner.registers.deadlines().timer_names("cell", Db(REPLACEMENT)).await.unwrap();
    assert!(armed.contains(&names.id(&row(), "kept", own(event))));

    // Slots of another version are not this image's, whoever signs them.
    let rtdb_fold_persisted::durable_roots::ColdRoot::Imported(imported) = born.decode().unwrap() else { panic!("an imported birth") };
    let elsewhere = InheritedDeadlines::none(Version(at.0 + 1));
    assert!(stage_imported(storage, "cell", Db(REPLACEMENT), &imported, &born.root, &elsewhere).await.is_err());

    // The replacement wakes and is lost before it publishes a root of its own.
    drop(partner.logs.writer(REPLACEMENT, 1).await.unwrap());
    partner.succeed(REPLACEMENT, imported.terms).await;
    let root = birth_object(partner.cell.store().as_ref(), SUCCESSOR).await.unwrap().unwrap();
    let event_id = continued_deadline_event_id(event, SUCCESSOR, logkeeper_contract::root_digest(&root.root));
    assert_eq!(partner.slot(SUCCESSOR, "kept").await, Some(Slot::Armed(Armed { at_micros: 20_000, event_id })));
    assert_eq!(partner.timers(SUCCESSOR).await.len(), 2);
}
