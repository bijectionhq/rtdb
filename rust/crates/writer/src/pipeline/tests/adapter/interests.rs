//! A declared change interest from its declaration to its end: what arms its deadline, and what a restore, an erase and a fork
//! leave of it.

use super::*;
use rtdb_dues::RowDeadlineDue;
use rtdb_history::row_deadline::{Edit, Slot};
use rtdb_history::row_deadline::RowDeadlineRoots;
use rtdb_log::deadline::{RowDeadlineHead};
use rtdb_row_deadline_store::RowDeadlineIndex;
use rtdb_store::register::Db;
use rtdb_typed_model::{model::TableName, submit::interest::{ChangeInterest, InterestEdit}};

const ROLE: &str = "follow";
const HANDLER_PLACE: &[u8] = b"handler";

/// Keeps every timer that a writer arms.
#[derive(Default)]
struct Timers(std::sync::Mutex<Vec<RowDeadlineDue>>);

impl rtdb_row_deadline_store::review::DeadlineReviews for Timers {
    fn clear_ended_row_deadlines<'a>(
        &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
        _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadline_store::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
        Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
    }
}

impl rtdb_dues::DueReporter for Timers {
    fn report<'a>(&'a self, _: Uuid, _: rtdb_attachment::due::ReportPosition, _: &'a rtdb_attachment::due::DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn arm_row_deadline<'a>(&'a self, _: Uuid, timer: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.0.lock().unwrap().push(timer.clone()); Ok(()) })
    }
    fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: rtdb_dues::HeadRead<'a, rtdb_dues::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [RowDeadlineDue], _: rtdb_dues::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
}

/// The deadline of the handler's row. The row lies at another place than the one that the interest follows.
fn deadline() -> adapter::RowDeadlineAddress {
    let key = Key { table: adapter_table().table_ref(), bytes: Bytes::from(rtdb_value::place::row_key(HANDLER_PLACE, b"handler")) };
    adapter::RowDeadlineAddress { key, role: ROLE.into() }
}

fn handler(unit: &[u8]) -> adapter::Mutation {
    let mut put = put_unit(b"handler", b"handler", unit);
    let adapter::Mutation::Put { row, .. } = &mut put else { panic!("a put") };
    row.place = HANDLER_PLACE.to_vec();
    put
}

fn declare(table: &TableName) -> adapter::Mutation {
    adapter::Mutation::Interest(InterestEdit::Declare(ChangeInterest {
        deadline: deadline(), table: table.clone(), places: Some(rtdb_value::place::Selector::Places([ADAPTER_PLACE.to_vec()].into())),
    }))
}

fn withdraw() -> adapter::Mutation { adapter::Mutation::Interest(InterestEdit::Withdraw { deadline: deadline() }) }

fn cancel(event_id: Uuid) -> adapter::Mutation {
    adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit { address: deadline(), edit: Edit::Cancel { event_id } })
}

/// A database with one interest in the changes of [`ADAPTER_PLACE`].
struct Followed {
    cell: Cell,
    writer: WriterCore,
    epoch: u64,
    commits: u8,
    timers: Arc<Timers>,
}

impl Followed {
    async fn open() -> Self {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (writer, epoch) = writer_with_history(&cell).await;
        Self::follow(cell, writer, epoch, adapter_table(), vec![]).await
    }

    /// Follows the place in `table` of the database that `writer` writes, after `first`.
    async fn follow(cell: Cell, mut writer: WriterCore, epoch: u64, table: TableName, first: Vec<adapter::Mutation>) -> Self {
        let timers = Arc::new(Timers::default());
        writer.options.due_reporter = Some(timers.clone());
        let mut followed = Self { cell, writer, epoch, commits: 100, timers };
        if !first.is_empty() { followed.write(first).await; }
        followed.write(vec![handler(OTHER_UNIT), declare(&table)]).await;
        followed
    }

    fn request(&mut self, ops: Vec<adapter::Mutation>) -> adapter::Submit {
        self.commits += 1;
        submission(&self.cell, &self.writer, self.commits, vec![], ops)
    }

    async fn write(&mut self, ops: Vec<adapter::Mutation>) -> Receipt {
        let request = self.request(ops);
        let receipt = submit(&mut self.writer, self.epoch, request).await;
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
        receipt
    }

    async fn slot(&self) -> Option<Slot> { slot(&self.cell, &self.writer).await }

    async fn armed(&self) -> Uuid {
        let Some(Slot::Armed(armed)) = self.slot().await else { panic!("expected an armed interest") };
        armed.event_id
    }

    async fn fire(&self) -> Uuid {
        let event = self.armed().await;
        let database = self.writer.options.database;
        let log = self.cell.logs.observer(database);
        let objects = self.writer.options.row_deadline_store.clone().unwrap();
        let index = RowDeadlineIndex::new(&objects, &self.writer.options.memory, log.db.cell.as_str(), Db(database));
        let (head, roots) = open_roots(&log).await;
        let (roots, _) = index.stage_fire(roots, deadline().row(), ROLE, event, 1 << 40).await.unwrap().unwrap();
        log.publish_row_deadline_fire(head, roots).await.unwrap();
        event
    }

    fn timers(&self) -> Vec<Uuid> { self.timers.0.lock().unwrap().iter().map(|timer| timer.event_id).collect() }
}

async fn open_roots(log: &rtdb_log::DatabaseLog) -> (logkeeper_contract::Versioned<logkeeper_contract::Head>, RowDeadlineRoots) {
    let head = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&head).await.unwrap() else { panic!("expected an open head") };
    (head, roots)
}

/// The slot of [`deadline`], and that the interest stands as the slot says.
async fn slot(cell: &Cell, writer: &WriterCore) -> Option<Slot> {
    let database = writer.options.database;
    let log = cell.logs.observer(database);
    let index = RowDeadlineIndex::new(
        writer.options.row_deadline_store.as_ref().unwrap(), &writer.options.memory, log.db.cell.as_str(), Db(database),
    );
    let (_, roots) = open_roots(&log).await;
    let slots = index.slots(roots, &deadline().row()).await.unwrap();
    assert_eq!(slots.keeps_interest(ROLE), index.interests(roots).await.unwrap().get(&deadline()).is_some());
    slots.get(ROLE)
}

async fn is_declared(followed: &Followed) -> bool {
    let database = followed.writer.options.database;
    let log = followed.cell.logs.observer(database);
    let index = RowDeadlineIndex::new(
        followed.writer.options.row_deadline_store.as_ref().unwrap(), &followed.writer.options.memory, log.db.cell.as_str(), Db(database),
    );
    let (_, roots) = open_roots(&log).await;
    index.interests(roots).await.unwrap().get(&deadline()).is_some()
}

#[tokio::test]
async fn matching_commits_join_one_event_and_its_cancel_arms_the_next_one_for_a_later_change() {
    let mut followed = Followed::open().await;
    assert_eq!(followed.slot().await, None, "the declaration alone arms nothing");

    let request = followed.request(vec![put_value(b"a", b"first")]);
    let first = submit(&mut followed.writer, followed.epoch, request.clone()).await;
    assert!(!first.replayed);
    assert!(submit(&mut followed.writer, followed.epoch, request).await.replayed);
    followed.write(vec![put_value(b"b", b"second")]).await;
    let event = followed.fire().await;
    assert_eq!(followed.timers(), [event], "every matching commit joins the event that stands");

    followed.write(vec![put_value(b"c", b"third")]).await;
    assert!(matches!(followed.slot().await, Some(Slot::FiredPending(fired)) if fired.armed.event_id == event));
    followed.write(vec![put_value(b"d", b"derived"), cancel(event)]).await;
    let next = followed.armed().await;
    assert_ne!(next, event);
    assert_eq!(followed.timers(), [event, next], "the timer of the new event is stored before the commit");

    let request = followed.request(vec![put_value(b"never", b"never"), cancel(event)]);
    let stale = followed.writer.writes().adapter_submit(followed.epoch, PRINCIPAL, request, DecisionScope::unrestricted()).await.unwrap_err();
    assert!(stale.is(&Kind::Conflict(ConflictKind::Conflict)));
    assert!(!adapter_rows(&followed.writer).await.iter().any(|(id, _)| id == b"never"));
    assert_eq!(followed.armed().await, next);
}

#[tokio::test]
async fn a_cancel_without_a_later_change_leaves_the_interest_quiet() {
    let mut followed = Followed::open().await;
    followed.write(vec![put_value(b"a", b"first")]).await;
    let event = followed.fire().await;
    let mut elsewhere = put_value(b"a", b"elsewhere");
    let adapter::Mutation::Put { row, .. } = &mut elsewhere else { panic!("a put") };
    row.place = b"elsewhere".to_vec();
    followed.write(vec![elsewhere, cancel(event)]).await;
    assert_eq!(followed.slot().await, None);
    assert!(is_declared(&followed).await);

    followed.write(vec![put_value(b"a", b"second")]).await;
    assert_ne!(followed.armed().await, event);
}

#[tokio::test]
async fn an_interest_ends_when_it_is_withdrawn_and_when_its_row_goes() {
    let mut remove = delete(b"handler");
    let adapter::Mutation::Delete { place, .. } = &mut remove else { panic!("a delete") };
    *place = HANDLER_PLACE.to_vec();
    for end in [withdraw(), remove, erase_unit(OTHER_UNIT)] {
        let mut followed = Followed::open().await;
        followed.write(vec![put_value(b"a", b"first")]).await;
        followed.armed().await;
        followed.write(vec![end]).await;
        assert_eq!(followed.slot().await, None);
        assert!(!is_declared(&followed).await);
        followed.write(vec![put_value(b"a", b"second")]).await;
        assert_eq!(followed.timers().len(), 1);
    }
}

#[tokio::test]
async fn staged_interest_edits_settle_only_at_publish() {
    use rtdb_writer_index::publication::PublicationAdmission;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut core, _) = writer_with_history(&cell).await;
    core.options.due_reporter = Some(Arc::new(Timers::default()));
    core.options.staging_stock_bytes = 1 << 20;
    let objects = core.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&core.options.memory);
    let lease = rtdb_tx::publication::StageLease::Requested { until: core.longest_lease().await };
    let writer = WriterHandle::new(core);
    let binding = writer.adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let stage = async |retry: u8, ops| {
        let publication = PublicationId { database: binding.db_log, principal: PRINCIPAL, key: rtdb_domain::retry_identity::RetryIdentity::perpetual([retry; 16]).unwrap() };
        let key = PartKey { cell: PartCell::HOME, name: b"interest".to_vec() };
        let part = Part::new(Vec::new(), ops).unwrap().with_stage_lease(Some(lease));
        let staged = writer.stage_publication_part(admission, publication.clone(), key, None, part, DecisionScope::unrestricted()).await.unwrap();
        (publication, staged.manifest)
    };
    let publish = async |(publication, manifest)| {
        writer.publish_publication(admission, publication, manifest, None, None, DecisionScope::unrestricted()).await
    };
    let log = cell.logs.observer(DATABASE);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));

    let declared = stage(1, vec![handler(OTHER_UNIT), put_value(b"first", b"value"), declare(&adapter_table())]).await;
    assert!(index.interests(open_roots(&log).await.1).await.unwrap().is_empty());
    cell.reach(100);
    assert!(matches!(publish(declared.clone()).await.unwrap().0.adapter, Some(Evidence::Applied { .. })));
    assert!(publish(declared).await.unwrap().0.replayed);
    let (head, roots) = open_roots(&log).await;
    let Some(Slot::Armed(armed)) = index.slots(roots, &deadline().row()).await.unwrap().get(ROLE) else { panic!("expected an armed interest") };
    let (roots, _) = index.stage_fire(roots, deadline().row(), ROLE, armed.event_id, 100).await.unwrap().unwrap();
    log.publish_row_deadline_fire(head, roots).await.unwrap();

    let stale = stage(2, vec![put_value(b"refused", b"value"), cancel(Uuid::from_u128(1))]).await;
    cell.reach(200);
    let error = publish(stale).await.unwrap_err();
    assert!(error.is(&Kind::Conflict(ConflictKind::Conflict)));
    assert_eq!(open_roots(&log).await.1, roots);
    assert_eq!(writer.adapter_writer().await.unwrap().epoch, binding.epoch);

    let settled = stage(3, vec![cancel(armed.event_id)]).await;
    cell.reach(300);
    assert!(matches!(publish(settled).await.unwrap().0.adapter, Some(Evidence::Applied { .. })));
    let roots = open_roots(&log).await.1;
    assert_eq!(index.slots(roots, &deadline().row()).await.unwrap().get(ROLE), None);
    assert!(index.interests(roots).await.unwrap().get(&deadline()).is_some());

    let withdrawn = stage(4, vec![withdraw()]).await;
    cell.reach(400);
    assert!(matches!(publish(withdrawn).await.unwrap().0.adapter, Some(Evidence::Applied { .. })));
    assert!(index.interests(open_roots(&log).await.1).await.unwrap().is_empty());
}

/// A restore undoes the changes that nobody was told of, so it arms every interest that it brings back.
#[tokio::test]
async fn a_restore_arms_each_interest_of_the_cut_once_under_a_new_event() {
    let mut followed = Followed::open().await;
    followed.write(vec![put_value(b"a", b"first")]).await;
    let event = followed.fire().await;
    let kept = followed.write(vec![cancel(event)]).await.system_time;
    followed.write(vec![withdraw()]).await;
    assert!(!is_declared(&followed).await);

    followed.cell.reach(kept.0 + 10_000);
    followed.writer.forks().restore_to(kept).await.unwrap();
    let restored = followed.armed().await;
    assert_ne!(restored, event);
    assert_eq!(followed.timers(), [event, restored]);

    let event = followed.fire().await;
    followed.write(vec![cancel(event)]).await;
    assert_eq!(followed.slot().await, None, "nothing changed since the restore");
}

#[tokio::test]
async fn a_restore_before_the_declaration_takes_the_interest_back() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let before = writer.head().cut().system_time;
    let mut followed = Followed::follow(cell, writer, epoch, adapter_table(), vec![]).await;
    followed.write(vec![put_value(b"a", b"first")]).await;
    followed.cell.reach(before.0 + 10_000);
    followed.writer.forks().restore_to(before).await.unwrap();
    assert_eq!(followed.slot().await, None);
    assert!(!is_declared(&followed).await);
}

/// The erase stays, and with it the end of the interest of the erased row.
#[tokio::test]
async fn a_restore_below_the_erase_of_its_row_does_not_bring_an_interest_back() {
    let mut followed = Followed::open().await;
    let kept = followed.write(vec![put_value(b"a", b"first")]).await.system_time;
    followed.write(vec![erase_unit(OTHER_UNIT)]).await;
    followed.cell.reach(kept.0 + 10_000);
    followed.writer.forks().restore_to(kept).await.unwrap();
    assert_eq!(followed.slot().await, None);
    assert!(!is_declared(&followed).await);
}

#[tokio::test]
async fn a_parked_restore_arms_the_interest_of_the_cut() {
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_value::coord::TerminalCut;

    let cell = Cell::new();
    let (log, mut writer, _) = super::super::seated::restorable(&cell).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let first = vec![adapter::Mutation::Define(adapter_definition()), put_unit(b"a", b"private", UNIT)];
    let mut followed = Followed::follow(cell, writer, epoch, adapter_table(), first).await;
    let kept = followed.writer.head().cut();
    followed.write(vec![erase_unit(UNIT)]).await;
    let erased = followed.armed().await;
    let Followed { cell, mut writer, .. } = followed;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);

    let observed = log.observe_head().await.unwrap();
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: observed.writer_epoch.0, successor_epoch: base.version.0 + 1,
        pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let to = TerminalCut { position: kept.basis.position(), time_micros: Some(kept.system_time.0) };
    let mut restorer = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
    let timers = Arc::new(Timers::default());
    restorer.options.due_reporter = Some(timers.clone());
    let (shown, _) = restorer.forks().restore_cold_cut(&log, to, base.version, scope, None, None).await.unwrap();

    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&shown).await.unwrap() else { panic!("expected an open head") };
    let index = RowDeadlineIndex::new(restorer.options.row_deadline_store.as_ref().unwrap(), &restorer.options.memory, log.db.cell.as_str(), Db(DATABASE));
    let Some(Slot::Armed(armed)) = index.slots(roots, &deadline().row()).await.unwrap().get(ROLE) else { panic!("expected an armed interest") };
    assert_ne!(armed.event_id, erased);
    assert_eq!(timers.0.lock().unwrap().iter().map(|timer| timer.event_id).collect::<Vec<_>>(), [armed.event_id]);
}

/// No series edit is a row effect, and an erase of a sample edits no series.
#[tokio::test]
async fn an_edit_and_an_erase_of_an_instant_series_arm_the_interest_in_its_place() {
    use rtdb_typed_model::{instant::{self, Op, Sample}, model::{ColumnDef, ColumnType, TableDef, ValidMode}};

    let samples = TableName::new("app", "samples").unwrap();
    let define = adapter::Mutation::Define(TableDef {
        table: samples.clone(), valid_mode: ValidMode::Instant, expires: true,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(), indexes: vec![], place_by: None,
    });
    let put = |place: &[u8]| adapter::Mutation::InstantSeries(instant::Edit {
        table: samples.clone(), place: place.to_vec(), series_id: b"s".to_vec(), label: place.to_vec(), key_payload: vec![],
        op: Op::Put(Sample {
            at_micros: 4, accepted_micros: None, expires_after_micros: None, expires_micros: None, value: b"v".to_vec(),
            label: place.to_vec(), units: [UNIT.to_vec()].into(),
        }),
    });
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let mut followed = Followed::follow(cell, writer, epoch, samples.clone(), vec![define]).await;
    followed.write(vec![put(b"elsewhere")]).await;
    assert_eq!(followed.slot().await, None);
    followed.write(vec![put(ADAPTER_PLACE)]).await;
    let event = followed.fire().await;
    followed.write(vec![cancel(event)]).await;
    assert_eq!(followed.slot().await, None);
    followed.write(vec![erase_unit(UNIT)]).await;
    followed.armed().await;
}

/// The parent of a fork erases a row that the fork inherits. No record of the fork names the row, so the mask of the erase
/// arms the interest, although it writes no batch.
#[tokio::test(start_paused = true)]
async fn an_erase_that_a_fork_inherits_arms_its_interest_once() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    for changed in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, root_epoch) = writer_with_history(&cell).await;
        let inherited = submission(&cell, &root, 1, vec![], vec![put_unit(b"subject", b"erased", UNIT)]);
        submit(&mut root, root_epoch, inherited).await;
        let (fork, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
        let mut followed = Followed::follow(cell, fork, epoch, adapter_table(), vec![]).await;
        if changed {
            // The erased version is no longer the visible one, and the handler may still keep it.
            followed.write(vec![delete(b"subject")]).await;
            let event = followed.fire().await;
            followed.write(vec![cancel(event)]).await;
        }
        assert_eq!(followed.slot().await, None);

        end_idle_hold(&followed.writer).await;
        let erase = submission(&followed.cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        assert!(followed.writer.apply_lineage_masks().await.unwrap());
        let event = followed.fire().await;
        followed.write(vec![cancel(event)]).await;
        assert!(!followed.writer.apply_lineage_masks().await.unwrap());
        assert_eq!(followed.slot().await, None, "one mask arms once");
    }
}

#[tokio::test]
async fn the_next_writer_reads_the_interests_from_the_head() {
    for [change, last] in [[erase_unit(UNIT), delete(b"a")], [delete(b"a"), erase_unit(UNIT)]] {
        let mut followed = Followed::open().await;
        followed.write(vec![put_unit(b"a", b"first", UNIT)]).await;
        let event = followed.armed().await;
        followed.write(vec![change]).await;
        followed.writer.flush_writer().flush().await.unwrap();
        followed.write(vec![last]).await;
        let (cut, rows) = (followed.writer.head().cut(), stored_rows(&followed.writer).await);
        let Followed { cell, writer, .. } = followed;
        drop(writer);

        let mut reopened = cell.writer(DATABASE, 2).await;
        assert_eq!(reopened.head().cut(), cut);
        assert_eq!(stored_rows(&reopened).await, rows);
        let epoch = reopened.writes().adapter_writer().await.unwrap().epoch;
        let timers = Arc::new(Timers::default());
        reopened.options.due_reporter = Some(timers.clone());
        let mut followed = Followed { cell, writer: reopened, epoch, commits: 200, timers };
        assert_eq!(followed.fire().await, event);
        followed.write(vec![put_value(b"b", b"second")]).await;
        followed.write(vec![cancel(event)]).await;
        assert_ne!(followed.armed().await, event);
    }
}

/// The roots of this node moved past the ones that every Permit was given under.
struct StaleRoots(Anomaly);

impl crate::writer::admission_roots::AdmissionRoots for StaleRoots {
    fn require_current(&self, _: &rtdb_schema_vocab::event::EventAdmission) -> Result<()> { Err(self.0.clone()) }
}

#[tokio::test]
async fn a_write_admitted_under_stale_roots_is_refused_and_applies_nothing() {
    use rtdb_domain::{admission::{AuthorityPosition, PermitOrigin, PermitProvenance}, names::CellName, tenant::ActorKey};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let realm = CellName::try_from("cell".to_owned()).unwrap();
    let provenance = PermitProvenance::recorded(&realm, PermitProvenance::VERSION,
        AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 12).unwrap(),
        PermitOrigin::Configured { actor: ActorKey { cell: realm.clone(), digest: [9; 32] }, grant: [3; 32] },
    ).unwrap();
    let request = GuardedWrite::adapter_admitted(
        PRINCIPAL, submission(&cell, &writer, 93, vec![], vec![put_value(b"a", b"value")]), DecisionScope::unrestricted(),
    ).with_fence_actor(Some(FENCE_ACTOR)).with_permit_provenance(Some(provenance)).unwrap();
    let order = || TransactionOrder::Bound { epoch };
    let stale = Anomaly::from_code(Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable).code(), "The roots moved");
    writer.options.admission_roots = Some(Arc::new(StaleRoots(stale.clone())));

    let before = writer.head().cut();
    let refused = writer.apply_serial_transaction(&request, order(), rtdb_tx_contract::premises::FreshPremises::NONE).await.err()
        .expect("the roots that admitted the write do not stand");
    assert_eq!(refused.code, stale.code);
    assert!(refused.prior_use_unknown(), "an earlier send of the key can have applied");
    assert_eq!(writer.head().cut(), before);
    assert!(adapter_rows(&writer).await.is_empty());

    writer.options.admission_roots = None;
    let applied = writer.apply_serial_transaction(&request, order(), rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap().into_receipt();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "{applied:?}");
}
