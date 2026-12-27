use std::collections::BTreeMap;

use logkeeper_contract::{Ending, HeadVersion, Lsn, Next, Versioned};
use rtdb_value::canonical_size::document_bytes;
use rtdb_log::{PoolLog, restorable_floor::RestorableFloor};
use rtdb_cell_records::records::ScopeRef;
use rtdb_cell_records::standing::{Quarantine, Service, StandingEvent, SuspensionCut, SuspensionId};
use crate::test_support::hosted_cell::HostedCell;
use rtdb_tx::transact::{Cell as TxCell, Effects, Row, RowEffect, GuardedWrite, Window};
use rtdb_value::{id::{EntityId, TableRef}, value::Value};

use super::*;

struct TestPool(PoolLog);

#[async_trait::async_trait]
impl PoolLogs for TestPool {
    async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
}

struct Fixture {
    cell: HostedCell,
    log: DatabaseLog,
    access: HeadAccess,
    inventory: FootprintInventory,
}

impl Fixture {
    async fn new() -> Self { Self::over(DueStore::in_memory()).await }

    async fn over(registers: DueStore) -> Self {
        let database = Uuid::from_u128(42);
        let cell = HostedCell::new(Arc::new(|| Timestamp(10))).with_scoped_heads();
        cell.create(database).await;
        let log = cell.logs().observer(database);
        let access = HeadAccess::new(registers, Arc::new(TestPool(log.pool())), None, Cell::new("cell"));
        let inventory = FootprintInventory::new(cell.storage().clone());
        Self { cell, log, access, inventory }
    }

    async fn census(&self, version: HeadVersion) -> Census {
        self.access.logical_census("pool", AdmittedDatabase::unasked(self.log.database()), CensusAsk::of_head(version.0), Some(&self.inventory)).await.unwrap().split().0
    }

    async fn ask(&self, ask: CensusAsk, inventory: &FootprintInventory) -> Result<Census> {
        let database = AdmittedDatabase::unasked(self.log.database());
        Ok(self.access.logical_census("pool", database, ask, Some(inventory)).await?.split().0)
    }

    /// Parks as Cell does: seals the head Cold, then drops the sealed segment under the park's own checkpoint.
    async fn park(&self, writer: &rtdb_writer::WriterHandle) -> Versioned<Head> {
        let log = self.cell.logs().observer(Uuid::from_bytes(writer.database_id()));
        // A park fences the segment it writes, which the head names while it is Hot.
        let Head::Hot { genesis, .. } = log.head().await.unwrap().value else { panic!("a serving writer's head is Hot") };
        let sealed = logkeeper_contract::SegmentRef::new(genesis);
        let parked = writer.park_cold().await.unwrap();
        assert_eq!(parked.non_erase_at, None, "a suspended log commits nothing but erasure past its fence");
        let cold = writer.seal_parked(parked).await.unwrap();
        writer.drop_parked_history(&log, &sealed, cold.value.checkpoint().unwrap()).await.unwrap();
        cold
    }
}

async fn fixture_standing(log: &DatabaseLog, head: Versioned<Head>, standing: &Standing) -> Versioned<Head> {
    log.compare_control_annex(head, standing.encode().unwrap()).await.unwrap()
}

async fn suspension_fixture(log: &DatabaseLog, key: &[u8]) -> (Versioned<Head>, TerminalCut, ScopeRef) {
    let observed = log.observe_head().await.unwrap();
    let scope = ScopeRef { database_id: Db(log.database()), writer_epoch: observed.writer_epoch.0 };
    let fence = recorded_cut(&observed);
    let cut = SuspensionCut {
        head_position: fence.position, cut_version: rtdb_value::coord::Version(fence.position), head_version: observed.head.version.0 + 1,
        time_micros: fence.time_micros, frame_digest: observed.cut.frame_digest,
    };
    let standing = Standing::read_live(log, &observed.head).await.unwrap().suspend_at(
        SuspensionId { database_id: scope.database_id.0, writer_epoch: scope.writer_epoch, retry_key: key.to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") }, cut, None,
    ).unwrap();
    (fixture_standing(log, observed.into_head(), &standing).await, fence, scope)
}

async fn verify_fixture_erases(log: &DatabaseLog, head: Versioned<Head>, through: u64) -> Versioned<Head> {
    let mut standing = Standing::read_live(log, &head).await.unwrap();
    let Standing::Live { service: Service::Suspended { verified_through, .. }, .. } = &mut standing else {
        panic!("expected a held fixture")
    };
    *verified_through = through;
    fixture_standing(log, head, &standing).await
}

fn request(key: u8, op: RowEffect) -> GuardedWrite {
    GuardedWrite {
        adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(), key: rtdb_value::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
        require: vec![], window: Window::default(), guards: vec![], then: op.into(), otherwise: Effects::default(), requires: vec![],
    }
}

fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
    request(key, RowEffect::Put {
        table: TableRef::new("public", "docs"),
        rows: vec![Row {
            id: EntityId::Integer(id), valid: None,
            cells: [("text".into(), TxCell::Value(Value::Utf8(text.into())))].into(),
        }],
        if_absent: false,
    })
}

/// The place in the log that a recorded head's cut names.
fn log_cut(cut: CensusCut) -> TerminalCut {
    TerminalCut { position: cut.log_position.unwrap().0, time_micros: cut.time_micros }
}

fn live_docs(aggregate: &Aggregate) -> u64 {
    aggregate.ungrouped().live_keys + aggregate.groups().map(|(_, group)| group.live_keys).sum::<u64>()
}

fn assert_docs(census: Census, head: &Versioned<Head>, live: u64) -> [u64; 4] {
    let Census::At(CensusAt { version, cut, register, contents: CensusContents::Exact(aggregate), .. }) = census
        else { panic!("expected exact census totals") };
    assert_eq!(version, head.version.0);
    assert_eq!(cut.log_position, Some(head.value.recorded()));
    assert_eq!(&register, aggregate.register());
    let mut docs = aggregate.ungrouped();
    for (_, group) in aggregate.groups() {
        docs.live_keys += group.live_keys;
        docs.logical_key_bytes += group.logical_key_bytes;
        docs.logical_value_bytes += group.logical_value_bytes;
        docs.index_bytes += group.index_bytes;
    }
    assert_eq!(docs.live_keys, live);
    assert_eq!(docs.logical_key_bytes, live * 9);
    assert_eq!(docs.index_bytes, 0);
    [docs.live_keys, docs.logical_key_bytes, docs.logical_value_bytes, docs.index_bytes]
}

#[tokio::test]
async fn a_database_without_a_head_is_gone_only_without_its_birth_record() {
    let fixture = Fixture::new().await;
    let (cell, unborn) = (Cell::new("cell"), Db(Uuid::from_u128(77)));
    let records = fixture.access.registers.control_records();
    let birth = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
    records.create_named(&cell, unborn, &rtdb_cell_records::records::NamedRecord::new("unborn", birth)).await.unwrap();
    assert!(matches!(fixture.access.serving_epoch("pool", AdmittedDatabase::unasked(unborn.0)).await.unwrap(), crate::head_access::Served::Gone(crate::head_evidence::NameGone::UnderWay)));
    records.forget_named(&cell, unborn).await.unwrap();
    assert!(matches!(fixture.access.serving_epoch("pool", AdmittedDatabase::unasked(unborn.0)).await.unwrap(), crate::head_access::Served::Gone(crate::head_evidence::NameGone::Unknown)));
}

#[tokio::test]
async fn logical_census_reads_a_parked_root_and_returns_new_totals_after_an_erase() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(1, 1, "superseded")).await.unwrap();
    writer.transact(put(2, 1, "retained")).await.unwrap();
    writer.transact(put(3, 2, "erase me")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let totals = assert_docs(fixture.census(before.version).await, &before, 2);
    let value = |text: &str| document_bytes(&[("text".into(), Value::Utf8(text.into()))].into()).unwrap();
    assert_eq!(totals[2], value("retained") + value("erase me"));
    assert_eq!(assert_docs(fixture.census(before.version).await, &before, 2), totals);
    assert_eq!(fixture.log.head().await.unwrap(), before);

    let mut writer = fixture.cell.writer(database, 1).await;
    fixture.cell.pass_writes();
    writer.transact(request(4, RowEffect::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], permit_digest: None,
    })).await.unwrap();
    let after = fixture.park(&mut writer).await;
    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: None, .. })
            if version == after.version.0 && cut.log_position == Some(after.value.recorded())));
    assert_eq!(assert_docs(fixture.census(after.version).await, &after, 1)[2], value("retained"));
    assert_eq!(fixture.log.head().await.unwrap(), after);
}

async fn recount_parked_docs(
    fixture: &Fixture, head: &Versioned<Head>, register: &CensusRegister, ids: &[i64],
) -> (BTreeMap<String, rtdb_fold_persisted::census::Totals>, rtdb_fold_persisted::census::Totals) {
    use rtdb_fold_persisted::{census::Totals, persisted::{ReadKey, prefetch}};
    use rtdb_catalog::Admission;
    use rtdb_format::event::StoredOperation;

    let reader = fixture.inventory.0.recorded_reader_at_head(fixture.log.clone(), head.clone()).await.unwrap();
    let snapshot = reader.applied_head().await.unwrap();
    let view = fixture.log.observe_head().await.unwrap();
    assert_eq!(view.head.version, head.version);
    let time = view.cut.time_micros.map_or(snapshot.cut().system_time, Timestamp);
    let table = TableRef::new("public", "docs");
    let key_id = snapshot.snapshot().lineage_keys().table(&table);
    let iids = ids.iter().map(|&id| (id, key_id.of(&EntityId::Integer(id)))).collect::<Vec<_>>();
    let points = iids.iter().map(|&(_, iid)| ReadKey::Point { table: table.clone(), iid }).collect();
    let mut budget = Admission::read(&rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
    let rows = prefetch(&snapshot, &reader.buffers(), &points, snapshot.cut(), &mut budget).await.unwrap();
    let mut grouped: BTreeMap<String, Totals> = register.groups().iter().map(|group| (group.name.clone(), Totals::default())).collect();
    let mut remainder = Totals::default();
    for (id, iid) in iids {
        let history = rows.point(&table, iid).unwrap();
        let erased = history.iter().filter(|event| matches!(event.operation, StoredOperation::Erase))
            .map(|event| event.header().precedence()).max();
        let visible = history.iter().filter(|event| {
            !matches!(event.operation, StoredOperation::Erase)
                && event.system_from <= time && event.valid_time.contains(time)
                && Some(event.header().precedence()) > erased
        }).max_by_key(|event| event.header().precedence());
        let Some(StoredOperation::Put(cells)) = visible.map(|event| &event.operation) else { continue; };
        let key = ((id as u64) ^ (1 << 63)).to_be_bytes();
        let Some(Value::Utf8(text)) = cells.get("text") else { panic!("expected the fixture document"); };
        let value = [("text".into(), Value::Utf8(text.clone()))].into();
        let total = register.groups().iter().find(|group| group.admits(&table, &key))
            .map_or(&mut remainder, |group| grouped.get_mut(&group.name).unwrap());
        total.live_keys += 1;
        total.logical_key_bytes += 9;
        total.logical_value_bytes += document_bytes(&value).unwrap();
    }
    (grouped, remainder)
}

#[tokio::test]
async fn logical_census_matches_a_recount_through_restore_register_rebuild_and_quarantine() {
    use rtdb_value::census::CensusGroup;

    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    let restored_to = writer.transact(put(1, 1, "original")).await.unwrap().system_time;
    writer.retained_root(None).await.unwrap();
    writer.transact(put(2, 1, "overwritten")).await.unwrap();
    writer.transact(put(3, 2, "deleted")).await.unwrap();
    writer.transact(request(4, RowEffect::Delete {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], valid: None,
    })).await.unwrap();
    writer.transact(put(5, 3, "erased")).await.unwrap();
    fixture.cell.pass_writes();
    writer.transact(request(6, RowEffect::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(3)], permit_digest: None,
    })).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let (version_one, first_remainder) = recount_parked_docs(&fixture, &before, &CensusRegister::ungrouped(), &[1, 2, 3]).await;
    let Census::At(CensusAt { contents: CensusContents::Exact(prior), .. }) = fixture.census(before.version).await
        else { panic!("expected a census of the original register"); };
    assert!(version_one.is_empty());
    assert_eq!(prior.ungrouped(), first_remainder);

    let mut writer = fixture.cell.writer(database, 1).await;
    writer.restore_to(restored_to).await.unwrap();
    let restored = fixture.park(&mut writer).await;
    let (_, restored_remainder) = recount_parked_docs(&fixture, &restored, &CensusRegister::ungrouped(), &[1, 2, 3]).await;
    let Census::At(CensusAt { contents: CensusContents::Exact(prior), .. }) = fixture.census(restored.version).await
        else { panic!("expected the restored census"); };
    assert_eq!(prior.ungrouped(), restored_remainder);
    assert_eq!(restored_remainder.live_keys, 1);
    assert!(restored_remainder.logical_value_bytes < first_remainder.logical_value_bytes);

    let mut writer = fixture.cell.writer(database, 1).await;
    let old = fixture.log.head().await.unwrap();
    let replacement = CensusRegister::new(2, vec![CensusGroup {
        name: "accounts".into(), table: TableRef::new("public", "docs"), selector: rtdb_value::place::Selector::Family(b"acct".to_vec()),
    }]).unwrap();
    assert!(matches!(fixture.census(old.version).await, Census::At(CensusAt { register, contents: CensusContents::Exact(totals), .. })
        if register.version() == 1 && totals.ungrouped() == restored_remainder));
    writer.edit_census_register(replacement.clone()).await.unwrap();
    let edited = fixture.park(&mut writer).await;
    let (expected, remainder) = recount_parked_docs(&fixture, &edited, &replacement, &[1, 2, 3]).await;
    let Census::At(CensusAt { register, contents: CensusContents::Exact(after), cut, .. }) = fixture.census(edited.version).await
        else { panic!("expected a census under the installed declaration"); };
    assert_eq!(register, replacement);
    assert_eq!(after.groups().map(|(name, total)| (name.to_owned(), total)).collect::<BTreeMap<_, _>>(), expected);
    assert_eq!(after.ungrouped(), remainder);

    let quarantine = Standing::default().step(StandingEvent::RecordQuarantine(Quarantine {
        evidence_digest: [1; 32], verified_through: None,
    })).unwrap();
    let quarantined = fixture_standing(&fixture.log, edited, &quarantine).await;
    assert!(matches!(fixture.census(quarantined.version).await,
        Census::At(CensusAt { version, cut: quarantined_cut, register, contents: CensusContents::WriterQuarantined, .. })
            if version == quarantined.version.0 && quarantined_cut == cut && register.digest() == replacement.digest()));
    let cleared = fixture_standing(&fixture.log, quarantined, &Standing::default()).await;
    assert!(matches!(fixture.census(cleared.version).await, Census::At(CensusAt { contents: CensusContents::Exact(totals), .. }) if totals == after));
}

#[tokio::test]
async fn logical_census_holds_the_batches_up_to_its_cut_while_a_suspend_is_sealing() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(1, 1, "before the recorded cut")).await.unwrap();
    let before = fixture.park(&writer).await;
    assert_docs(fixture.census(before.version).await, &before, 1);
    let writer = fixture.cell.writer(database, 1).await;
    let second = writer.transact(put(2, 2, "after the recorded cut")).await.unwrap();
    let second_moment = writer.applied_head().await.unwrap().meta.census_fold().moment_time();
    let hot = fixture.log.head().await.unwrap();
    let prepared = writer.park_cold().await.unwrap();
    let committed = fixture.cell.logs().committed(database).await.unwrap();
    let Census::At(CensusAt { version, cut, as_of, contents: CensusContents::Exact(aggregate), .. }) = fixture.census(hot.version).await
        else { panic!("expected exact census totals") };
    assert_eq!(version, hot.version.0);
    assert_eq!(live_docs(&aggregate), if cut.version < second.basis.version() { 1 } else { 2 });
    assert!(as_of <= second_moment, "a batch outside the totals is timed at or after as_of");
    assert_eq!(fixture.log.head().await.unwrap(), hot);
    assert_eq!(fixture.cell.logs().committed(database).await.unwrap(), committed);
    writer.seal_parked(prepared).await.unwrap();
    let (parked, fence, scope) = suspension_fixture(&fixture.log, &[5; 16]).await;
    assert!(matches!(fixture.census(hot.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == parked.version.0 && log_cut(cut) == fence && held.scope == scope && held.retry_key == vec![5; 16]));
}

#[tokio::test]
async fn an_awake_census_holds_every_acknowledged_batch_and_claims_no_time_that_the_log_does_not_prove() {
    let fixture = Fixture::new().await;
    fixture.cell.logs().set_time(10_000);
    let writer = fixture.cell.writer(fixture.log.database(), 1).await;
    writer.transact(put(1, 1, "first")).await.unwrap();
    let second = writer.transact(put(2, 2, "second")).await.unwrap();
    let moment = writer.applied_head().await.unwrap().meta.census_fold().moment_time();

    fixture.cell.logs().set_time(90_000);
    let Census::At(CensusAt { cut, as_of, contents: CensusContents::Exact(aggregate), .. }) =
        fixture.ask(CensusAsk::default(), &fixture.inventory).await.unwrap() else { panic!("expected exact census totals") };
    assert_eq!(live_docs(&aggregate), 2);
    assert!(cut.version >= second.basis.version());
    assert_eq!(cut.log_position, None);
    assert_eq!(as_of, moment, "a batch that was granted its time before the census can still follow");

    writer.transact(put(3, 3, "third")).await.unwrap();
    assert!(writer.applied_head().await.unwrap().meta.census_fold().moment_time() >= as_of);
    let parked = fixture.park(&writer).await;
    assert_docs(fixture.ask(CensusAsk::default(), &fixture.inventory).await.unwrap(), &parked, 3);
}

#[tokio::test]
async fn an_awake_census_is_final_only_once_a_mark_reaches_the_moment_asked_for() {
    struct Home(Arc<rtdb_writer::WriterHandle>);

    #[async_trait::async_trait]
    impl crate::head_access::IdleBeacon for Home {
        async fn request(&self, _: DatabaseId, through: Version) -> Result<Option<rtdb_writer::writer::IdleMark>> {
            self.0.advance_idle_owner_time(Version(0), through).await
        }
    }

    let fixture = Fixture::new().await;
    let writer = Arc::new(fixture.cell.writer(fixture.log.database(), 1).await);
    let written = writer.transact(put(1, 1, "the last one of the period")).await.unwrap();
    let final_at = Timestamp(1_000_000);
    let ask = CensusAsk { expected: None, final_at: Some(final_at) };
    fixture.cell.logs().set_time(60_000_000);
    tokio::time::sleep(Duration::from_secs(1)).await;

    let Census::NotFinal { cut, as_of, .. } = fixture.ask(ask, &fixture.inventory).await.unwrap()
        else { panic!("no writer was reached") };
    assert!(as_of < final_at && cut.version >= written.basis.version());

    let reached = FootprintInventory::new(fixture.cell.storage().clone()).with_idle_beacon(Arc::new(Home(Arc::clone(&writer))));
    let Census::At(CensusAt { as_of, contents: CensusContents::Exact(aggregate), .. }) = fixture.ask(ask, &reached).await.unwrap()
        else { panic!("the mark lies past the period") };
    assert!(as_of >= final_at);
    assert_eq!(live_docs(&aggregate), 1);
    writer.transact(put(2, 2, "the next period")).await.unwrap();
    assert!(writer.applied_head().await.unwrap().meta.census_fold().moment_time() >= as_of);
}

#[tokio::test]
async fn an_awake_census_waits_for_the_writer_to_commit_an_inherited_erase() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::ForkCut};

    let fixture = Fixture::new().await;
    let parent = fixture.log.database();
    let child = Uuid::from_u128(46);
    let parent_writer = fixture.cell.writer(parent, 1).await;
    parent_writer.transact(put(1, 1, "kept")).await.unwrap();
    parent_writer.transact(put(2, 2, "erased after the fork")).await.unwrap();
    let (at, root) = parent_writer.retained_root(None).await.unwrap();
    fixture.cell.logs().bear_fork(child, parent, at, root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();
    let child_writer = fixture.cell.writer(child, 1).await;
    fixture.cell.pass_writes();
    parent_writer.transact(request(3, RowEffect::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], permit_digest: None,
    })).await.unwrap();
    fixture.cell.past_lease();

    let census = || fixture.access.logical_census("pool", AdmittedDatabase::unasked(child), CensusAsk::default(), Some(&fixture.inventory));
    assert_eq!(census().await.unwrap_err().code, rtdb_cell_records::errors::MASKS_CHANGED);
    assert!(child_writer.apply_lineage_masks().await.unwrap());
    let Census::At(CensusAt { contents: CensusContents::Exact(aggregate), .. }) = census().await.unwrap().split().0
        else { panic!("expected exact census totals") };
    assert_eq!(live_docs(&aggregate), 1);
}

#[tokio::test]
async fn logical_census_names_the_quarantined_head_and_cut() {
    let fixture = Fixture::new().await;
    let head = fixture.log.head().await.unwrap();
    let quarantine = Standing::default().step(StandingEvent::RecordQuarantine(Quarantine {
        evidence_digest: [1; 32], verified_through: None,
    })).unwrap();
    let head = fixture_standing(&fixture.log, head, &quarantine).await;
    assert!(matches!(fixture.census(head.version).await,
        Census::At(CensusAt { version, cut, register, contents: CensusContents::WriterQuarantined, .. })
            if version == head.version.0 && cut.log_position == Some(head.value.recorded()) && cut.time_micros.is_none()
                && register.version() == 1 && register.digest() == CensusRegister::ungrouped().digest()));
}

#[tokio::test]
async fn logical_census_replaces_a_floor_raise_and_erase_during_sealing_under_the_same_suspension() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(1, 1, "retained")).await.unwrap();
    writer.transact(put(2, 2, "erase during sealing")).await.unwrap();
    fixture.park(&mut writer).await;
    let key = vec![5; 16];
    let (before, fence, scope) = suspension_fixture(&fixture.log, &key).await;
    let observed = fixture.log.observe_head().await.unwrap();

    let raised = fixture.log.raise_restorable_floor(observed, RestorableFloor {
        position: fence.position, time_micros: fence.time_micros,
    }, logkeeper_contract::Lsn(fence.position)).await.unwrap();
    assert_ne!(raised.version, before.version);
    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == raised.version.0 && log_cut(cut) == fence && held.scope == scope && held.retry_key == key));

    let mut writer = fixture.cell.writer(database, 1).await;
    fixture.cell.pass_writes();
    writer.transact(request(3, RowEffect::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], permit_digest: None,
    })).await.unwrap();
    let after = fixture.park(&mut writer).await;
    let after_cut = recorded_cut(&fixture.log.observe_head().await.unwrap());
    let after = verify_fixture_erases(&fixture.log, after, after_cut.position).await;

    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == after.version.0 && log_cut(cut) == after_cut && held.scope == scope && held.retry_key == key));
    assert_docs(fixture.census(after.version).await, &after, 1);
}

#[tokio::test]
async fn logical_census_compares_register_revisions_separately_from_retired_writer_epochs() {
    let fixture = Fixture::new().await;
    let head = fixture.log.head().await.unwrap();
    let next_revision = head.version.0 + 1;
    let standing = Standing::Live { service: Service::Serving { retired_through: next_revision, resumed: None }, quarantine: None, retired_move: None, unbound: false };
    let head = fixture_standing(&fixture.log, head, &standing).await;
    assert_eq!(next_revision, head.version.0);
    assert_docs(fixture.census(head.version).await, &head, 0);
    assert!(matches!(fixture.census(HeadVersion(next_revision - 1)).await,
        Census::HeadChanged(CensusHead { version, held: None, .. }) if version == next_revision));
}

#[tokio::test]
async fn logical_census_refuses_an_ended_head_even_while_the_head_carries_suspension() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(1, 1, "dropped while suspended")).await.unwrap();
    fixture.park(&mut writer).await;
    let (before, _, _) = suspension_fixture(&fixture.log, &[5; 16]).await;
    fixture.log.seal_terminal_at(before.version, Next::End(Ending::Terminal {
        expected_end: Lsn(before.value.recorded().0), memo: bytes::Bytes::new(),
    }), bytes::Bytes::from(serde_json::json!({"predecessor": before.version.0}).to_string())).await.unwrap();

    let ended = fixture.access.logical_census("pool", AdmittedDatabase::unasked(database), CensusAsk::of_head(before.version.0), Some(&fixture.inventory)).await.unwrap_err();
    assert_eq!(ended.code.name, rtdb_value::error::GONE);
    assert_eq!(ended.context.get("cause").and_then(|cause| cause.as_str()), Some("ended"));
}

#[tokio::test]
async fn logical_census_preserves_suspension_identity_totals_and_census_register_across_a_pool_move() {
    use std::time::Duration;

    use logkeeper::LogConfig;
    use logkeeper_contract::{CellId, NodeId, Scope};
    use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::{ColdImage, ColdRoot, put_birth_root}};
    use rtdb_value::census::{CensusGroup, CensusRegister};
    use rtdb_log::keeper::{LogTier, Placement};
    use crate::{databases::WriterDatabases, residency::Residency};
    use crate::lifecycle::{acts::LifecycleActs, node_heads::NodeHeads, pool_heads::PoolHeads, seats::{Seats, SeatsParts}};
    use crate::seat::SeatKind;
    use rtdb_cell_records::{feed_keys::BirthFeedKeys, name::DatabaseName, records::LifecycleOutcome};

    struct MovePools(BTreeMap<Pool, PoolLog>);
    #[async_trait::async_trait]
    impl PoolLogs for MovePools {
        async fn of(&self, pool: &Pool) -> Result<PoolLog> { Ok(self.0[pool].clone()) }
    }

    struct TestDatabases {
        opener: rtdb_writer::DatabaseOpener,
        collection: Arc<crate::erasure_bridge::DomainCollection>,
        jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    }
    impl TestDatabases {
        fn of(cell: &crate::test_support::hosted_cell::HostedCell) -> Self {
            Self { opener: cell.storage().clone(), collection: Arc::clone(cell.collection()), jobs: Arc::clone(cell.logs().jobs()) }
        }
    }
    #[async_trait::async_trait]
    impl WriterDatabases for TestDatabases {
        async fn writer_database(&self, db: rtdb_value::coord::DatabaseId) -> Result<rtdb_writer::WriterHandle> {
            self.opener.writer_database(db.uuid()).await
        }
        async fn reader_database(&self, db: rtdb_value::coord::DatabaseId) -> Result<rtdb_writer::WriterHandle> {
            self.opener.reader_database(db.uuid()).await
        }
        fn opener(&self) -> &rtdb_writer::DatabaseOpener { &self.opener }
        fn collection(&self) -> &crate::erasure_bridge::DomainCollection { &self.collection }
        fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
        fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { None }
    }


    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let objects = Arc::clone(cell.store());
    let registers = DueStore::in_memory();
    let (from, to) = (Pool::new("pool"), Pool::new("destination"));
    let cell_id = CellId::new("cell").unwrap();
    let scope_of = |pool: &Pool| Scope { cell: cell_id.clone(), pool: logkeeper_testkit::test_pool(pool.as_str()) };
    let raw = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
    let open = |pool: &Pool| {
        let scope = scope_of(pool);
        let tier = LogTier::new(
            rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), cell_id.clone(), scope.pool.clone()), Placement::Static(keepers.members())),
            raw.clone(), cell_id.clone(), scope.pool.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), cell.storage().parent_roots(),
            rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let handle = tier.log().unwrap();
        let log = PoolLog::new(handle.clone(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope).with_scoped_heads(tier.scoped_heads());
        (handle, log)
    };
    let (_, from_log) = open(&from);
    let (_, to_log) = open(&to);
    let logs = Arc::new(MovePools(BTreeMap::from([(from.clone(), from_log.clone()), (to.clone(), to_log.clone())])));
    let databases: Arc<dyn WriterDatabases> = Arc::new(TestDatabases::of(&cell));
    let lifecycle = |pool: &Pool| {
        let residency = Arc::new(Residency::new(8, 4));
        let own = logs.0[pool].clone();
        let seats = Arc::new(Seats::new(SeatsParts {
            cell: Cell::new("cell"),
            pool: pool.clone(),
            node: rtdb_store::register::NodeId::new("node"),
            me: [1; 32],
            own: own.clone(),
            databases: Arc::clone(&databases),
            registers: registers.clone(),
            residency: Arc::clone(&residency),
        }));
        let heads = PoolHeads::new(Cell::new("cell"), pool.clone(), own, logs.clone(), registers.control_records());
        let node_heads = Arc::new(NodeHeads::new(
            heads, seats.clone(), logs.clone(), rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
        ));
        let reporter = rtdb_cell_due::due_runner::CellDueReporter::new(registers.clone(), rtdb_store::register::Cell::new("cell"), pool.clone(), "node");
        (Arc::new(LifecycleActs::new(
            Cell::new("cell"),
            pool.clone(),
            residency,
            registers.control_records(),
            reporter,
            node_heads,
            rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
        )), seats)
    };
    let ((source, source_seats), (destination, _)) = (lifecycle(&from), lifecycle(&to));
    let access = HeadAccess::new(registers.clone(), logs, None, Cell::new("cell"));
    let inventory = FootprintInventory::new(cell.storage().clone());

    let register = CensusRegister::new(2, vec![
        CensusGroup { name: "alpha".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"a".to_vec()) },
        CensusGroup { name: "beta".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"b".to_vec()) },
    ]).unwrap();

    let db = Db(Uuid::from_u128(43));
    let (from_db, to_db) = (from_log.database(db.0), to_log.database(db.0));
    let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register.clone(), rtdb_history::lineage::DatabaseClass::Data, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    put_birth_root(objects.as_ref(), db.0, &birth, None).await.unwrap();
    from_db.create(birth.root).await.unwrap();

    source.wake(db, crate::lifecycle::acts::WakeBasis::Ordinary, SeatKind::Serving).await.unwrap();
    let seat = source_seats.held(db).unwrap();
    seat.writer().transact(put(1, 1, "first")).await.unwrap();
    seat.writer().transact(put(2, 2, "second")).await.unwrap();
    drop(seat);

    let epoch = from_db.observe_head().await.unwrap().writer_epoch.0;
    let first = SuspensionId { database_id: db.0, writer_epoch: epoch, retry_key: vec![4; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let LifecycleOutcome::Suspended { cut, .. } = source.suspend(db, first).await.unwrap()
        else { panic!("expected a suspension"); };
    assert!(source_seats.held(db).is_none());
    assert_eq!(source.wake(db, crate::lifecycle::acts::WakeBasis::Ordinary, SeatKind::Serving).await.unwrap_err().code.name, rtdb_value::error::SUSPENDED);
    let expected = cut.told();
    let resume_order = rtdb_cell_records::standing::ResumeOrder {
        key: rtdb_cell_records::standing::ReceiptKey { issued_at_millis: 1, principal: "fixture".into(), key: "resume".into() },
        fingerprint: [2; 32], retry_key: vec![1; 16],
    };
    registers.control_records().begin_receipt(&from, &resume_order.key, &rtdb_cell_records::records::ReceiptRecord {
        request_fingerprint: resume_order.fingerprint, planned: None, fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
        outcome: None, issued_at_millis: 1,
    }).await.unwrap().unwrap();
    assert!(matches!(source.resume(db, &rtdb_cell_records::standing::ResumeTarget {
        writer_epoch: epoch, retry_key: vec![4; 16], by: rtdb_cell_records::standing::SuspensionParty::caller("owner"),
    }, expected, resume_order).await.unwrap(), LifecycleOutcome::Resumed { .. }));


    let epoch = from_db.observe_head().await.unwrap().writer_epoch.0;
    let retry_key = vec![5; 16];
    let identity = SuspensionId { database_id: db.0, writer_epoch: epoch, retry_key: retry_key.clone(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let LifecycleOutcome::Suspended { cut, .. } = source.suspend(db, identity).await.unwrap()
        else { panic!("expected a second suspension"); };
    let parked = from_db.head().await.unwrap();
    let fence = cut.told();
    let scope = ScopeRef { database_id: db, writer_epoch: epoch };
    assert_eq!(parked.version.0, cut.head_version);

    let before = access.logical_census(from.as_str(), AdmittedDatabase::unasked(db.0), CensusAsk::of_head(parked.version.0), Some(&inventory)).await.unwrap().split().0;
    let Census::At(CensusAt { as_of: before_as_of, contents: CensusContents::Exact(ref before_aggregate), .. }) = before
        else { panic!("expected the parked census") };
    let before_aggregate = before_aggregate.clone();
    let before_totals = assert_docs(before, &parked, 2);

    use rtdb_cell_records::records::{MoveAdmission, MoveAuthority, MoveReservation, Relocation, RouteGeneration};
    let records = registers.control_records();
    let cell_name = Cell::new("cell");
    let order = Relocation::Balance(Uuid::from_u128(45));
    records.create_named(&cell_name, db, &rtdb_cell_records::records::NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    records.bind_name(&Cell::new("cell"), &from, "orders", db, rtdb_cell_records::records::RouteClaim::Claim).await.unwrap();
    let MoveReservation::Selected(stamp) = records.reserve_route_move(
        &cell_name, &from, &to, db, RouteGeneration::FIRST, &order, MoveAdmission::Order { name: None },
    ).await.unwrap() else { panic!("expected a selected move") };
    let authority = MoveAuthority::Route(stamp);
    assert!(matches!(source.move_out(db, to.clone(), &authority).await.unwrap(), LifecycleOutcome::Moved { to_pool, .. } if to_pool == to));
    let in_flight = access.logical_census(from.as_str(), AdmittedDatabase::unasked(db.0), CensusAsk::of_head(parked.version.0), Some(&inventory)).await.unwrap_err();
    assert_eq!(in_flight.code, rtdb_log::errors::MOVING);
    assert_eq!(in_flight.context.get("move-id").and_then(|value| value.as_str()), Some(stamp.destination().to_string().as_str()));
    assert_eq!(source.wake(db, crate::lifecycle::acts::WakeBasis::Ordinary, SeatKind::Erasure).await.unwrap_err().code, rtdb_log::errors::MOVING);
    assert_eq!(access.serving_epoch(from.as_str(), AdmittedDatabase::unasked(db.0)).await.err().unwrap().code, rtdb_log::errors::MOVING);
    assert_eq!(access.read(from.as_str(), AdmittedDatabase::unasked(db.0), None, None).await.err().unwrap().code, rtdb_log::errors::MOVING);

    assert!(matches!(destination.adopt(db, Some(&DatabaseName::parse("orders").unwrap()), from.clone(), &authority).await.unwrap(), LifecycleOutcome::Moved { .. }));
    assert_eq!(destination.wake(db, crate::lifecycle::acts::WakeBasis::Ordinary, SeatKind::Serving).await.unwrap_err().code, rtdb_log::errors::MOVING);
    assert_eq!(records.publish_route_move(&cell_name, &from, db, &order).await.unwrap(), Some(stamp));
    source.mark_moved(db, Some(&DatabaseName::parse("orders").unwrap()), to.clone(), &authority).await.unwrap();
    let route = records.read_route(&cell_name, db).await.unwrap().unwrap().value;
    let moved = access.logical_census(from.as_str(), AdmittedDatabase::unasked(db.0), CensusAsk::of_head(parked.version.0), Some(&inventory)).await.unwrap_err();
    assert_eq!(moved.code.name, rtdb_value::error::MOVED);
    assert_eq!(moved.moved_to(), Some((to.as_str(), route.generation.0)), "the stale pool names the route's pool and generation");
    let adopted = to_db.head().await.unwrap();
    assert!(matches!(adopted.value, Head::Cold(..)));
    assert!(adopted.version > parked.version);

    assert_eq!(destination.wake(db, crate::lifecycle::acts::WakeBasis::Ordinary, SeatKind::Serving).await.unwrap_err().code.name, rtdb_value::error::SUSPENDED);
    assert_eq!(to_db.head().await.unwrap(), adopted);

    assert!(matches!(
        access.logical_census(to.as_str(), AdmittedDatabase::unasked(db.0), CensusAsk::of_head(parked.version.0), Some(&inventory)).await.unwrap().split().0,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == adopted.version.0 && log_cut(cut) == fence && held.scope == scope && held.retry_key == retry_key
    ));
    let after = access.logical_census(to.as_str(), AdmittedDatabase::unasked(db.0), CensusAsk::of_head(adopted.version.0), Some(&inventory)).await.unwrap().split().0;
    let Census::At(CensusAt { as_of: after_as_of, contents: CensusContents::Exact(ref after_aggregate), .. }) = after
        else { panic!("expected the adopted census") };
    assert!(after_as_of >= before_as_of);
    assert_eq!(registers.control_records().read_census_fence(&Cell::new("cell"), db).await.unwrap(), Some(after_as_of.0));
    assert_eq!(after_aggregate, &before_aggregate);
    assert_eq!(assert_docs(after, &adopted, 2), before_totals);

    let reader = cell.storage().recorded_reader_at_head(to_db, adopted).await.unwrap();
    assert_eq!(reader.applied_head().await.unwrap().meta.census_register(), &register);

    let empty_db = Db(Uuid::from_u128(44));
    let (empty_from_db, empty_to_db) = (from_log.database(empty_db.0), to_log.database(empty_db.0));
    let empty_birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register.clone(), rtdb_history::lineage::DatabaseClass::Data, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    put_birth_root(objects.as_ref(), empty_db.0, &empty_birth, None).await.unwrap();
    empty_from_db.create(empty_birth.root).await.unwrap();
    let (empty_parked, _, empty_scope) = suspension_fixture(&empty_from_db, &[6; 16]).await;
    records.publish_unnamed_route(&cell_name, &from, empty_db).await.unwrap();
    let MoveReservation::Selected(stamp) = records.reserve_route_move(
        &cell_name, &from, &to, empty_db, RouteGeneration::FIRST, &order, MoveAdmission::Order { name: None },
    ).await.unwrap() else { panic!("expected a selected move") };
    let authority = MoveAuthority::Route(stamp);
    assert!(matches!(source.move_out(empty_db, to.clone(), &authority).await.unwrap(), LifecycleOutcome::Moved { to_pool, .. } if to_pool == to));
    assert!(matches!(destination.adopt(empty_db, None, from.clone(), &authority).await.unwrap(), LifecycleOutcome::Moved { .. }));
    assert_eq!(records.publish_route_move(&cell_name, &from, empty_db, &order).await.unwrap(), Some(stamp));
    source.mark_moved(empty_db, None, to.clone(), &authority).await.unwrap();
    let empty_adopted = empty_to_db.head().await.unwrap();
    assert!(matches!(
        ColdImage::of_cold_head(&empty_adopted.value).unwrap().decode().unwrap(),
        ColdRoot::Empty { census, .. } if census == register
    ));
    assert!(matches!(
        access.logical_census(to.as_str(), AdmittedDatabase::unasked(empty_db.0), CensusAsk::of_head(empty_parked.version.0), Some(&inventory)).await.unwrap().split().0,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == empty_adopted.version.0 && log_cut(cut) == TerminalCut { position: 0, time_micros: None }
                && held.scope == empty_scope && held.retry_key == vec![6; 16]
    ));
}

#[tokio::test]
async fn parent_erase_masking_a_suspended_child_advances_version_and_census_gives_head_changed_with_same_identity() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::ForkCut};
    use rtdb_cell_records::records::WriterAdmission;

    let fixture = Fixture::new().await;
    let parent = fixture.log.database();
    let child = Uuid::from_u128(45);

    let mut parent_writer = fixture.cell.writer(parent, 1).await;
    parent_writer.transact(put(1, 1, "kept")).await.unwrap();
    parent_writer.transact(put(2, 2, "erased after fork")).await.unwrap();
    let (at, root) = parent_writer.retained_root(None).await.unwrap();
    fixture.cell.logs().bear_fork(child, parent, at, root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();

    let mut child_writer = fixture.cell.writer(child, 1).await;
    fixture.park(&mut child_writer).await;
    drop(child_writer);

    let child_log = fixture.log.pool().database(child);
    let retry_key = vec![7; 16];
    let (before, fence, scope) = suspension_fixture(&child_log, &retry_key).await;

    assert_docs(
        fixture.access.logical_census("pool", AdmittedDatabase::unasked(child), CensusAsk::of_head(before.version.0), Some(&fixture.inventory)).await.unwrap().split().0,
        &before, 2,
    );
    let mut reader = fixture.cell.storage().recorded_reader_at_head(child_log.clone(), before.clone()).await.unwrap();
    assert!(!reader.pending_lineage_masks().await.unwrap(), "no ancestor erase mask is pending before the parent erases");
    drop(reader);

    fixture.cell.pass_writes();
    parent_writer.transact(request(3, RowEffect::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], permit_digest: None,
    })).await.unwrap();
    fixture.cell.past_lease();

    let stale = fixture.access.logical_census("pool", AdmittedDatabase::unasked(child), CensusAsk::of_head(before.version.0), Some(&fixture.inventory)).await.unwrap_err();
    assert_eq!(stale.code.name, "rtdb.census/masks-changed",
        "census at the old version must never silently return erased totals before the child head advances");

    let mut child_writer = fixture.cell.writer_with_grant(
        child,
        1,
        rtdb_writer::SeatGrant::from_admission(WriterAdmission::Suspended {
            scope, retired_through: 0, fence: Some(rtdb_value::coord::SuspensionFence {
                at: rtdb_value::coord::Lsn(fence.position), version: rtdb_value::coord::Version(fence.position), time_micros: fence.time_micros,
            }),
        }),
    ).await;
    assert_eq!(
        child_writer.transact(put(4, 3, "blocked while suspended")).await.unwrap_err().code.name,
        rtdb_value::error::SUSPENDED,
    );
    assert!(child_writer.apply_lineage_masks().await.unwrap(),
        "the mask-advance path commits the inherited erase mask as an ordered erase effect");
    let after = fixture.park(&mut child_writer).await;
    drop(child_writer);

    let observed_after = child_log.observe_head().await.unwrap();
    let after_cut = recorded_cut(&observed_after);
    assert!(after.version > before.version, "parent erase masking a suspended child must advance the child head version");
    assert!(after_cut.position > fence.position);
    let after = verify_fixture_erases(&child_log, after, after_cut.position).await;

    let changed = fixture.access.logical_census("pool", AdmittedDatabase::unasked(child), CensusAsk::of_head(before.version.0), Some(&fixture.inventory)).await.unwrap().split().0;
    assert!(matches!(
        changed,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == after.version.0 && log_cut(cut) == after_cut && held.scope == scope && held.retry_key == retry_key
    ), "census at the old version must give HeadChanged with the exact same suspension identity");

    assert_docs(
        fixture.access.logical_census("pool", AdmittedDatabase::unasked(child), CensusAsk::of_head(after.version.0), Some(&fixture.inventory)).await.unwrap().split().0,
        &after, 1,
    );
    let mut reader = fixture.cell.storage().recorded_reader_at_head(child_log, after).await.unwrap();
    assert!(!reader.pending_lineage_masks().await.unwrap(), "no further advance is owed once recorded");
}

#[tokio::test]
async fn logical_census_fences_the_first_batch_after_a_wake_and_after_a_resume() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let shared_logs = fixture.cell.logs().with_storage(
        fixture.cell.storage().reattached(|ports| {
            ports.row_deadline_store = Some(fixture.access.registers.deadlines().clone());
            ports.census_fence_reader = Some(Arc::new(fixture.access.registers.control_records()));
        }),
    );

    // 1. Initial write at keeper time 10_000 and park.
    shared_logs.set_time(10_000);
    let mut writer = shared_logs.writer(database, 1).await.unwrap();
    writer.transact(put(1, 1, "initial")).await.unwrap();
    let parked = fixture.park(&mut writer).await;
    drop(writer);

    // 2. Parked LogicalCensus at keeper time 50_000 issues as_of = 50_000 and advances the durable read fence without waking.
    shared_logs.set_time(50_000);
    let Census::At(CensusAt { as_of, contents: CensusContents::Exact(_), .. }) = fixture.census(parked.version).await
        else { panic!("expected exact parked census") };
    assert_eq!(as_of, Timestamp(50_000));
    assert_eq!(fixture.log.head().await.unwrap(), parked, "LogicalCensus must not wake a parked database");

    // 3. Keepers that lost their media witness 20_000; wake and write: the first batch after wake must be timed
    // >= 50_000.
    shared_logs.replace_keepers(20_000);
    let mut writer = shared_logs.writer(database, 1).await.unwrap();
    writer.transact(put(2, 2, "after wake")).await.unwrap();
    assert!(writer.applied_head().await.unwrap().meta.census_fold().moment_time() >= as_of,
        "first batch after wake must be timed at or after issued as_of");
    fixture.park(&mut writer).await;
    drop(writer);
    let (before_suspend, _, scope) = suspension_fixture(&fixture.log, &[5; 16]).await;

    shared_logs.set_time(90_000);
    let Census::At(CensusAt { as_of: suspended_as_of, contents: CensusContents::Exact(_), .. }) = fixture.census(before_suspend.version).await
        else { panic!("expected exact suspended census") };
    assert_eq!(suspended_as_of, Timestamp(90_000));

    // 5. Resume from suspension with keepers that lost their media witnessing 30_000: first batch after Resume must be
    // timed >= 90_000.
    shared_logs.replace_keepers(30_000);
    let mut writer = shared_logs.writer(database, 1).await.unwrap();
    let resumed_head = fixture.log.head().await.unwrap();
    let serving = Standing::Live { service: Service::Serving { retired_through: scope.writer_epoch, resumed: None }, quarantine: None, retired_move: None, unbound: false };
    fixture_standing(&fixture.log, resumed_head, &serving).await;

    writer.transact(put(3, 3, "after resume")).await.unwrap();
    assert!(writer.applied_head().await.unwrap().meta.census_fold().moment_time() >= suspended_as_of,
        "first batch after Resume must be timed at or after issued as_of");
}

/// Where a census of a parked head stands still beside the write of its fence.
#[derive(Clone, Copy, PartialEq, Eq)]
enum HeldAt { BeforeTheWrite, AfterTheWrite }

/// A register store that holds the first write of a census fence until it is told to go on.
struct HeldFence {
    inner: Arc<dyn rtdb_blob::BlobStore>,
    at: HeldAt,
    reached: tokio::sync::Notify,
    go: tokio::sync::Notify,
}

impl HeldFence {
    async fn hold(&self) {
        self.reached.notify_one();
        self.go.notified().await;
    }
}

#[async_trait::async_trait]
impl rtdb_blob::BlobStore for HeldFence {
    fn namespace(&self) -> &rtdb_blob::NamespaceId { self.inner.namespace() }
    async fn create(&self, key: &rtdb_blob::ObjectKey, bytes: bytes::Bytes) -> rtdb_blob::error::Result<rtdb_blob::CreateOutcome> {
        let fence = key.to_string().contains("census-fence");
        if fence && self.at == HeldAt::BeforeTheWrite { self.hold().await; }
        let created = self.inner.create(key, bytes).await;
        if fence && self.at == HeldAt::AfterTheWrite { self.hold().await; }
        created
    }
    async fn replace(&self, key: &rtdb_blob::ObjectKey, tag: &rtdb_blob::Tag, bytes: bytes::Bytes) -> rtdb_blob::error::Result<rtdb_blob::ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
    async fn delete_tagged(&self, key: &rtdb_blob::ObjectKey, tag: &rtdb_blob::Tag) -> rtdb_blob::error::Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
    async fn read(&self, key: &rtdb_blob::ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &rtdb_blob::ReadContext) -> rtdb_blob::error::Result<bytes::Bytes> { self.inner.read(key, range, ctx).await }
    async fn head(&self, key: &rtdb_blob::ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_blob::error::Result<rtdb_blob::BlobMeta> { self.inner.head(key, ctx).await }
    async fn get_tagged(&self, key: &rtdb_blob::ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_blob::error::Result<Option<(bytes::Bytes, rtdb_blob::Tag)>> { self.inner.get_tagged(key, ctx).await }
    async fn list_page(
        &self, prefix: Option<&rtdb_blob::ObjectKey>, continuation: Option<&rtdb_blob::ListContinuation>, limit: usize, ctx: &rtdb_blob::ReadContext,
    ) -> rtdb_blob::error::Result<rtdb_blob::ListPage> { self.inner.list_page(prefix, continuation, limit, ctx).await }
    async fn stage(&self, key: &rtdb_blob::ObjectKey, payload: rtdb_blob::StagePayload) -> rtdb_blob::error::Result<rtdb_blob::UploadToken> { self.inner.stage(key, payload).await }
    async fn complete(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::error::Result<rtdb_blob::CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::error::Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
    async fn completed(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::error::Result<Option<rtdb_blob::BlobMeta>> { self.inner.completed(token).await }
    fn certifies_tagged_absence(&self) -> bool { self.inner.certifies_tagged_absence() }
}

/// A census of a head parked at 10_000 reads the time 50_000. While it is held `at`, keepers that witness only 20_000 give the
/// database a new writer, which commits one row. The answer of the census, and the census moment of that row.
async fn census_overtaken_by_a_wake(at: HeldAt) -> (Census, Timestamp) {
    let mut held = None;
    let (opened, _) = rtdb_blob::memory::MemoryBlobStore::new("ns-census-fence")
        .open_decorated(&rtdb_blob::StorageRoot::root(), |inner| {
            let fence = Arc::new(HeldFence { inner, at, reached: tokio::sync::Notify::new(), go: tokio::sync::Notify::new() });
            held = Some(Arc::clone(&fence));
            fence
        }).unwrap();
    let held = held.unwrap();
    let fixture = Fixture::over(DueStore::new(opened.registers)).await;
    let database = fixture.log.database();
    let shared_logs = fixture.cell.logs().with_storage(fixture.cell.storage().reattached(|ports| {
        ports.census_fence_reader = Some(Arc::new(fixture.access.registers.control_records()));
    }));
    shared_logs.set_time(10_000);
    let writer = shared_logs.writer(database, 1).await.unwrap();
    writer.transact(put(1, 1, "before the park")).await.unwrap();
    fixture.park(&writer).await;
    drop(writer);

    shared_logs.set_time(50_000);
    let wake = async {
        held.reached.notified().await;
        shared_logs.replace_keepers(20_000);
        let writer = shared_logs.writer(database, 1).await.unwrap();
        writer.transact(put(2, 2, "after the wake")).await.unwrap();
        let moment = writer.applied_head().await.unwrap().meta.census_fold().moment_time();
        held.go.notify_one();
        (writer, moment)
    };
    let (census, (_writer, moment)) = tokio::join!(fixture.ask(CensusAsk::default(), &fixture.inventory), wake);
    (census.unwrap(), moment)
}

#[tokio::test]
async fn a_census_whose_fence_a_writer_did_not_read_answers_nothing_from_the_parked_head() {
    let (census, moment) = census_overtaken_by_a_wake(HeldAt::BeforeTheWrite).await;
    assert!(moment < Timestamp(50_000), "no fence was there when the writer opened");
    let Census::At(CensusAt { as_of, contents: CensusContents::Exact(aggregate), .. }) = census else { panic!("expected exact totals") };
    assert_eq!(live_docs(&aggregate), 2, "the totals are those of the log and hold the new row");
    assert!(as_of <= moment);
}

#[tokio::test]
async fn a_writer_that_opens_after_the_fence_is_durable_holds_it_before_the_census_answers() {
    let (census, moment) = census_overtaken_by_a_wake(HeldAt::AfterTheWrite).await;
    assert!(moment >= Timestamp(50_000), "the writer read the fence, whatever its keepers witness");
    let Census::At(CensusAt { as_of, contents: CensusContents::Exact(aggregate), .. }) = census else { panic!("expected exact totals") };
    assert_eq!(live_docs(&aggregate), 2);
    assert!(as_of <= moment);
}

/// A writer that is about to read the fence is already named by the head, so a census at that instant reads the log.
#[tokio::test]
async fn a_census_while_a_writer_reads_the_fence_writes_none() {
    struct CensusFirst {
        access: HeadAccess,
        inventory: FootprintInventory,
        log: DatabaseLog,
        answered: std::sync::Mutex<Option<Timestamp>>,
    }

    #[async_trait::async_trait]
    impl rtdb_writer::CensusFenceReader for CensusFirst {
        async fn read(&self, cell: &Cell, db: Db) -> Result<Option<i64>> {
            assert!(matches!(self.log.head().await.unwrap().value, Head::Hot { .. }), "the head names the writer");
            let census = self.access.logical_census("pool", AdmittedDatabase::unasked(db.0), CensusAsk::default(), Some(&self.inventory))
                .await?.split().0;
            let Census::At(CensusAt { as_of, .. }) = census else { panic!("expected totals") };
            *self.answered.lock().unwrap() = Some(as_of);
            self.access.registers.control_records().read_census_fence(cell, db).await
        }
    }

    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    fixture.cell.logs().set_time(10_000);
    let writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(1, 1, "before the park")).await.unwrap();
    fixture.park(&writer).await;
    drop(writer);

    let first = Arc::new(CensusFirst {
        access: HeadAccess::new(fixture.access.registers.clone(), Arc::new(TestPool(fixture.log.pool())), None, Cell::new("cell")),
        inventory: FootprintInventory::new(fixture.cell.storage().clone()),
        log: fixture.log.clone(),
        answered: std::sync::Mutex::new(None),
    });
    let shared_logs = fixture.cell.logs().with_storage(fixture.cell.storage().reattached(|ports| {
        ports.census_fence_reader = Some(Arc::clone(&first) as Arc<dyn rtdb_writer::CensusFenceReader>);
    }));
    shared_logs.set_time(50_000);
    let writer = shared_logs.writer(database, 1).await.unwrap();
    let as_of = first.answered.lock().unwrap().take().expect("the opening writer read the fence");
    assert_eq!(fixture.access.registers.control_records().read_census_fence(&Cell::new("cell"), Db(database)).await.unwrap(), None);
    writer.transact(put(2, 2, "after the wake")).await.unwrap();
    assert!(writer.applied_head().await.unwrap().meta.census_fold().moment_time() >= as_of);
}
