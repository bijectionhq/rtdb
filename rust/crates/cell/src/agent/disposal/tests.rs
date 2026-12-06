use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::placed_roots::ColdImage;
use rtdb_store::{Condition, ObjectStore};
use rtdb_store::directory::registers::{deadline::{DeadlineCommand, DeadlineDecision, DeadlineEdit, DeadlineReceipt}, masking_mark::MaskingMark, named::{ForkDisposition, ForkName, NamedRecord}, parked_seal::ParkedSeal, quarantine::{QuarantineRecord, QuarantineStatus}, suspension::SuspensionRegisters, terminal::TerminalRegisters};
use rtdb_testkit::{TestHostClock, log_cell::LogCell, memory_store::MemoryStore, placed::TestCell};
use rtdb_format::source::{CredentialRef, SourceBinding};
use rtdb_unit_store::crypt::lineage;
use rtdb_writer::{DomainStorage, MultiDatabase};
use uuid::Uuid;

use super::*;
use crate::registers::{due::DueMarker, name::{NameRecord, NameRegisters}, retry::{RetryId, RetryRecord, RetryTimer}, route::{RouteRegisters, Tier}};

struct TestDatabases(DomainStorage);

#[async_trait::async_trait]
impl WriterDatabases for TestDatabases {
    async fn writer_database(&self, db: LineageDbId) -> Result<MultiDatabase> { self.0.writer_database(db.0).await }
    async fn reader_database(&self, db: LineageDbId) -> Result<MultiDatabase> { self.0.reader_database(db.0).await }
    async fn newest_root(&self, db: LineageDbId) -> Result<Option<ColdImage>> { self.0.newest_root(db.0).await }
    fn storage(&self) -> &DomainStorage { &self.0 }
}

async fn keys(store: &MemoryStore) -> BTreeSet<String> {
    store.list(None).await.unwrap().into_iter().map(|object| object.key.to_string()).collect()
}

#[tokio::test]
async fn disposal_drains_each_database_register_after_the_last_reader_releases() {
    let cell_fixture = TestCell::new(Arc::new(|| Timestamp(0)));
    let scope = LogCell::scope();
    let cell = Cell::new(scope.cell.as_str());
    let pool = Pool::new(scope.pool.as_str());
    let former = Pool::new("former");
    let store = Arc::new(MemoryStore::default());
    let registers = Registers::new(store.clone());
    let shared = registers.shared();
    let objects = shared.objects();
    let fixture_logs = cell_fixture.logs();
    let log = PoolLog::new(Arc::new(fixture_logs.handle(1)), fixture_logs.verifier(), None, scope);
    let storage = cell_fixture.storage().clone().with_reclaim_registers(shared.clone());
    let domain = storage.domain().as_str().to_owned();
    let db = Db(Uuid::from_u128(1));
    let child = Uuid::from_u128(2);
    let neighbour = Db(Uuid::from_u128(3));
    let name = "orders";
    let operation = Uuid::from_u128(4);
    let retry = RetryTimer { pool: pool.clone(), at: 20, id: RetryId::new("user", &[1]) };
    let current_route = RouteRegisters::route_key(&cell, name).unwrap();
    let former_name = NameRegisters::name_key(&former, name).unwrap();
    let local_name = NameRegisters::name_key(&pool, name).unwrap();
    let retry_key = retry.id.record_key(&pool).unwrap();
    let quarantine = QuarantineRecord { genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending };
    let source = SourceBinding {
        owner: *db.0.as_bytes(), kind: "kafka".into(), settings: Vec::new(), credential: CredentialRef::new("source").unwrap(),
        rewound: false, bound_at: 1, snapshot_until: None,
    };
    let receipt = DeadlineReceipt {
        command: DeadlineCommand { role: "expiry".into(), token: operation, edit: DeadlineEdit::Set(50) },
        decision: DeadlineDecision::Accepted, expires_at: 20,
    };

    cell_fixture.create(db.0).await;
    lineage::open_edge(storage.store().as_ref(), db.0, child, 0, None).await.unwrap();
    registers.routes().claim(&cell, name, &pool, Tier::Standard, Some(db), true).await.unwrap();
    shared.named_records().create_named(&cell, db, &NamedRecord::new(name)).await.unwrap();
    shared.masking_marks().advance_masking_mark(&domain, db, MaskingMark { erase: Some(1), revocation: None }).await.unwrap();
    shared.parked_seals().keep_parked_seal(&cell, db, &ParkedSeal::Exact { writer_epoch: 1, sealed: vec![1] }).await.unwrap();
    shared.quarantines().record(&cell, db, &quarantine).await.unwrap();
    shared.quarantines().record(&cell, neighbour, &quarantine).await.unwrap();
    shared.deadlines().record_receipt(&cell, db, &receipt).await.unwrap();
    for key in [SuspensionRegisters::suspension_key(&cell, db), TerminalRegisters::terminal_seal_key(&cell, db), TerminalRegisters::terminal_key(&cell, db)] {
        objects.put_if(&key.unwrap(), vec![1_u8], Condition::Absent).await.unwrap();
    }
    for location in [&former, &pool] {
        registers.index_name(&cell, db, location, name).await.unwrap();
        registers.names().put_name(location, name, None, &NameRecord::bound(db)).await.unwrap();
        shared.deadlines().swap(location, db, None, &Default::default()).await.unwrap();
        shared.source_watches().subscribe(location, "source", &source, db, 1, 0).await.unwrap();
        shared.named_records().put_fork_disposition(location, db, None, &ForkDisposition::Attached {
            binding: ForkName { name: name.into(), principals: BTreeSet::from(["user".into()]) }, writer_epoch: 1,
        }).await.unwrap();
        let marker = DueMarker::of_db(location.clone(), 50, DueKind::Source, db);
        registers.timers().arm(&marker, "node").await.unwrap();
    }
    let old_name = registers.names().name(&former, name).await.unwrap().unwrap();
    registers.names().put_name(&former, name, Some(&old_name), &NameRecord::Moved { db, pool: pool.clone() }).await.unwrap();
    registers.timers().arm(&retry.marker(), "node").await.unwrap();
    registers.retries().put_retry(&pool, &retry.id, None, &RetryRecord {
        request: "create".into(), planned: Some(db), outcome: None, expires_at: retry.at, fork: None,
    }).await.unwrap();

    let drop = DropRecord { unreadable_by_micros: 10, origin: Default::default() };
    shared.drops().record_drop(&pool, db, &drop).await.unwrap();
    fixture_logs.log().lock().unwrap().set_time(crate::timers::drop_deadline_retained_through(&drop) + 60_000_000);
    let ended = fixture_logs.end(db.0).await.unwrap();
    let runner = DisposalRunner::new(&TestHostClock, cell.clone(), pool.clone(), registers.clone(), log.clone(), Arc::new(TestDatabases(storage.clone())));
    assert!(runner.dispose_until(ended).await.unwrap().is_some());
    let mut before = keys(&store).await;
    assert!(before.contains(&current_route));
    let retire = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    assert!(!registers.timers().armed(&retire).await.unwrap());
    assert_eq!(before, keys(&store).await);

    lineage::close_edge(storage.store().as_ref(), db.0, child).await.unwrap();
    let observed = registers.retries().retry(&pool, &retry.id).await.unwrap();
    assert!(registers.retries().expire_retry(&retry, observed).await.unwrap());
    registers.timers().clear(&retry.marker()).await.unwrap();
    assert_eq!(runner.dispose_until(ended).await.unwrap(), None);
    before.extend(keys(&store).await);
    let restarted = Registers::new(store.clone());
    let work = restarted.timers().due(&pool, &retire.prefix(), 0, 10).await.unwrap().pop().unwrap();
    assert_eq!(work.marker, retire);
    restarted.fire_register_disposal(&cell, &pool, &retire.key()).await.unwrap();
    restarted.timers().settle(&work).await.unwrap();
    let after = keys(&store).await;
    assert!(shared.quarantines().quarantine(&cell, neighbour).await.unwrap().is_some());
    assert!(matches!(log.database(db.0).head().await.unwrap().value, Head::End { .. }));

    let db = db.to_string();
    let catalog = include_str!("../../registers.rs").lines()
        .filter_map(|line| line.strip_prefix("//! | `").and_then(|line| line.split_once('`')).map(|(key, _)| key));
    for layout in catalog {
        let pattern = match layout {
            "route/<cell>/v2/<hh>/<name>" => current_route.as_str(),
            "name/<pool>/v2/<hh>/<name>" => {
                assert!(before.contains(&former_name) && !after.contains(&former_name));
                local_name.as_str()
            }
            "retry/<pool>/v4/<hh>/<principal>/<key>" => retry_key.as_str(),
            "due/<pool>/queue/<shard>/<at>/<kind>/<id>/<generation>" => {
                assert!(before.iter().any(|key| key.starts_with("due/") && key.contains("/queue/") && key.contains(&db)));
                assert!(!after.iter().any(|key| key.starts_with("due/") && key.contains("/queue/") && (key.contains(&db) || key.contains(&retry.marker().id))));
                continue;
            }
            "due/<pool>/by-db/<id>" => {
                assert!(before.iter().any(|key| key.starts_with("due/") && key.contains("/by-db/") && key.contains(&db)));
                assert!(!after.iter().any(|key| key.starts_with("due/") && key.contains("/by-db/") && (key.contains(&db) || key.contains(&retry.marker().id))));
                continue;
            }
            "name-bindings/<cell>/<db>/<pool>/<name>"
            | "deadline/<pool>/slots/<db>" | "deadline-receipt/<cell>/<db>/<operation>"
            | "source-watch/<pool>/waiting/<source>/<generation>/<cursor>/<db>/<epoch>"
            | "source-watch/<pool>/by-db/<db>/<source>/<generation>/<cursor>/<epoch>"
            | "dropped/<pool>/<db>" | "named/<cell>/<db>" | "fork-disposition/<pool>/<db>"
            | "parked-seal/<cell>/<db>" | "suspension/<cell>/<db>" | "quarantine/<cell>/<db>"
            | "terminal/<cell>/<db>" | "terminal-seal/<cell>/<db>" | "masking-mark/<domain>/<db>"
            | "placed-reclaim/<domain>/<db>" => {
                let kind = layout.split_once('/').unwrap().0;
                let subject = |key: &String| key.split('/').next() == Some(kind) && key.split('/').any(|part| part == db);
                assert!(before.iter().any(subject), "fixture did not produce {layout}");
                assert!(!after.iter().any(subject), "disposal left {layout}");
                continue;
            }
            "headfeed/<pool>/<range>/<seq>" | "headfeed-state/<pool>/<range>" | "headfeed-current/<pool>/<root>/<key>-<db>"
            | "headfeed-pending/<pool>/v2/<point>/<id>" | "headfeed-summary/<pool>/current/<root>"
            | "headfeed-summary/<pool>/pending/<range>/<seq>" | "headfeed-summary/<pool>/merge/<range>/<seq>"
            | "membership/<pool>/snapshot" | "member/<pool>/<ring>/<node>" | "alias/<pool>/<kind>/<id>"
            | "domain/<pool>/domain" | "due/<pool>/shards" | "due/<pool>/summary/<shard>" | "grant-roots/<pool>/current"
            | "source-watch/<pool>/index/<shard>" | "source-watch/<pool>/observed/<source>"
            | "fork-retry-watermark/<pool>/through" => continue,
            unknown => panic!("classify register layout {unknown} for disposal"),
        };
        assert!(before.contains(pattern), "fixture did not produce {layout}");
        assert!(!after.contains(pattern), "disposal left {layout}");
    }
}
