use std::{
    sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
    time::Duration,
};

use rtdb_stream_journal::{
    BoxFuture, Genesis, Identity, Page, Result as JournalResult, StreamId, StreamJournal,
    reference::MemoryJournal, testing::{self, Call, Fault, FaultJournal},
};
use rtdb_crypt::LocalKms;
use rtdb_store::MemoryStore;
use rtdb_tx::transact::{Cell, Op, Outcome, Row, Window};
use rtdb_types::{EntityId, StructFields, TableRef, Value};

use super::*;

mod protected_replay;

const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
const LEASE: i64 = 100;
const DRIFT: i64 = 5;
const NODE_1_IDENTITY: Identity = Identity::from_static("urn:rtdb:test:1");
const NODE_2_IDENTITY: Identity = Identity::from_static("urn:rtdb:test:2");
const SIGNED_PRINCIPALS: [&str; 3] = [
    "urn:logkeeper:client:rtdb-db-1",
    "urn:logkeeper:client:rtdb-db-2",
    "urn:logkeeper:client:rtdb-db-3",
];

async fn signed_keepers() -> (testing::Cluster, StreamId) {
    let keepers = testing::Cluster::start(testing::Options::new(SIGNED_PRINCIPALS)).await.unwrap();
    let journal = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap();
    let stream = journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    (keepers, stream)
}

struct Cluster {
    time: Arc<AtomicI64>,
    kms: Arc<LocalKms>,
    store: Arc<MemoryStore>,
    limits: Limits,
}

impl Cluster {
    fn new() -> Self {
        let time = Arc::new(AtomicI64::new(10));
        let kms = Arc::new(LocalKms::new({
            let time = Arc::clone(&time);
            move || time.load(Ordering::SeqCst)
        }));
        Self {
            time,
            kms,
            store: Arc::new(MemoryStore::default()),
            limits: Limits { unannounced_bytes: 64 << 20, l0_files_per_table: 64 },
        }
    }

    fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    fn at(&self, now: i64) {
        assert!(self.time.fetch_max(now, Ordering::SeqCst) <= now);
    }

    fn node(&self, n: u8, journal: Arc<dyn Journal>) -> MultiDatabase {
        self.node_for(DATABASE, n, journal)
    }

    fn node_for(&self, database: Uuid, n: u8, journal: Arc<dyn Journal>) -> MultiDatabase {
        let genesis = crate::fixture_genesis(database);
        self.node_on(database, genesis.stream_id(), n, journal)
            .with_stream_genesis(genesis).unwrap()
    }

    fn signed_node(&self, keepers: &testing::Cluster, stream: StreamId, n: u8) -> MultiDatabase {
        let journal = Arc::new(StreamJournal::for_cluster(keepers, SIGNED_PRINCIPALS[usize::from(n - 1)]).unwrap());
        self.node_on(DATABASE, stream, n, journal.clone()).with_history_journal(journal)
    }

    fn node_on(&self, database: Uuid, stream: StreamId, n: u8, journal: Arc<dyn Journal>) -> MultiDatabase {
        let time = Arc::clone(&self.time);
        MultiDatabase::new(
            options(database, stream, n, self.limits, self.store.clone()),
            journal,
            self.store.clone(),
            self.kms.clone(),
            Arc::new(move || Timestamp(time.load(Ordering::SeqCst))),
        )
        .unwrap()
    }
}

fn ip(n: u8) -> IpAddr {
    IpAddr::from([192, 0, 2, n])
}

fn live(n: u8) -> BTreeSet<IpAddr> {
    BTreeSet::from([ip(n)])
}


/// Every live batch is older than a zero `max_age`, so each policy flush cuts.
fn options(database: Uuid, stream: StreamId, n: u8, limits: Limits, store: Arc<dyn ObjectStore>) -> MultiOptions {
    MultiOptions {
        database,
        stream,
        node: ip(n),
        lease_micros: LEASE,
        drift_micros: DRIFT,
        limits,
        fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits::default(),
        flush_max_age: Duration::ZERO,
        cache_bytes: 1 << 20,
        memory: rtdb_types::MemoryBudget::new(64 << 20),
        buffers: Arc::new(rtdb_storage::cache::BufferPool::new(store, 1 << 20)),
    }
}

async fn writer_on(cluster: &Cluster, journal: &MemoryJournal) -> MultiDatabase {
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    assert!(matches!(writer.tick(&live(1)).await.unwrap(), Role::Writer(_)));
    writer
}

#[test]
fn an_ephemeral_key_vault_cannot_enable_multi_row_custody() {
    let journal = MemoryJournal::default();
    let database = Cluster::new().node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    assert!(!database.write_features().contains(&rtdb_tx::transact::ROW_CUSTODY));
    assert_eq!(database.with_row_custody().err().unwrap().code, "rtdb/row-custody");
}

#[tokio::test]
async fn a_batch_over_the_unannounced_budget_is_refused_with_no_journal_record() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new().with_limits(Limits { unannounced_bytes: 1, l0_files_per_table: 64 });
    let mut writer = writer_on(&cluster, &journal).await;
    let before = writer.stream.head().await.unwrap();

    let refused = writer.transact(&put(1, 1, "too big")).await.unwrap_err();
    assert_eq!(refused.category, AnomalyCategory::Busy);
    assert_eq!(refused.code, "rtdb/overloaded-unannounced-bytes");
    assert_eq!(refused.overload_cause(), Some(rtdb_types::OverloadCause::UnannouncedBytes));
    assert_eq!(writer.stream.head().await.unwrap(), before);
    assert!(writer.tx_status(&[1; 16]).await.is_err(), "a refused batch leaves no receipt");
}

#[tokio::test]
async fn a_read_answers_while_the_unannounced_budget_is_full() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = writer_on(&cluster, &journal).await;
    let written = writer.transact(&put(1, 1, "kept")).await.unwrap();
    let room = cluster.limits.unannounced_bytes - writer.unannounced.unannounced();
    let _full = writer.unannounced.admit(room, 0).unwrap();

    assert_eq!(writer.tx_status(&[1; 16]).await.unwrap().basis, written.basis);
    assert_eq!(writer.unannounced.unannounced(), cluster.limits.unannounced_bytes);
}

#[tokio::test]
async fn a_derived_publication_over_a_trie_not_live_is_refused_with_no_journal_record() {
    use rtdb_format::{derived_publication, log::proto::{ArtefactRecord, publication}};
    use rtdb_index::catalog::Decision;
    use rtdb_types::kernel::{Incarnation, ObjectName, Pos};

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = writer_on(&cluster, &journal).await;
    writer.transact(&put(1, 1, "flushed")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let before = writer.stream.head().await.unwrap();

    let gone = ObjectName { incarnation: Incarnation([3; 32]), seq: 7 };
    let file = publication::DerivedFile {
        object: Some(publication::PhysicalObject {
            name: Some(ObjectName { incarnation: Incarnation([3; 32]), seq: 40 }.into()), sha256: Some(vec![9; 32]), length: Some(16), version: None,
        }),
        metadata: Some(ArtefactRecord { kind: Some("spatial".into()), definition_id: Some("geo".into()), definition_version: Some(1), ..Default::default() }),
    };
    let base = Pos(writer.head().cut().basis.position());
    let record = derived_publication(&table(), base, vec![(gone, vec![file])]).unwrap();

    assert_eq!(writer.publish_derived(record).await.unwrap(), Decision::InputNotLive(gone));
    assert_eq!(writer.stream.head().await.unwrap(), before);
}

#[tokio::test]
async fn a_parking_database_refuses_new_batches_with_no_journal_record() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = writer_on(&cluster, &journal).await;
    let before = writer.stream.head().await.unwrap();
    writer.parking = true;
    assert_eq!(writer.transact(&put(1, 1, "late")).await.unwrap_err().code, "rtdb/parking");
    assert_eq!(writer.stream.head().await.unwrap(), before);
}

#[tokio::test]
async fn a_flush_cut_announces_the_live_rows_and_a_fresh_residence_opens_from_its_root() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = writer_on(&cluster, &journal).await;
    writer.transact(&put(1, 1, "first")).await.unwrap();
    let last = writer.transact(&put(2, 2, "second")).await.unwrap();

    let announced = writer.flush().await.unwrap().expect("live rows are due");
    assert!(writer.head().live().last_writes().is_empty(), "read-back absorbed the flushed rows");
    assert_eq!(writer.flush().await.unwrap(), None, "nothing is left to cut");

    let mut reader = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    let through = reader.open_from_root().await.unwrap();
    assert_eq!(through.0, last.basis.position());
    assert_eq!(reader.head().cut().basis, last.basis);
    assert!(reader.state().root.as_ref().is_some_and(|root| root.at == announced));
}

#[tokio::test]
async fn rows_after_the_root_replay_from_the_log_into_the_live_index() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = writer_on(&cluster, &journal).await;
    writer.transact(&put(1, 1, "flushed")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let tail = writer.transact(&put(2, 2, "tail")).await.unwrap();

    let mut reader = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    reader.open_from_root().await.unwrap();
    let head = reader.head();
    assert_eq!(head.cut().basis, tail.basis);
    assert_eq!(head.live().last_writes().len(), 1, "only the tail batch is live");
}

#[tokio::test]
async fn successive_cuts_trim_the_journal_to_two_recovery_roots() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = writer_on(&cluster, &journal).await;
    writer.transact(&put(1, 1, "a")).await.unwrap();
    let first = writer.flush().await.unwrap().unwrap();
    assert_eq!(writer.retained_floor(), Some(Lsn(1)), "one root keeps the whole journal");
    writer.transact(&put(2, 2, "b")).await.unwrap();
    let second = writer.flush().await.unwrap().unwrap();
    assert_eq!(writer.retained_floor(), Some(next(first).unwrap()));
    assert!(writer.state().records.iter().any(|record| matches!(record, Record::Lease { .. })),
        "a trim keeps a lease record for the next open");

    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(follower.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(follower.head().cut(), writer.head().cut());
    assert!(follower.state().root.as_ref().is_some_and(|root| root.at == second));
}

#[tokio::test]
async fn a_held_position_stops_the_trim_at_the_hold() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = writer_on(&cluster, &journal).await;
    writer.hold_journal([7; 16], Lsn(1), None).await.unwrap();
    for key in 1..=3 {
        writer.transact(&put(key, i64::from(key), "held")).await.unwrap();
        writer.flush().await.unwrap().unwrap();
    }
    assert_eq!(writer.retained_floor(), Some(Lsn(1)));
}

#[tokio::test]
async fn park_leaves_no_live_rows_and_announces_the_same_through_twice() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = writer_on(&cluster, &journal).await;
    let last = writer.transact(&put(1, 1, "parked")).await.unwrap();

    let parked = writer.park().await.unwrap();
    assert_eq!(parked.through.0, last.basis.position());
    assert!(writer.head().live().last_writes().is_empty());
    let (previous, newest) = writer.state().announces.clone().unwrap();
    assert_eq!(previous.unwrap().announce.through, newest.announce.through);
    assert_eq!(Pos(newest.at.0), parked.announce_at);
    assert_ne!(newest.announce.chain, [0; 32], "the announced chain links the journal frames");
    assert_eq!(newest.root, parked.root);
    assert!(!writer.parking, "admission reopens once parking returns");

    let mut woken = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(woken.open_from_root().await.unwrap(), parked.through);
    assert!(woken.head().live().last_writes().is_empty());
}

#[tokio::test]
async fn a_selected_node_opened_after_a_trim_waits_for_the_retained_lease() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = writer_on(&cluster, &journal).await;
    for key in 1..=2 {
        writer.transact(&put(key, i64::from(key), "row")).await.unwrap();
        writer.flush().await.unwrap().unwrap();
    }
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Follower);
    cluster.at(LEASE * 3);
    assert!(matches!(successor.tick(&live(2)).await.unwrap(), Role::Writer(_)));
    assert_eq!(successor.head().cut(), writer.head().cut());
}

/// An assignment an operator can repoint, as a directory would.
struct Repointed(std::sync::Mutex<Option<IpAddr>>);

impl crate::WriterAssignment for Repointed {
    fn preferred(&self, _: uuid::Uuid) -> Option<IpAddr> {
        *self.0.lock().unwrap()
    }
}

#[tokio::test]
async fn an_assignment_change_releases_the_writer_and_the_new_holder_seals_without_waiting() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut first = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut second = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    first.create().await.unwrap();
    let assignment = Repointed(std::sync::Mutex::new(Some(ip(1))));

    let Role::Writer(old) = first.tick(&assignment).await.unwrap() else { panic!("assigned node writes") };
    assert_eq!(second.tick(&assignment).await.unwrap(), Role::Follower);
    first.transact(&put(1, 1, "before")).await.unwrap();

    // The directory moves the deployment. The clock does not advance, so the
    // old lease is live: only `WriterRelease` lets the new holder seal.
    *assignment.0.lock().unwrap() = Some(ip(2));
    assert_eq!(second.tick(&assignment).await.unwrap(), Role::Follower);
    assert_eq!(first.tick(&assignment).await.unwrap(), Role::Follower);
    assert_eq!(first.transact(&put(2, 2, "denied")).await.unwrap_err().code, "rtdb/no-writer");
    let Role::Writer(new) = second.tick(&assignment).await.unwrap() else { panic!("new holder seals") };
    assert!(new > old, "the writer epoch is the sealed journal epoch");
    second.transact(&put(3, 3, "after")).await.unwrap();

    // Parked: no node is assigned, and the holder releases.
    *assignment.0.lock().unwrap() = None;
    assert_eq!(second.tick(&assignment).await.unwrap(), Role::Follower);
}

fn table() -> TableRef {
    TableRef::new("public", "docs")
}

fn request(key: u8, op: Op) -> Transact {
    Transact {
        custody_request_digest: None,
        request_memory: None,
        key: vec![key; 16],
        require: vec![],
        window: Window::default(),
        guards: vec![],
        ops: vec![op],
        otherwise: vec![],
        requires: vec![],
    }
}

fn put(key: u8, id: i64, text: &str) -> Transact {
    request(
        key,
        Op::Put {
            table: table(),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                custody_group: None,
                protected_columns: Vec::new(),
                custody_payload: None,
                cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8(text.into())))]),
            }],
            if_absent: false,
        },
    )
}

