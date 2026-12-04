use std::collections::BTreeMap;
use std::time::Duration;

use logkeeper::{Condition, KeeperSet, Log, LogConfig, MemoryRegisters, RegisterError, RegisterStore, Tag, head_key};
use logkeeper_contract::{
    BoxFuture, CellId, DbRef, EMPTY_CHAIN, Ending, FetchedRoot, Head, IdentityVerifier, Lsn, Next, NodeId, PoolId, Record, Refusal,
    RootBasis, RootFetch, Scope, SegmentRef, Writer as _, chain_base, root_digest,
};
use logkeeper_testkit::{CountingPort, CountingRegisters, MemoryKeepers, MemorySegmentKeys};
use rtdb_adapter_server::protocol::seal_evidence::{decode, verify};
use rtdb_session::auth::{AuthConfig, Authenticator, GrantedAccess, HttpRequest, HttpResponse, HttpTransport, Method, MethodRule, PasswordHash, SystemClock};
use rtdb_columnar::MemoryBudget;
use rtdb_store::directory::registers::{name::NameRecord, named::NamedRecord, route::{RouteRecord, Tier}};
use rtdb_store::directory::{FileStore, Pool};
use rtdb_adapter_server::AdapterHeadsRoute;
use rtdb_log::{PoolLog, SeatWriter, scoped_head::{CutCodec, FrameTime, RecordedCut, ScopedHeadRegisters}};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_types::writer_seal::WriterSeal;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::*;

const Q: Duration = Duration::from_millis(1000);

fn cell_id() -> CellId { CellId::new("cell").unwrap() }

fn pool_id() -> PoolId { PoolId::new("pool").unwrap() }

fn address(db: Db) -> DbRef { rtdb_types::log_address::db_ref(&Scope { cell: cell_id(), pool: pool_id() }, db.0) }

struct OneLog {
    log: Arc<Log>,
    scoped_heads: Arc<ScopedHeadRegisters>,
    verifier: Arc<dyn IdentityVerifier>,
}

impl Logs for OneLog {
    fn of(&self, _: &Pool) -> Result<PoolLog> {
        Ok(PoolLog::new(Arc::clone(&self.log), Arc::clone(&self.verifier), None, Scope { cell: cell_id(), pool: pool_id() })
            .with_scoped_heads(Arc::clone(&self.scoped_heads)))
    }
}

struct ChangingRegisters {
    inner: MemoryRegisters,
    after_get: std::sync::Mutex<Option<Bytes>>,
}

impl RegisterStore for ChangingRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            let observed = self.inner.get(key).await?;
            let next = self.after_get.lock().unwrap().take();
            if let Some(next) = next {
                let (_, tag) = observed.as_ref().unwrap();
                self.inner.put(key, next, Condition::Matches(tag.clone())).await?;
            }
            Ok(observed)
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        self.inner.put(key, bytes, condition)
    }
}

fn frame(bytes: &[u8]) -> Result<([u8; 32], FrameTime)> {
    let time = <[u8; 8]>::try_from(bytes).ok().map_or(FrameTime::Control, |bytes| FrameTime::Batch(i64::from_be_bytes(bytes)));
    Ok((Sha256::digest(bytes).into(), time))
}

struct NoHttp;

#[async_trait::async_trait]
impl HttpTransport for NoHttp {
    async fn request(&self, _: HttpRequest) -> Result<HttpResponse> { Err(Anomaly::fault("test/http", "Unexpected HTTP request")) }
}

/// A principal that may read the databases named in `grants` and no others.
async fn reader(grants: &[&str]) -> Arc<Principal> {
    let auth = Authenticator::open(AuthConfig::UserList {
        users: [("reader".into(), PasswordHash::bcrypt("secret").unwrap())].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("reader".into(), grants.iter().map(|name| (name.to_string(), GrantedAccess::Read)).collect())].into(),
    }, MemoryBudget::new(1 << 20), Arc::new(SystemClock), Arc::new(NoHttp)).await.unwrap();
    auth.authenticate_trusted("reader").unwrap()
}

/// A pool's log over counting keepers and a counting head register, and the directory's registers beside it.
struct Fixture {
    keepers: Arc<CountingPort>,
    head_registers: Arc<CountingRegisters>,
    log: Arc<Log>,
    changing: Arc<ChangingRegisters>,
    registers: Registers,
    heads: Arc<NodeHeads>,
    memory: MemoryKeepers,
    segment_keys: Arc<MemorySegmentKeys>,
    scoped_heads: Arc<ScopedHeadRegisters>,
    roots: Arc<WatchRoots>,
    archive: Arc<MemoryStore>,
}

#[derive(Default)]
struct WatchRoots(std::sync::Mutex<Vec<FetchedRoot>>);

impl RootFetch for WatchRoots {
    fn fetch_root(&self, db: &DbRef, digest: &[u8; 32]) -> Option<FetchedRoot> {
        self.0.lock().unwrap().iter().find(|root| root.db == *db && root_digest(&root.bytes) == *digest).cloned()
    }
}

impl Fixture {
    fn new() -> Self {
        let memory = MemoryKeepers::new(3, 3, u64::try_from(Q.as_millis()).unwrap()).in_cell(cell_id()).unwrap();
        let keepers = CountingPort::new(memory.port([1; 32], NodeId(1), cell_id(), pool_id()));
        let changing = Arc::new(ChangingRegisters { inner: MemoryRegisters::new(), after_get: Default::default() });
        let head_registers = CountingRegisters::new(changing.clone());
        let scoped_heads = Arc::new(ScopedHeadRegisters::new(head_registers.clone()));
        let segment_keys = Arc::new(MemorySegmentKeys::new());
        let roots = Arc::new(WatchRoots::default());
        let log = Arc::new(Log::new(
            keepers.clone(), scoped_heads.clone(), segment_keys.clone(), KeeperSet::new(memory.members()),
            cell_id(), pool_id(), LogConfig::new(Q), memory.identities(), roots.clone(),
        ).unwrap());
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        scoped_heads.bind_log(&log, CutCodec { frame, root_time: |_| None });
        let logs = Arc::new(OneLog { log: Arc::clone(&log), scoped_heads: scoped_heads.clone(), verifier: memory.identities() });
        let heads = NodeHeads::new(registers.clone(), logs, Cell::new("cell"));
        let archive = Arc::new(MemoryStore::default());
        heads.attach_pool_watch(Pool::new("pool"), "domain", archive.clone());
        Self { keepers, head_registers, log, changing, registers, heads, memory, segment_keys, scoped_heads, roots, archive }
    }

    /// A database bound to `name` in the pool, born parked.
    async fn create(&self, name: &str, n: u128) -> Db {
        let (cell, pool, db) = (Cell::new("cell"), Pool::new("pool"), Db(Uuid::from_u128(n)));
        self.registers.named_records().put_named(&cell, db, None, &NamedRecord::new(name)).await.unwrap();
        self.registers.routes().put_route(&cell, name, None, &RouteRecord::new(pool.clone(), Tier::default())).await.unwrap();
        self.registers.names().put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
        self.log.create(&address(db), Bytes::from_static(b"root")).await.unwrap();
        db
    }

    /// The keeper calls and head register calls since the last take, by kind.
    fn take(&self) -> (BTreeMap<&'static str, usize>, BTreeMap<&'static str, usize>) {
        (self.keepers.counts.take(), self.head_registers.counts.take())
    }

    async fn read(&self, principal: Arc<Principal>, queries: &[proto::HeadQuery]) -> Vec<proto::HeadEvidence> {
        HeadsRoute(Arc::clone(&self.heads)).bind(principal, None).heads(queries.to_vec()).await.unwrap()
    }

    fn other_log(&self) -> Log {
        Log::new(
            self.memory.port([2; 32], NodeId(2), cell_id(), pool_id()), self.scoped_heads.clone(),
            self.segment_keys.clone(), KeeperSet::new(self.memory.members()),
            cell_id(), pool_id(), LogConfig::new(Q), self.memory.identities(), self.roots.clone(),
        ).unwrap()
    }

    async fn watch(&self, principal: &Arc<Principal>, cursors: Vec<proto::PoolWatchCursor>) -> proto::PoolWatchPage {
        HeadsRoute(self.heads.clone()).bind(principal.clone(), None)
            .pool_watch(proto::PoolWatchRequest { pool: "pool".into(), after_name: None, cursors, deadline_shards: Vec::new() })
            .await.unwrap()
    }

    async fn archive(&self, db: Db, segment: &SegmentRef, through: u64) {
        use rtdb_keys::storage::seal_archive::{Archive, SegmentRange};
        let first = segment.genesis.base.0;
        let seals = self.log.seals_after(segment, Lsn(first - 1), 32).await.unwrap();
        let frames = vec![0; (through - first + 1) as usize * 32];
        let bytes = rtdb_types::seal_pack::encode(&segment.genesis, &seals, &frames).unwrap();
        let range = SegmentRange { first, last: through, segment: segment.id.0 };
        Archive::new(self.archive.as_ref(), "domain", db.0).keep(self.archive.as_ref(), range, bytes).await.unwrap();
    }

    async fn archive_floor(&self, db: Db, first: u64) {
        rtdb_keys::storage::root_registry::register_roots(self.archive.as_ref(), db.0, 1, [], None, Vec::new(), first)
            .await.unwrap();
    }

}

#[tokio::test]
async fn a_crash_after_recording_the_restore_releases_only_the_saved_successor_on_retry() {
    use logkeeper::{Condition, RegisterError, RegisterStore, Tag};
    use logkeeper_contract::{BoxFuture, Refusal};
    use rtdb_fold::placed_roots::{ColdImage, recovery::Won};
    use rtdb_log::{DatabaseLog, scoped_head::decode_head_record};
    use rtdb_store::directory::registers::terminal::TerminalCut;
    use rtdb_testkit::placed::TestCell;
    use rtdb_types::applied_cut::RestoreScopeChange;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Default)]
    struct PausePublication {
        inner: MemoryRegisters,
        refuse: AtomicBool,
    }

    impl RegisterStore for PausePublication {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            self.inner.get(key)
        }

        fn put<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            Box::pin(async move {
                if decode_head_record(&bytes).is_some_and(|head| matches!(head.head, Head::Cold { .. }))
                    && self.refuse.swap(false, Ordering::SeqCst)
                {
                    return Err(RegisterError::Busy);
                }
                self.inner.put(key, bytes, condition).await
            })
        }
    }

    let store = Arc::new(PausePublication::default());
    let registers = Arc::new(ScopedHeadRegisters::new(store.clone()));
    let db = Uuid::from_u128(42);
    let cell = TestCell::new(Arc::new(|| rtdb_types::Timestamp(100)));
    cell.create(db).await;
    let storage = cell.storage();
    let memory = MemoryKeepers::new(3, 3, Q.as_millis() as u64).in_cell(cell_id()).unwrap();
    let scope = Scope { cell: cell_id(), pool: pool_id() };
    let keys = Arc::new(MemorySegmentKeys::new());
    let connect = |node| {
        let log = Arc::new(Log::new(
            memory.port([node; 32], NodeId(u128::from(node)), cell_id(), pool_id()),
            registers.clone(), keys.clone(), KeeperSet::new(memory.members()), cell_id(), pool_id(),
            LogConfig::new(Q), memory.identities(), storage.parent_roots(),
        ).unwrap());
        let limits = rtdb_log::LogLimits { quiet_ms: Q.as_millis() as u64, quota_bytes: 64 << 20, max_record_bytes: 1 << 20, db_log: rtdb_log::LogId(1) };
        PoolLog::new(log, memory.identities(), Some(limits), scope.clone()).with_scoped_heads(registers.clone()).database(db)
    };
    let log: DatabaseLog = connect(1);
    let birth = ColdImage::empty(rtdb_fold::meta::DEFAULT_HISTORY_WINDOW).unwrap();
    let cold = log.heads.create(&log.db, birth.root.clone()).await.unwrap();
    let (hot, writer) = log.heads.seal(&log.db, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let mut database = storage.writer_database(db).await.unwrap();
    database.seat_lifecycle().open_writer(Won {
        log: log.clone(), writer: writer.unwrap(), version: hot.version, root: birth, tail: Vec::new(),
    }).await.unwrap();
    let scope_epoch = database.writes().adapter_writer().await.unwrap().epoch;
    database.writes().adapter_submit(scope_epoch, [1; 32], rtdb_types::adapter::Submit {
        database_id: rtdb_types::adapter::log_database_id(db).0,
        retry_key: vec![1; 16], requested: rtdb_types::Timestamp(100), guards: Vec::new(),
        ops: vec![rtdb_types::adapter::Op::Put {
            key: rtdb_types::adapter::Key { table: rtdb_types::TableRef::new("public", "bytes"), bytes: Bytes::from_static(b"k") },
            value: Bytes::from_static(b"undone"),
        }],
        alternative: None,
    }).await.unwrap();
    let parked = database.seat_lifecycle().park_cold().await.unwrap();
    let predecessor = database.seat_lifecycle().seal_parked(parked).await.unwrap();
    let retry = [7; 32];
    let change = RestoreScopeChange {
        database: db.into_bytes(), retry_digest: retry, kept_database: None,
        predecessor_epoch: predecessor.version.0, successor_epoch: predecessor.version.0 + 1,
        pool: pool_id().as_str().into(), cell: cell_id().as_str().into(), cut_time_micros: None, exact_cut: None,
    };
    let to = TerminalCut { position: 0, time_micros: None };
    store.refuse.store(true, Ordering::SeqCst);
    let mut restorer = storage.reader_database(db).await.unwrap();
    assert!(restorer.forks().restore_cold_cut(&log, to, predecessor.version, change.clone()).await.is_err());
    drop(restorer);
    assert_eq!(log.head_with_epoch().await, Err(Refusal::Busy));
    let (_, prepared) = registers.restore_state(&log.db, retry, change.predecessor_epoch).await.unwrap().unwrap();

    let other = connect(2);
    let mut restarted = storage.reader_database(db).await.unwrap();
    let saved = restarted.fork_history().recorded_restore(retry).await.unwrap().unwrap();
    assert_eq!(saved.restore.at, prepared.value.recorded().0);
    let (published, replayed) = restarted.forks().restore_cold_cut(&other, to, predecessor.version, change.clone()).await.unwrap();
    assert_eq!(replayed, Some(saved.clone()));
    assert_eq!(published, prepared);
    let observed = other.observe_head().await.unwrap();
    assert_eq!((observed.head, observed.writer_epoch), (published, change.successor_epoch));
    assert_eq!(observed.cut, RecordedCut::parked(None, saved.marker.frame_digest));
    let marker = WriterSeal::decode(&saved.marker.sealed).unwrap();
    assert_eq!(marker.genesis.base.0, saved.restore.at);
    assert!(verify(&marker.genesis, &marker.seal.unwrap()).unwrap().holds(Lsn(saved.restore.at)));
}

fn query(db: Db) -> proto::HeadQuery {
    proto::HeadQuery { database_id: Bytes::copy_from_slice(db.0.as_bytes()) }
}

fn watched(page: proto::PoolWatchPage, db: Db) -> Vec<(Lsn, proto::PoolWatchCursor)> {
    let [change] = page.changes.as_slice() else { panic!("expected one changed database: {page:?}") };
    assert_eq!(change.database_id.as_ref(), db.0.as_bytes());
    let Some(proto::pool_watch_change::Outcome::Changed(changed)) = &change.outcome else { panic!("{change:?}") };
    changed.batches.iter().map(|batch| {
        let (genesis, seal) = decode(batch, None).unwrap();
        let last = verify(&genesis, &seal.unwrap()).unwrap().seal.last;
        (last, proto::PoolWatchCursor { database_id: change.database_id.clone(), last: Some(batch.clone()) })
    }).collect()
}

#[tokio::test]
async fn pool_watch_resumes_every_batch_and_does_not_wake_parked_databases() {
    let fixture = Fixture::new();
    let watched_db = fixture.create("orders", 1).await;
    let parked_db = fixture.create("parked", 2).await;
    fixture.create("hidden", 3).await;
    let principal = reader(&["orders", "parked"]).await;
    fixture.take();
    assert!(fixture.watch(&principal, vec![]).await.changes.is_empty());
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 2)])));

    let db = address(watched_db);
    let cold = fixture.log.head(&db).await.unwrap().unwrap();
    let (_, writer) = fixture.log.seal(&db, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    for at in 1..=19 {
        writer.append(Lsn(at), vec![Record::plain(Bytes::from_static(b"entry"))]).await.unwrap();
    }
    fixture.take();

    let first = fixture.watch(&principal, vec![]).await;
    assert_eq!(fixture.watch(&principal, vec![]).await, first);
    let first = watched(first, watched_db);
    assert_eq!(first.iter().map(|(last, _)| last.0).collect::<Vec<_>>(), (1..=16).collect::<Vec<_>>());
    let rest = watched(fixture.watch(&principal, vec![first.last().unwrap().1.clone()]).await, watched_db);
    assert_eq!(rest.iter().map(|(last, _)| last.0).collect::<Vec<_>>(), [17, 18, 19]);
    assert!(fixture.watch(&principal, vec![rest.last().unwrap().1.clone()]).await.changes.is_empty());
    let parked_addr = address(parked_db);
    let parked = fixture.log.head(&parked_addr).await.unwrap().unwrap();
    assert!(matches!(parked.value, Head::Cold { through: Lsn(0), .. }));
    assert_eq!(fixture.take().1.get("put"), None);

    let (_, second) = fixture.log.seal(&parked_addr, parked.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    second.unwrap().append(Lsn(1), vec![Record::plain(Bytes::from_static(b"second database"))]).await.unwrap();
    let second = watched(fixture.watch(&principal, vec![rest.last().unwrap().1.clone()]).await, parked_db);
    assert_eq!(second[0].0, Lsn(1));
}

#[tokio::test]
async fn pool_watch_delivers_unseen_batches_across_roll_and_failover() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let address = address(db);
    let principal = reader(&["orders"]).await;
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (_, writer) = fixture.log.seal(&address, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = SeatWriter::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    let first_segment = writer.segment();
    writer.append(Lsn(1), vec![Record::plain(Bytes::from_static(b"one"))]).await.unwrap();
    let mut cursor = watched(fixture.watch(&principal, vec![]).await, db).pop().unwrap().1;
    writer.append(Lsn(2), vec![Record::plain(Bytes::from_static(b"two"))]).await.unwrap();
    writer.roll(first_segment.id, None).await.unwrap();
    let second_segment = writer.segment();
    writer.append(Lsn(3), vec![Record::plain(Bytes::from_static(b"three"))]).await.unwrap();
    let rolled = fixture.log.head(&address).await.unwrap().unwrap();
    let other = fixture.other_log();
    let (_, writer) = other.seal(&address, rolled.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let third_segment = writer.segment().clone();
    assert_ne!(third_segment.genesis.writer, second_segment.genesis.writer);
    writer.append(Lsn(4), vec![Record::plain(Bytes::from_static(b"four"))]).await.unwrap();
    fixture.take();

    for (last, segment) in [(2, first_segment.id), (3, second_segment.id), (4, third_segment.id)] {
        let page = watched(fixture.watch(&principal, vec![cursor]).await, db);
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].0, Lsn(last));
        cursor = page[0].1.clone();
        assert_eq!(cursor.last.as_ref().unwrap().segment_id.as_ref(), segment.0.to_be_bytes());
    }
    assert!(fixture.watch(&principal, vec![cursor]).await.changes.is_empty());
    assert_eq!(fixture.take().1.get("put"), None);
}

#[tokio::test]
async fn pool_watch_resumes_after_segment_reclamation_park_and_wake() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let address = address(db);
    let principal = reader(&["orders"]).await;
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (_, writer) = fixture.log.seal(&address, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = SeatWriter::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    let first_segment = writer.segment();
    writer.append(Lsn(1), vec![Record::plain(Bytes::from_static(b"one"))]).await.unwrap();
    let first = watched(fixture.watch(&principal, vec![]).await, db).pop().unwrap().1;
    fixture.archive_floor(db, 1).await;
    for at in 2..=4 {
        writer.append(Lsn(at), vec![Record::plain(Bytes::from_static(b"first segment"))]).await.unwrap();
    }
    writer.roll(first_segment.id, None).await.unwrap();
    let second_segment = writer.segment();
    writer.append(Lsn(5), vec![Record::plain(Bytes::from_static(b"five"))]).await.unwrap();
    let last = writer.append(Lsn(6), vec![Record::plain(Bytes::from_static(b"six"))]).await.unwrap();
    fixture.archive(db, &first_segment, 4).await;
    fixture.archive(db, &second_segment, 6).await;
    let compacted = Bytes::from_static(b"compacted@6");
    let checkpoint = writer.checkpoint(Lsn(6), root_digest(&compacted), Lsn(0)).await.unwrap();
    fixture.roots.0.lock().unwrap().push(FetchedRoot {
        bytes: compacted, db: address.clone(), through: Lsn(6), chain: last.chain,
        basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
    });
    fixture.log.drop_segment(&first_segment, &checkpoint).await.unwrap();
    assert_eq!(fixture.log.seal_holding(&first_segment, Lsn(2)).await, Err(Refusal::Punctured));
    let reclaimed = watched(fixture.watch(&principal, vec![first]).await, db);
    assert_eq!(reclaimed.iter().map(|(last, _)| last.0).collect::<Vec<_>>(), [2, 3, 4]);
    let first = reclaimed.last().unwrap().1.clone();

    let hot = fixture.log.head(&address).await.unwrap().unwrap();
    let root = Bytes::from_static(b"root@6");
    let parked = fixture.log.seal(&address, hot.version, Next::Park {
        root: root.clone(), through: Lsn(6), chain: last.chain, last_masking: Lsn(0),
    }).await.unwrap().into_head();
    let checkpoint = parked.value.checkpoint().unwrap();
    fixture.roots.0.lock().unwrap().push(FetchedRoot {
        bytes: root, db: address.clone(), through: Lsn(6), chain: last.chain,
        basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
    });
    fixture.log.drop_segment(&second_segment, checkpoint).await.unwrap();
    assert_eq!(fixture.log.seal_holding(&second_segment, Lsn(5)).await, Err(Refusal::Punctured));
    fixture.take();

    let backlog = watched(fixture.watch(&principal, vec![first]).await, db);
    assert_eq!(backlog.iter().map(|(last, _)| last.0).collect::<Vec<_>>(), [5, 6]);
    let cursor = backlog.last().unwrap().1.clone();
    assert!(fixture.watch(&principal, vec![cursor.clone()]).await.changes.is_empty());
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 2)])));
    assert_eq!(fixture.log.head(&address).await.unwrap().unwrap(), parked);

    let (_, writer) = fixture.log.seal(&address, parked.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    assert!(fixture.watch(&principal, vec![cursor.clone()]).await.changes.is_empty());
    writer.append(Lsn(7), vec![Record::plain(Bytes::from_static(b"after wake"))]).await.unwrap();
    let woke = watched(fixture.watch(&principal, vec![cursor]).await, db);
    assert_eq!(woke.iter().map(|(last, _)| last.0).collect::<Vec<_>>(), [7]);
}

#[tokio::test]
async fn pool_watch_reports_a_retired_cursor_as_a_definite_database_change() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let other = fixture.create("invoices", 2).await;
    let principal = reader(&["orders", "invoices"]).await;
    let orders = address(db);
    let cold = fixture.log.head(&orders).await.unwrap().unwrap();
    let (_, writer) = fixture.log.seal(&orders, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let segment = writer.segment().clone();
    writer.append(Lsn(1), vec![Record::plain(Bytes::from_static(b"one"))]).await.unwrap();
    let cursor = watched(fixture.watch(&principal, vec![]).await, db).pop().unwrap().1;
    let last = writer.append(Lsn(2), vec![Record::plain(Bytes::from_static(b"two"))]).await.unwrap();
    let hot = fixture.log.head(&orders).await.unwrap().unwrap();
    let root = Bytes::from_static(b"root@2");
    let parked = fixture.log.seal(&orders, hot.version, Next::Park {
        root: root.clone(), through: Lsn(2), chain: last.chain, last_masking: Lsn(0),
    }).await.unwrap().into_head();
    let checkpoint = parked.value.checkpoint().unwrap();
    fixture.roots.0.lock().unwrap().push(FetchedRoot {
        bytes: root, db: orders.clone(), through: Lsn(2), chain: last.chain,
        basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
    });
    fixture.log.drop_segment(&segment, checkpoint).await.unwrap();
    let missing = fixture.watch(&principal, vec![cursor.clone()]).await;
    assert!(matches!(&missing.changes.last().unwrap().outcome,
        Some(proto::pool_watch_change::Outcome::Refusal(proto::Refusal { reason: Some(Reason::IncompleteHistory(_)), .. }))));
    fixture.archive_floor(db, 2).await;


    let other_address = address(other);
    let other_head = fixture.log.head(&other_address).await.unwrap().unwrap();
    let (_, other_writer) = fixture.log.seal(&other_address, other_head.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    other_writer.unwrap().append(Lsn(1), vec![Record::plain(Bytes::from_static(b"invoice"))]).await.unwrap();

    let page = fixture.watch(&principal, vec![cursor.clone()]).await;
    assert_eq!(page.changes.len(), 2);
    assert_eq!(page.changes[0].database_id.as_ref(), other.0.as_bytes());
    assert!(matches!(&page.changes[0].outcome, Some(proto::pool_watch_change::Outcome::Changed(_))));
    assert_eq!(page.changes[1], proto::PoolWatchChange {
        database_id: cursor.database_id.clone(),
        name: "orders".into(),
        outcome: Some(proto::pool_watch_change::Outcome::Refusal(proto::Refusal {
            reason: Some(Reason::CutRetired(proto::refusal::CutRetired {
                cut: Some(proto::Cut { database_id: cursor.database_id, position: 1, time_micros: None }),
            })),
            recorded_cut: None,
        })),
    });
    assert_eq!(fixture.log.head(&orders).await.unwrap().unwrap(), parked);
}

#[tokio::test]
async fn serving_scope_reads_only_the_head_register_of_the_authorized_database() {
    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let id = query(db).database_id;
    let before = fixture.log.head(&address(db)).await.unwrap().unwrap();
    fixture.take();

    let route = HeadsRoute(Arc::clone(&fixture.heads));
    let denied = route.bind(reader(&["other"]).await, None).serving_scope(id.clone()).await;
    assert_eq!(denied, Err(Reason::Unauthorized(Empty {})));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::new()));

    let scope = route.bind(reader(&["parked"]).await, None).serving_scope(id.clone()).await.unwrap();
    assert_eq!(scope, proto::ServingScope::placed(
        proto::ScopeRef { database_id: id, writer_epoch: before.version.0 }, "pool", "cell",
    ));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
    let after = fixture.log.head(&address(db)).await.unwrap().unwrap();
    assert_eq!(after.version, before.version);
    assert!(matches!(after.value, Head::Cold { .. }));
}

#[tokio::test]
async fn workload_scope_tracks_a_wake_without_waking_the_parked_database() {
    let fixture = Fixture::new();
    let db = fixture.create("parked", 19).await;
    let id = *db.0.as_bytes();
    let principal = reader(&["parked"]).await;
    let before = fixture.log.head(&address(db)).await.unwrap().unwrap();
    fixture.take();

    let parked = fixture.heads.current(&principal, "parked", id).await.unwrap();
    assert_eq!((parked.pool.as_str(), parked.database_id, parked.writer_epoch), ("pool", id, before.version.0));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
    assert!(matches!(fixture.log.head(&address(db)).await.unwrap().unwrap().value, Head::Cold { .. }));
    assert!(fixture.heads.current(&principal, "other", id).await.is_err());

    let (_, writer) = fixture.log.seal(&address(db), before.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let _writer = writer.expect("the wake installed a writer");
    let awake = fixture.heads.current(&principal, "parked", id).await.unwrap();
    assert!(awake.writer_epoch > parked.writer_epoch);
}

#[tokio::test]
async fn a_heads_read_of_parked_databases_wakes_none() {
    let fixture = Fixture::new();
    let mut queries = Vec::new();
    for n in 1..=3 {
        queries.push(query(fixture.create(&format!("parked{n}"), n).await));
    }
    fixture.take();
    let heads = fixture.read(reader(&["parked1", "parked2", "parked3"]).await, &queries).await;
    let (keepers, registers) = fixture.take();
    assert!(heads.iter().all(|head| matches!(&head.head, Some(Kind::Parked(parked)) if parked.through == 0)), "{heads:?}");
    assert!(keepers.is_empty(), "no keeper is asked, so no segment is made: {keepers:?}");
    assert_eq!(registers.get("put"), None, "no head is sealed");
    assert_eq!(registers.get("get"), Some(&queries.len()), "one head register read per database");
    for query in &queries {
        let db = Db(Uuid::from_slice(&query.database_id).unwrap());
        assert!(matches!(fixture.log.head(&address(db)).await.unwrap().unwrap().value, Head::Cold { .. }), "still parked");
    }
}

#[tokio::test]
async fn heads_refuses_a_retired_head_without_refusing_other_databases() {

    let fixture = Fixture::new();
    let awake = fixture.create("awake", 1).await;
    let cold = fixture.log.head(&address(awake)).await.unwrap().unwrap();
    let (_, writer) = fixture.log.seal(&address(awake), cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.expect("a hot seal");
    writer.append(Lsn(1), vec![Record::plain(Bytes::from_static(b"one"))]).await.unwrap();
    let parked = fixture.create("parked", 2).await;
    let ended = fixture.create("ended", 3).await;
    let cold = fixture.log.head(&address(ended)).await.unwrap().unwrap();
    let terminal = Ending::Terminal { expected_end: Lsn(0), memo: Bytes::from_static(b"memo") };
    fixture.log.seal(&address(ended), cold.version, Next::End(terminal)).await.unwrap();
    let hidden = fixture.create("hidden", 4).await;
    let unknown = Db(Uuid::from_u128(5));

    let queries = [query(awake), query(parked), query(ended), query(hidden), query(unknown)];
    let heads = fixture.read(reader(&["awake", "parked", "ended"]).await, &queries).await;

    let Some(Kind::Awake(head)) = &heads[0].head else { panic!("an awake head: {:?}", heads[0]) };
    let evidence = head.sealed.as_ref().unwrap();
    assert_eq!(evidence.kind(), proto::SealKind::Covering);
    let (genesis, seal) = decode(evidence, None).unwrap();
    assert_eq!(genesis.id(), writer.segment().id);
    assert!(seal.is_none());
    assert_eq!(genesis.predecessor_end(), Lsn(0));
    assert_eq!(heads[0].cut.as_ref().unwrap().position, 0);
    assert!(matches!(&heads[1].head, Some(Kind::Parked(head)) if head.through == 0 && head.chain.as_ref() == EMPTY_CHAIN));
    assert_eq!(heads[2].head, Some(refused(Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: queries[2].database_id.clone(), position: 0, time_micros: None }),
    }))));
    assert!(matches!(&heads[3].head, Some(Kind::Refusal(refusal)) if matches!(refusal.reason, Some(Reason::Unauthorized(_)))), "one database the principal may not read");
    assert!(matches!(&heads[4].head, Some(Kind::Refusal(refusal)) if matches!(refusal.reason, Some(Reason::Gone(_)))), "an id no name binds");
    assert!(heads[..2].iter().all(|head| head.version > 0));
}

#[tokio::test]
async fn heads_uses_one_observation_across_concurrent_head_replacement() {
    let fixture = Fixture::new();
    let db = fixture.create("awake", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(&address, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = SeatWriter::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    let first = 9i64.to_be_bytes();
    writer.append(Lsn(1), vec![Record::plain(Bytes::copy_from_slice(&first))]).await.unwrap();
    writer.roll(writer.segment().id, None).await.unwrap();
    let first_roll = fixture.log.head(&address).await.unwrap().unwrap();
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    writer.append(Lsn(2), vec![Record::plain(Bytes::copy_from_slice(&19i64.to_be_bytes()))]).await.unwrap();
    let replacement = fixture.log.seal(&address, first_roll.version, Next::Hot { checkpoint: None }).await.unwrap().into_head();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put(&key, old, Condition::Matches(tag)).await.unwrap();
    *fixture.changing.after_get.lock().unwrap() = Some(new);
    fixture.take();

    let query = query(db);
    let route = HeadsRoute(fixture.heads.clone());
    let heads = route.bind(reader(&["awake"]).await, Some(hot.version.0)).heads(vec![query.clone()]).await.unwrap();
    let answer = &heads[0];
    assert_eq!(answer.version, first_roll.version.0);
    assert_eq!(answer.scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch, hot.version.0);
    assert_eq!(answer.cut, Some(proto::Cut { database_id: query.database_id, position: 1, time_micros: Some(9) }));
    assert_eq!(answer.frame_digest, Some(Bytes::copy_from_slice(&Sha256::digest(first))));
    let Some(Kind::Awake(awake)) = &answer.head else { panic!("expected an awake answer: {answer:?}") };
    assert_eq!(decode(awake.sealed.as_ref().unwrap(), None).unwrap().0.id(), first_roll.value.segment().unwrap().id);
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
    assert_eq!(fixture.log.head(&address).await.unwrap().unwrap(), replacement);
}

#[tokio::test]
async fn heads_reads_the_retained_exact_parked_seal_after_segment_drop() {
    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(&address, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let segment = writer.segment().clone();
    let bytes = 9i64.to_be_bytes();
    let end = writer.append(Lsn(1), vec![Record::plain(Bytes::copy_from_slice(&bytes))]).await.unwrap();
    let seal = writer.committed_seal(Lsn(1)).unwrap();
    let root = Bytes::from_static(b"root at 1");
    let log = fixture.heads.logs.of(&Pool::new("pool")).unwrap().database(db.0);
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    let parked = log.seal_parked(hot.version, Next::Park { root: root.clone(), through: Lsn(1), chain: end.chain, last_masking: Lsn(0) },
        RecordedCut::parked(Some(9), digest)).await.unwrap();
    let checkpoint = parked.value.checkpoint().unwrap();
    let basis = RootBasis::Checkpoint(Box::new(checkpoint.clone()));
    fixture.roots.0.lock().unwrap().push(FetchedRoot { bytes: root.clone(), db: address, through: Lsn(1), chain: end.chain, basis: basis.clone() });
    let kept = WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) };
    fixture.registers.parked_seals().keep_parked_seal(&Cell::new("cell"), db,
        &rtdb_store::directory::registers::parked_seal::ParkedSeal::Exact {
            writer_epoch: parked.version.0, sealed: kept.bytes().unwrap(),
        }).await.unwrap();
    fixture.log.drop_segment(&segment, checkpoint).await.unwrap();
    fixture.take();

    let heads = fixture.read(reader(&["parked"]).await, &[query(db)]).await;
    assert_eq!(heads[0].version, parked.version.0);
    assert_eq!(heads[0].cut.as_ref().unwrap().time_micros, Some(9));
    assert_eq!(heads[0].frame_digest.as_deref(), Some(digest.as_slice()));
    let Some(Kind::Parked(evidence)) = &heads[0].head else { panic!("expected parked evidence: {heads:?}") };
    assert_eq!(evidence.root, root);
    assert_eq!(RootBasis::decode(&evidence.basis), Some(basis));
    let Some(proto::parked_head::Evidence::Exact(exact)) = &evidence.evidence else { panic!("expected Exact evidence") };
    assert_eq!(exact.kind, i32::from(proto::SealKind::Exact));
    assert_eq!(decode(exact, None).unwrap(), (kept.genesis, kept.seal));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
}

#[tokio::test]
async fn heads_returns_fence_backed_evidence_that_cannot_anchor_a_batch() {
    use rtdb_adapter_server::protocol::seal_evidence::{verify_parked_exact, verify_parked_fence};

    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(&address, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let at = writer.unwrap().append(Lsn(1), vec![Record::plain(Bytes::copy_from_slice(&9i64.to_be_bytes()))]).await.unwrap().end;
    let continuation = fixture.log.seal(&address, hot.version, Next::Hot { checkpoint: None }).await.unwrap().into_head();
    let segment = continuation.value.segment().unwrap();
    let parked = fixture.log.seal(&address, continuation.version, Next::Park {
        root: Bytes::from_static(b"empty checkpoint"), through: at, chain: chain_base(segment.id), last_masking: Lsn(0),
    }).await.unwrap().into_head();
    fixture.take();

    let heads = fixture.read(reader(&["parked"]).await, &[query(db)]).await;
    let Some(Kind::Parked(head)) = &heads[0].head else { panic!("expected a parked head: {heads:?}") };
    assert!(matches!(&head.evidence, Some(proto::parked_head::Evidence::FenceBacked(_))));
    assert_eq!(head.through, at.0);
    let log = fixture.heads.logs.of(&Pool::new("pool")).unwrap().database(db.0);
    let checkpoint = verify_parked_fence(&heads[0], log.verifier.as_ref()).unwrap();
    assert_eq!(Some(&checkpoint), parked.value.checkpoint());
    assert!(verify_parked_exact(&heads[0]).is_err());
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
}

#[tokio::test]
async fn scoped_head_confirmation_checks_the_writer_epoch() {
    let fixture = Fixture::new();
    let db = fixture.create("awake", 1).await;
    let cold = fixture.log.head(&address(db)).await.unwrap().unwrap();
    let (hot, _) = fixture.log.seal(&address(db), cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let epoch = hot.version.0;
    let principal = reader(&["awake"]).await;
    let route = HeadsRoute(Arc::clone(&fixture.heads));
    let refused = route.bind(Arc::clone(&principal), Some(epoch + 1)).heads(vec![query(db)]).await.unwrap();
    assert_eq!(refused[0].head, Some(refused_scope(db, epoch)));
    let matching = route.bind(principal, Some(epoch)).heads(vec![query(db)]).await.unwrap();
    assert!(matches!(matching[0].head, Some(Kind::Awake(_))));
}

#[tokio::test]
async fn serving_scope_survives_an_in_place_roll_and_changes_at_the_next_installation() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let database = address(db);
    let query = query(db);
    let cold = fixture.log.head(&database).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(&database, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = SeatWriter::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    writer.append(Lsn(1), vec![Record::plain(Bytes::from_static(b"before roll"))]).await.unwrap();
    let principal = reader(&["orders"]).await;
    let route = HeadsRoute(Arc::clone(&fixture.heads));
    let before = route.bind(Arc::clone(&principal), None).serving_scope(query.database_id.clone()).await.unwrap();

    let from = writer.segment().id;
    writer.roll(from, None).await.unwrap();
    let rolled = fixture.log.head(&database).await.unwrap().unwrap();
    assert!(rolled.version > hot.version);
    assert_ne!(writer.segment().id, from);
    fixture.take();

    let after = route.bind(Arc::clone(&principal), None).serving_scope(query.database_id.clone()).await.unwrap();
    assert_eq!(after, before);
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));

    let current = route.bind(Arc::clone(&principal), Some(before.r#ref.as_ref().unwrap().writer_epoch)).heads(vec![query.clone()]).await.unwrap();
    assert!(matches!(current[0].head, Some(Kind::Awake(_))));

    let successor = fixture.log.seal(&database, rolled.version, Next::Hot { checkpoint: None }).await.unwrap().into_head();
    let new_scope = route.bind(Arc::clone(&principal), None).serving_scope(query.database_id.clone()).await.unwrap();
    assert_eq!(new_scope.r#ref.as_ref().unwrap().writer_epoch, successor.version.0);
    assert!(new_scope.r#ref.as_ref().unwrap().writer_epoch > before.r#ref.as_ref().unwrap().writer_epoch);
    let stale = route.bind(principal, Some(before.r#ref.as_ref().unwrap().writer_epoch)).heads(vec![query]).await.unwrap();
    assert_eq!(stale[0].head, Some(refused_scope(db, new_scope.r#ref.as_ref().unwrap().writer_epoch)));
}

fn refused_scope(db: Db, epoch: u64) -> Kind {
    refused(Reason::WriterEpochStale(proto::refusal::WriterEpochStale {
        current_scope: Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: Bytes::copy_from_slice(db.0.as_bytes()), writer_epoch: epoch }, "pool", "cell",
        )),
    }))
}
