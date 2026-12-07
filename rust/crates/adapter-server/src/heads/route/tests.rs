use rtdb_trust::capability::{PoolSigner as TestPoolSigner, RootEdit, SignerCustody};
use rtdb_trust::rights::{Right, RightSet};
use std::collections::BTreeMap;
use std::time::Duration;

use arrow_flight::{FlightData, FlightDescriptor};
use logkeeper::{Condition, KeeperSet, Log, LogConfig, MemoryRegisters, RegisterError, RegisterStore, Tag, head_key};
use logkeeper_contract::{
    BoxFuture, CellId, DbRef, EMPTY_CHAIN, Ending, FetchedRoot, Head, IdentityVerifier, Lsn, Next, NodeId, PoolId, Record, Refusal,
    RootBasis, RootFetch, Scope, Writer as _, chain_base, root_digest,
};
use logkeeper_testkit::{CountingPort, CountingRegisters, MemoryKeepers, MemorySegmentKeys};
use prost::Message as _;
use crate::protocol::seal_evidence::decode;
use rtdb_log::writer_seal::VerifiedSeal;
use rtdb_auth::{AuthConfig, Authenticator, HttpRequest, HttpResponse, HttpTransport, Method, MethodRule, PasswordHash};
use rtdb_budget::memory::MemoryBudget;
use rtdb_store::directory::registers::{named::NamedRecord};
use rtdb_cell::records::NameRecord;
use rtdb_cell::registers::route::{RouteRecord, Tier};
use rtdb_cell::PoolLogs;
use rtdb_store::directory::{Cell, Db, Pool};
use rtdb_cell::registers::Registers;
use rtdb_testkit::memory_store::MemoryStore;
use crate::AdapterHeadsRoute;
use rtdb_log::{PoolLog, seat::Seat, scoped_head::{RecordedCut, ScopedHeadRegisters}};
use rtdb_log::writer_seal::WriterSeal;
use rtdb_native_api::flight::exchange::{ExchangeCall, FlightExchange, RequestOrigin};
use rtdb_session::serving::Attachment;
use rtdb_cell::database_handle::delivery::{DeliveryCutoff, DeliveryGrant};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Status, Streaming, codec::{DecodeBuf, Decoder, EncodeBody, EncodeBuf, Encoder}, metadata::MetadataMap};
use uuid::Uuid;

use super::*;

const Q: Duration = Duration::from_millis(1000);

fn cell_id() -> CellId { CellId::new("cell").unwrap() }

fn pool_id() -> PoolId { PoolId::new("pool").unwrap() }

fn address(db: Db) -> DbRef { rtdb_log::log_address::db_ref(&Scope { cell: cell_id(), pool: pool_id() }, db.0) }

struct OneLog {
    log: Arc<Log>,
    scoped_heads: Arc<ScopedHeadRegisters>,
    verifier: Arc<dyn IdentityVerifier>,
}

impl PoolLogs for OneLog {
    fn of(&self, _: &Pool) -> Result<PoolLog> {
        Ok(PoolLog::new(Arc::clone(&self.log), Arc::clone(&self.verifier), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id(), pool: pool_id() })
            .with_scoped_heads(Arc::clone(&self.scoped_heads)))
    }
}

struct ChangingRegisters {
    inner: MemoryRegisters,
    after_get: std::sync::Mutex<Option<Bytes>>,
    reads: std::sync::atomic::AtomicUsize,
}

impl RegisterStore for ChangingRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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

impl rtdb_log::head_feed::FeedRegisters for ChangingRegisters {
    fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }

    fn list_heads<'a>(&'a self, prefix: &'a str, after: &'a str, limit: usize) -> BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        Box::pin(async move {
            Ok(self.inner.keys().into_iter().filter(|name| name.starts_with(prefix) && name.as_str() > after).take(limit).collect())
        })
    }

    fn read_tagged<'a>(&'a self, key: &'a str, tag: &'a Tag) -> BoxFuture<'a, std::result::Result<rtdb_log::head_feed::TaggedSummary, RegisterError>> {
        use rtdb_log::head_feed::TaggedSummary;
        Box::pin(async move {
            Ok(match self.inner.get(key).await? {
                Some((_, actual)) if &actual == tag => TaggedSummary::Unchanged,
                Some((bytes, actual)) => TaggedSummary::Changed(bytes, actual),
                None => TaggedSummary::Missing,
            })
        })
    }

    fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
        Box::pin(async { Ok(()) })
    }

    fn feed_key<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, std::result::Result<Vec<u8>, RegisterError>> {
        Box::pin(async move { Ok(db.db.0.to_be_bytes().to_vec()) })
    }
}

fn evidence_record(bytes: &[u8]) -> Record {
    evidence_record_with_birth(bytes, None)
}

fn evidence_record_with_birth(bytes: &[u8], birth: Option<rtdb_history::lineage::Birth>) -> Record {
    use rtdb_log::frame_header::{ContinuingHeader, FrameHeader, ContinuingTime, FrameOpening, hiding_digest, record_leaf};
    let time = <[u8; 8]>::try_from(bytes).ok().map_or(ContinuingTime::Untimed, |bytes| {
        ContinuingTime::Committed(rtdb_value::timestamp::Timestamp(i64::from_be_bytes(bytes)))
    });
    let salt = [6; 32];
    let coordinates = Default::default();
    let digest = hiding_digest(&salt, bytes);
    let header = match birth {
        Some(birth) => FrameHeader::Genesis { birth, coordinates, digest },
        None => FrameHeader::Continuing(ContinuingHeader { time, coordinates, digest, restore_digest: None }),
    };
    let opening = FrameOpening { header, record_leaf: record_leaf(&salt, bytes) };
    let commit = opening.commitment().unwrap();
    let bytes = rtdb_log::segment_log::commitment::StoredFrame { opening, ciphertext: b"fixture ciphertext" }.encode().unwrap();
    Record::plain(bytes, commit)
}

fn restored_evidence_record(
    fields: rtdb_log::frame_header::RestoredControlFields,
    record_salt: [u8; 32],
    plaintext: &[u8],
) -> (Record, rtdb_log::frame_header::FrameOpening, rtdb_log::frame_header::RestoredRecordOpening) {
    use rtdb_log::frame_header::{ContinuingHeader, FrameHeader, ContinuingTime, FrameOpening, RestoredRecordOpening, hiding_digest, record_leaf, restore_open_salt};
    let restore_opening = RestoredRecordOpening {
        fields,
        salt: restore_open_salt(&record_salt),
    };
    let header = FrameHeader::Continuing(ContinuingHeader {
        time: ContinuingTime::Untimed,
        coordinates: Default::default(),
        digest: hiding_digest(&record_salt, plaintext),
        restore_digest: Some(restore_opening.digest().unwrap()),
    });
    let frame_opening = FrameOpening { header, record_leaf: record_leaf(&record_salt, plaintext) };
    let commit = frame_opening.commitment().unwrap();
    let bytes = rtdb_log::segment_log::commitment::StoredFrame {
        opening: frame_opening.clone(),
        ciphertext: b"fixture restored ciphertext",
    }.encode().unwrap();
    (Record::masking(bytes, commit), frame_opening, restore_opening)
}

fn sealed_restore_from_singleton(
    genesis: &logkeeper_contract::SegmentGenesis,
    seal: logkeeper_contract::BatchSeal,
    frame_opening: rtdb_log::frame_header::FrameOpening,
    opening: rtdb_log::frame_header::RestoredRecordOpening,
) -> rtdb_log::sealed_frame::SealedRestore {
    let witness = WriterSeal { genesis: genesis.clone(), seal: Some(seal) };
    let batch = rtdb_log::sealed_frame::SealedFrames::open(witness.clone(), vec![frame_opening]).unwrap();
    let [frame] = <[rtdb_log::sealed_frame::FrameProof; 1]>::try_from(batch.frames).unwrap();
    rtdb_log::sealed_frame::SealedRestore { sealed: witness, frame, opening }
}

struct NoHttp;

#[async_trait::async_trait]
impl HttpTransport for NoHttp {
    async fn request(&self, _: HttpRequest) -> Result<HttpResponse> { Err(Anomaly::fault("test/http", "Unexpected HTTP request")) }
}

/// A principal that may read the databases named in `grants` and no others.
pub(super) async fn reader(grants: &[&str]) -> Arc<Principal> {
    let auth = Authenticator::open(AuthConfig::UserList {
        users: [("reader".into(), PasswordHash::bcrypt("secret").unwrap())].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("reader".into(), grants.iter().map(|name| (name.to_string(), RightSet::only(Right::Read))).collect())].into(),
    }, MemoryBudget::new(1 << 20), Arc::new(rtdb_testkit::TestHostClock), Arc::new(NoHttp)).await.unwrap();
    auth.authenticate_trusted("reader").unwrap()
}

#[tokio::test]
async fn head_feed_is_scoped_to_its_configured_pool() {
    let fixture = Fixture::new();
    let access = &fixture.heads.access;
    assert!(access.watch_log("pool").unwrap().is_some());
    assert!(access.watch_log("another").unwrap().is_none());
    assert!(access.feed_signal("another", Arc::from([])).is_none());
}

/// A pool's log over counting keepers and a counting head register, and the directory's registers beside it.
struct Fixture {
    memory: MemoryKeepers,
    keepers: Arc<CountingPort>,
    head_registers: Arc<CountingRegisters>,
    logs: Arc<dyn PoolLogs>,
    log: Arc<Log>,
    changing: Arc<ChangingRegisters>,
    feed: Arc<rtdb_log::head_feed::HeadFeed>,
    registers: Registers,
    heads: Arc<NodeHeads>,
    roots: Arc<WatchRoots>,
}

pub(super) fn fixture_heads() -> Arc<NodeHeads> { Fixture::new().heads }

#[derive(Default)]
struct WatchRoots(std::sync::Mutex<Vec<FetchedRoot>>);

impl RootFetch for WatchRoots {
    fn fetch_root(&self, db: &DbRef, digest: &[u8; 32]) -> Option<FetchedRoot> {
        self.0.lock().unwrap().iter().find(|root| root.db == *db && root_digest(&root.bytes) == *digest).cloned()
    }
}

impl Fixture {
    fn new() -> Self {
        Self::with_registers(Registers::new(Arc::new(MemoryStore::default())))
    }

    fn with_registers(registers: Registers) -> Self {
        Self::with_root_fetch(registers, None)
    }

    fn with_root_fetch(registers: Registers, root_fetch: Option<Arc<dyn RootFetch>>) -> Self {
        Self::with_keeper_watch(registers, root_fetch, None)
    }

    fn with_keeper_watch(
        registers: Registers, root_fetch: Option<Arc<dyn RootFetch>>,
        keeper_watch: Option<Arc<dyn rtdb_cell::pool_watch::KeeperWatch>>,
    ) -> Self {
        let memory = MemoryKeepers::new(3, 3, u64::try_from(Q.as_millis()).unwrap()).in_cell(cell_id()).unwrap();
        let keepers = CountingPort::new(memory.port([1; 32], NodeId(1), cell_id(), pool_id()));
        let changing = Arc::new(ChangingRegisters { inner: MemoryRegisters::new(), after_get: Default::default(), reads: Default::default() });
        let head_registers = CountingRegisters::new(changing.clone());
        let scoped_heads = Arc::new(ScopedHeadRegisters::new(head_registers.clone()));
        let segment_keys = Arc::new(MemorySegmentKeys::new());
        let roots = Arc::new(WatchRoots::default());
        let log = Arc::new(Log::new(
            keepers.clone(), scoped_heads.clone(), segment_keys.clone(), KeeperSet::new(memory.members()),
            cell_id(), pool_id(), LogConfig::new(Q), memory.identities(), root_fetch.unwrap_or_else(|| roots.clone()),
        ).unwrap());
        scoped_heads.bind_log(&log, Some(|_| None));
        let feed = Arc::new(rtdb_log::head_feed::HeadFeed::new(changing.clone()));
        let logs: Arc<dyn PoolLogs> = Arc::new(OneLog { log: Arc::clone(&log), scoped_heads, verifier: memory.identities() });
        let heads = NodeHeads::new(HeadAccess::new(
            registers.clone(), Arc::clone(&logs), Some((Pool::new("pool"), Arc::clone(&feed))), keeper_watch, Cell::new("cell"),
        ));
        let due_keys = rtdb_unit_store::crypt::due_signing::DueSigningKeys::new(
            &rtdb_value::names::DomainName::try_from("domain".to_owned()).unwrap(),
            &rtdb_value::names::CellName::try_from("cell".to_owned()).unwrap(),
            &rtdb_value::names::PoolName::try_from("pool".to_owned()).unwrap(),
            Arc::new(keyhome::MemoryKeyBucket::new("primary")),
            Arc::new(keyhome::MemoryKeyBucket::new("replica")), Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new([2; 32]))),
        );
        let source = rtdb_cell::grant_roots::GrantSource::new(registers.shared().clone(), Pool::new("pool"));
        let clock = Arc::new(rtdb_testkit::TestHostClock);
        let follower = rtdb_trust::trust_roots::follower::TrustRootFollower::new(Arc::clone(&clock), source, due_keys);
        heads.attach_pool_watch("pool".into(), Arc::clone(&clock), clock, follower.freshness());
        let rotations = rtdb_cell::grant_roots::GrantRotations::new(None, pool_id());
        drop(tokio::spawn(follower.follow(rotations, CancellationToken::new())));
        Self { memory, keepers, head_registers, logs, log, changing, feed, registers, heads, roots }
    }

    async fn bind(&self, name: &str, n: u128) -> Db {
        let (cell, pool, db) = (Cell::new("cell"), Pool::new("pool"), Db(Uuid::from_u128(n)));
        self.registers.shared().named_records().create_named(&cell, db, &NamedRecord::new(name)).await.unwrap();
        self.registers.routes().put_route(&cell, name, None, &RouteRecord::new(pool.clone(), Tier::default())).await.unwrap();
        self.registers.control_records().put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
        db
    }

    /// A database bound to `name` in the pool, born parked.
    async fn create(&self, name: &str, n: u128) -> Db {
        let db = self.bind(name, n).await;
        self.log.birth(&address(db), logkeeper_contract::Birth::empty(address(db).db, Bytes::from_static(b"root"))).await.unwrap();
        db
    }

    /// The keeper calls and head register calls since the last take, by kind.
    fn take(&self) -> (BTreeMap<&'static str, usize>, BTreeMap<&'static str, usize>) {
        (self.keepers.counts.take(), self.head_registers.counts.take())
    }

    async fn read(&self, principal: Arc<Principal>, queries: &[proto::HeadQuery]) -> Vec<proto::HeadEvidence> {
        HeadsRoute(Arc::clone(&self.heads)).bind(principal, None).heads(queries.to_vec()).await.unwrap()
    }


}

#[tokio::test]
async fn a_parent_read_grant_cannot_open_the_childs_fork_filter() {
    let fixture = Fixture::new();
    fixture.bind("parent", 1).await;
    let child = fixture.bind("child", 2).await;
    let backend = BoundHeads { heads: fixture.heads.clone(), principal: reader(&["parent"]).await, writer_epoch: None };
    let request = proto::ForkFilterOpeningRequest { child_database_id: Bytes::copy_from_slice(child.0.as_bytes()) };
    assert_eq!(backend.fork_filter_opening(request).await, Err(Reason::Unauthorized(Empty {})));
}

#[tokio::test]
async fn the_fork_filter_exchange_opens_a_signed_birth_then_refuses_after_erasure() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom, placed_roots::{ColdImage, put_birth_root, recovery::Won}};
    use rtdb_testkit::placed::TestCell;
    use {rtdb_value::coord::TimedCut as Cut, rtdb_value::{lineage::ForkFilter, timestamp::Timestamp}};

    let cell = TestCell::new(Arc::new(|| Timestamp(100)));
    let storage = cell.storage();
    let registers = Registers::new(Arc::new(MemoryStore::default()));
    let fixture = Fixture::with_root_fetch(registers, Some(storage.parent_roots()));
    let parent = fixture.bind("parent", 1).await.0;
    let child = fixture.bind("child", 2).await.0;
    fixture.heads.attach_fork_filter_reader(ForkFilterReader::new(Pool::new("pool"), storage.clone()));
    let mut pool = fixture.logs.of(&Pool::new("pool")).unwrap();
    pool.limits = rtdb_log::CellLimits::from_quiet_ms(Q.as_millis() as u64, 64 << 20, 1 << 20);
    let log = pool.database(parent);
    let root = ColdImage::empty(DEFAULT_HISTORY_WINDOW).unwrap();
    put_birth_root(storage.buffers().object_store().as_ref(), parent, &root).await.unwrap();
    let created = log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, root.root.clone())).await.unwrap();
    let (head, writer) = log.heads.seal(&log.db, created.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let mut database = storage.writer_database(parent).await.unwrap();
    database.seat_lifecycle().open_writer(Won {
        log, writer: writer.unwrap(), version: head.version, root, tail: Vec::new(),
    }).await.unwrap();
    let epoch = database.writes().adapter_writer().await.unwrap().epoch;
    let submitted = database.writes().adapter_submit(epoch, [1; 32], rtdb_tx::adapter_request::Submit {
        database_id: rtdb_budget::kernel::log_database_id(parent).0,
        retry_key: vec![1; 16], guards: Vec::new(),
        ops: vec![rtdb_tx::adapter_request::Op::Put {
            key: rtdb_tx::adapter_request::Key { table: rtdb_value::id::TableRef::new("public", "bytes"), bytes: Bytes::from_static(b"k") },
            value: Bytes::from_static(b"value"),
        }],
        alternative: None,
        within: None,
    }).await.unwrap();
    let cut = Cut { basis: submitted.basis, system_time: submitted.system_time };
    let parked = database.seat_lifecycle().park_cold().await.unwrap();
    database.seat_lifecycle().seal_parked(parked).await.unwrap();
    let mut parent_reader = storage.reader_database(parent).await.unwrap();
    let origin = parent_reader.forks().cold_fork_point(child, ForkFrom::Position(cut.basis.position())).await.unwrap();
    let filter = ForkFilter::new(vec![
        rtdb_value::lineage::ForkKeyRange::prefix(b"private account"),
        rtdb_value::lineage::ForkKeyRange::new(b"public/".to_vec(), None).unwrap(),
    ]).unwrap();
    let root = parent_reader.forks().filtered_birth(child, &origin, DEFAULT_HISTORY_WINDOW, &filter, cut).await.unwrap();
    put_birth_root(storage.buffers().object_store().as_ref(), child, &root).await.unwrap();
    let log = pool.database(child);
    let created = log.adopt_fork(root.root.clone(), root.basis.clone()).await.unwrap();
    let (head, writer) = log.heads.seal(&log.db, created.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let mut database = storage.writer_database(child).await.unwrap();
    database.seat_lifecycle().open_writer(Won {
        log: log.clone(), writer: writer.unwrap(), version: head.version, root, tail: Vec::new(),
    }).await.unwrap();
    let signed = log.scoped_heads.as_ref().unwrap().fork_birth(&log.db).await.unwrap().unwrap();
    let birth = crate::protocol::seal_evidence::fork_birth(&signed).unwrap();
    let backend = BoundHeads { heads: fixture.heads, principal: reader(&["child"]).await, writer_epoch: None };
    let request = proto::ForkFilterOpeningRequest { child_database_id: Bytes::copy_from_slice(child.as_bytes()) };
    let opening = backend.fork_filter_opening(request.clone()).await.unwrap();
    assert_eq!(crate::protocol::seal_evidence::verify_fork_filter_opening(&birth, &opening).unwrap(), filter);

    let (_, ciphertext) = log.fork_birth_ciphertext().await.unwrap().unwrap();
    let keys = rtdb_unit_store::record_payload::RecordKeys::new(
        storage.units().keys().clone(), rtdb_budget::kernel::LineageId(parent.into_bytes()), child,
    );
    keys.puncture(rtdb_log::frame_header::FrameAddress::birth(signed.witness.genesis.base), &ciphertext).await.unwrap();
    assert!(log.fork_birth_ciphertext().await.unwrap().is_some());
    assert_eq!(backend.fork_filter_opening(request).await,
        Err(Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: None })));
}

#[test]
fn a_split_feed_head_carries_only_the_ordered_child_digests() {
    use prost::Message;
    use rtdb_cell::pool_watch::HeadObservation;
    use {rtdb_history::lineage::fork_filter_digest, rtdb_value::lineage::ForkFilter};
    use super::pool_watch::wire_head;

    let parent = address(Db(Uuid::from_u128(1)));
    let child = address(Db(Uuid::from_u128(2)));
    let filter = ForkFilter::prefix(b"private split filter");
    let digest = fork_filter_digest(&[4; 32], &filter).unwrap();
    let observed = HeadObservation::from_parts(logkeeper_contract::Versioned {
        version: logkeeper_contract::HeadVersion(3),
        value: Head::End {
            end: Lsn(4), root: None, chain: [0; 32], basis: RootBasis::Empty, last_masking: Lsn(0),
            cause: logkeeper_contract::EndCause::Split { successors: vec![(child, digest)] },
        },
    }, 2, logkeeper_contract::HeadVersion(3), RecordedCut::parked(Some(40), [7; 32]));
    let entry = wire_head(&observed, &parent, &Bytes::copy_from_slice(&parent.db.0.to_be_bytes())).unwrap();
    let encoded = entry.encode_to_vec();
    let clear = b"private split filter";
    assert!(!encoded.windows(clear.len()).any(|window| window == clear));
    let Some(proto::pool_watch_head::Head::Ended(ended)) = entry.head else { panic!("expected an ended head") };
    let Some(proto::pool_watch_ended::Cause::Split(split)) = ended.cause else { panic!("expected a split end") };
    assert_eq!(split.successors[0].child.as_ref().unwrap().filter_digest.as_ref(), digest.as_slice());
}

struct SeedCustody(u8);

impl SignerCustody for SeedCustody {
    async fn stage(&self, version: u64) -> Result<TestPoolSigner> {
        Ok(TestPoolSigner::new(version, &[self.0; 32]))
    }

    async fn open(&self, version: u64) -> Result<TestPoolSigner> {
        self.stage(version).await
    }
}

#[tokio::test]
async fn grant_roots_verifies_a_pool_grant_using_only_the_observed_cache() {
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_trust::capability::{DUE_ROOT_ID, PoolSigner, RootRule, Scope};

    let store = Arc::new(MemoryStore::default());
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let grants = GrantRoots::new(store, &rtdb_testkit::TestHostClock);
    let pool = Pool::new("pool");
    let first = PoolSigner::new(1, &[1; 32]);
    let second = PoolSigner::new(2, &[2; 32]);
    let watch = fixture.heads.pool_watch.get().unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    grants.activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
    watch.roots.for_version(1).await.unwrap();
    let auth = Authenticator::open(
        AuthConfig::default(), MemoryBudget::new(1 << 20), Arc::new(rtdb_testkit::TestHostClock), Arc::new(NoHttp),
    ).await.unwrap();
    let principal = |signer: &PoolSigner, pool| {
        let ticket = signer.issue("cell", pool, [1; 16], [7; 32], now).unwrap();
        auth.authenticate_capability_chain(&serde_json::to_vec(&ticket).unwrap(), Some([7; 32]), now).unwrap()
    };
    let route = HeadsRoute(fixture.heads.clone());
    let old = route.bind(principal(&first, "pool"), None);
    let new = route.bind(principal(&second, "pool"), None);
    let foreign = route.bind(principal(&first, "elsewhere"), None);
    let unscoped = route.bind(reader(&["orders"]).await, None);
    let request = proto::GrantRootsRequest { pool: "pool".into() };
    let before = old.grant_roots(request.clone()).await.unwrap();
    assert_eq!(before.version, 1);
    assert_eq!(before.roots.len(), 1);
    let root = &before.roots[0];
    assert_eq!(root.root_id, DUE_ROOT_ID);
    assert_eq!(root.version, 1);
    assert_eq!(serde_json::from_slice::<RootRule>(&root.rule).unwrap(), first.root().definition.rule);
    assert_eq!(serde_json::from_slice::<Scope>(&root.maximum_scope).unwrap(), Scope::Pool);
    assert!(unscoped.grant_roots(request.clone()).await.is_err());
    assert!(foreign.grant_roots(request.clone()).await.is_err());

    grants.activate_signer(&pool, 2, &SeedCustody(2)).await.unwrap();
    assert!(new.grant_roots(request.clone()).await.is_err());
    assert_eq!(old.grant_roots(request.clone()).await.unwrap(), before);
    watch.roots.roots_rotated(2);
    assert!(old.grant_roots(request.clone()).await.is_err());
    watch.roots.for_version(2).await.unwrap();
    assert_eq!(new.grant_roots(request).await.unwrap().version, 2);
}

struct FootprintCall {
    principal: Arc<Principal>,
    database: Option<&'static str>,
    cancellation: CancellationToken,
    memory: Arc<MemoryBudget>,
}

impl ExchangeCall<Attachment, Principal, DeliveryGrant, DeliveryCutoff> for FootprintCall {
    fn origin(&self) -> RequestOrigin { RequestOrigin { certificate: Some([7; 32]), ..Default::default() } }
    fn principal(&self) -> &Arc<Principal> { &self.principal }
    fn authenticate_subscription(&self, _: &[u8]) -> Result<Arc<Principal>> { unreachable!() }
    fn database_name(&self) -> &str { self.database.unwrap_or_default() }
    fn cancellation(&self) -> &CancellationToken { &self.cancellation }
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn runtime_clock(&self) -> &'static dyn rtdb_budget::runtime::HostClock { &rtdb_testkit::TestHostClock }
    fn attachment(&mut self) -> std::result::Result<Arc<Attachment>, Status> { unreachable!() }
    fn attachment_named(&mut self, _: &str) -> std::result::Result<Arc<Attachment>, Status> { unreachable!() }
    fn check_attachment(&self, _: &Arc<Attachment>) -> std::result::Result<(), Status> { unreachable!() }
    fn response_metadata(&self) -> std::result::Result<MetadataMap, Status> { Ok(MetadataMap::new()) }
    fn error(&self, error: Status) -> Status { error }
    fn delivery_headers(&self, _: &DeliveryGrant, _: bool) -> std::result::Result<(MetadataMap, Option<DeliveryCutoff>), Status> { unreachable!() }
    fn handoff(&self, _: DeliveryGrant, _: Option<DeliveryCutoff>) -> std::result::Result<(), Status> { unreachable!() }
}

struct FlightDataCodec;

impl Encoder for FlightDataCodec {
    type Item = FlightData;
    type Error = Status;

    fn encode(&mut self, frame: FlightData, buffer: &mut EncodeBuf<'_>) -> std::result::Result<(), Status> {
        frame.encode(buffer).map_err(|error| Status::internal(error.to_string()))
    }
}

impl Decoder for FlightDataCodec {
    type Item = FlightData;
    type Error = Status;

    fn decode(&mut self, buffer: &mut DecodeBuf<'_>) -> std::result::Result<Option<FlightData>, Status> {
        FlightData::decode(buffer).map(Some).map_err(|error| Status::internal(error.to_string()))
    }
}

fn footprint_exchange_request(command: &'static str, request: Vec<u8>) -> Request<Streaming<FlightData>> {
    let schema = crate::protocol::Rows::schema();
    let mut frames = arrow_flight::utils::batches_to_flight_data(&schema, vec![arrow_array::RecordBatch::new_empty(schema.clone())]).unwrap();
    frames[0].flight_descriptor = Some(FlightDescriptor::new_cmd(command));
    frames[1].app_metadata = request.into();
    let body = EncodeBody::new_client(FlightDataCodec, stream::iter(frames.into_iter().map(Ok)), None, None);
    Request::new(Streaming::new_request(FlightDataCodec, body, None, None))
}

#[tokio::test]
async fn footprint_grant_admits_only_retained_footprint_within_its_database() {
    use proto::retained_footprint_entry::Outcome;
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_crypto::PublicKey;
    use rtdb_identity::NodeKey;
    use rtdb_trust::capability::{PoolSigner, RootDefinition, RootRule, Scope, Signature};

    let store = Arc::new(MemoryStore::default());
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let allowed = fixture.bind("orders", 1).await;
    let denied = fixture.bind("other", 2).await;
    for db in [allowed, denied] {
        let image = rtdb_fold_persisted::placed_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        fixture.log.birth(&address(db), logkeeper_contract::Birth::empty(address(db).db, image.root)).await.unwrap();
    }
    let scoped = Scope::Footprint { scope: Box::new(Scope::DatabaseId { database_id: *allowed.0.as_bytes() }) };
    let key = NodeKey::generate().unwrap();
    let roots = GrantRoots::new(store, &rtdb_testkit::TestHostClock);
    roots.edit(&Cell::new("cell"), &Pool::new("pool"), 1, RootEdit::Register { root_id: "billing".into(), definition: RootDefinition {
        maximum_scope: scoped.clone(),
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap()},
    }}).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(fixture.heads.pool_watch.get().unwrap().wall.now().as_micros());
    let mut chain = PoolSigner::new(1, &[1; 32]).issue("cell", "pool", *allowed.0.as_bytes(), [7; 32], now).unwrap();
    chain.root_id = "billing".into();
    chain.links[0].scope = scoped;
    let signature = key.signer().sign(&chain.signing_bytes(0).unwrap()).unwrap();
    chain.links[0].signatures = vec![Signature { key_id: None, signature }];
    let auth = Authenticator::open(
        AuthConfig::default(), MemoryBudget::new(1 << 20), Arc::new(rtdb_testkit::TestHostClock), Arc::new(NoHttp),
    ).await.unwrap();
    let raw = serde_json::to_vec(&chain).unwrap();
    assert!(auth.authenticate_capability_chain(&raw, Some([8; 32]), now).is_err());
    let principal = auth.authenticate_capability_chain(&raw, Some([7; 32]), now).unwrap();
    assert_eq!(principal.workload_grant().unwrap().kind(), GrantKind::Footprint);
    assert!(principal.authorize_database("orders", DatabaseAccess::Read).is_err());
    let route = Arc::new(HeadsRoute(fixture.heads.clone()));
    let server = crate::AdapterServer::<Attachment> {
        heads: Some(route.clone()), read: Some(Arc::new(crate::NodeRead)), ..Default::default()
    };
    let call = |database| Box::new(FootprintCall {
        principal: principal.clone(), database, cancellation: CancellationToken::new(), memory: MemoryBudget::new(1 << 20),
    });
    let table = proto::Table { schema: "public".into(), name: "orders".into() };
    let heads = proto::HeadsRequest { databases: vec![query(allowed)] };
    let watch = proto::PoolWatchRequest {
        pool: "pool".into(), intervals: vec![proto::FeedKeyInterval { start: Bytes::new(), end: None }], ..Default::default()
    };
    let changes = proto::SealedChangesRequest {
        database_id: query(allowed).database_id, table: Some(table.clone()), limit_groups: 10, ..Default::default()
    };
    let read = proto::ReadRequest {
        database_id: Some(query(allowed).database_id),
        ranges: vec![proto::ReadRange { range: Some(proto::KeyRange { table: Some(table), ..Default::default() }), ..Default::default() }],
        ..Default::default()
    };
    for (command, body, database) in [
        ("rtdb.cell.v1.heads", heads.encode_to_vec(), None),
        ("rtdb.cell.v1.pool_watch", watch.encode_to_vec(), None),
        ("rtdb.data.v1.sealed_changes", changes.encode_to_vec(), None),
        ("rtdb.data.v1.read", read.encode_to_vec(), Some("orders")),
    ] {
        let verb = if database.is_some() { rtdb_auth::Verb::Adapter } else { rtdb_auth::Verb::PoolAdapter };
        assert!(principal.permits(verb, database).is_ok(), "{command}");
        let mut request = footprint_exchange_request(command, body);
        if database.is_some() {
            request.metadata_mut().insert(rtdb_native_api::flight::wire::WRITER_EPOCH_HEADER, "1".parse().unwrap());
        }
        let error = server.exchange(call(database), request).await.err().expect(command);
        assert_eq!(error.code(), tonic::Code::PermissionDenied, "{command}");
    }
    let request = proto::RetainedFootprintRequest { databases: vec![query(allowed), query(denied)] };
    let mut output = server.exchange(call(None), footprint_exchange_request("rtdb.data.v1.retained_footprint", request.encode_to_vec()))
        .await.unwrap().into_inner();
    output.next().await.unwrap().unwrap();
    let reply = proto::RetainedFootprintReply::decode(output.next().await.unwrap().unwrap().app_metadata).unwrap();
    let Some(proto::retained_footprint_reply::Outcome::Read(read)) = reply.outcome else { panic!("{reply:?}") };
    let answer = read.databases;
    assert_eq!(answer.len(), 2);
    assert_eq!(answer[0].database_id, query(allowed).database_id);
    assert_eq!(answer[1].database_id, query(denied).database_id);
    assert!(matches!(answer[0].outcome.as_ref(), Some(Outcome::Footprint(_))));
    assert!(matches!(answer[1].outcome.as_ref(), Some(Outcome::Refusal(proto::Refusal { reason: Some(Reason::Unauthorized(_)), .. }))));
    assert!(output.next().await.is_none());
    let current = fixture.log.head(&address(allowed)).await.unwrap().unwrap().version.0;
    let lookup = |db, expected_head_version| proto::LogicalCensusQuery { database_id: query(db).database_id, expected_head_version };
    let census = proto::LogicalCensusRequest { databases: vec![lookup(allowed, current), lookup(denied, current)] };
    let request = footprint_exchange_request("rtdb.data.v1.logical_census", census.encode_to_vec());
    let mut output = server.exchange(call(None), request).await.unwrap().into_inner();
    output.next().await.unwrap().unwrap();
    let reply = proto::LogicalCensusReply::decode(output.next().await.unwrap().unwrap().app_metadata).unwrap();
    use proto::{logical_census_entry::Outcome as CensusOutcome, logical_census_reply::Outcome as BatchOutcome};
    let Some(BatchOutcome::Read(read)) = reply.outcome else { panic!("{reply:?}") };
    assert_eq!(read.databases.len(), 2);
    assert_eq!(read.databases[0].database_id, query(allowed).database_id);
    assert_eq!(read.databases[1].database_id, query(denied).database_id);
    let Some(CensusOutcome::Census(census)) = read.databases[0].outcome.as_ref() else {
        panic!("expected census outcome: {:?}", read.databases[0].outcome);
    };
    assert_eq!(census.head_version, current);
    assert_eq!(census.register_version, 1);
    assert_eq!(census.register_digest.len(), 32);
    assert!(census.as_of_micros >= 0, "LogicalCensus carries keeper-witnessed as_of_micros");
    let Some(proto::logical_census::Contents::Groups(groups)) = census.contents.as_ref() else {
        panic!("expected exact census groups: {:?}", census.contents);
    };
    let ungrouped = groups.ungrouped.as_ref().unwrap();
    assert_eq!(ungrouped.live_keys_moment.as_ref(), &[0u8; 16]);
    assert_eq!(ungrouped.logical_key_bytes_moment.as_ref(), &[0u8; 16]);
    assert_eq!(ungrouped.logical_value_bytes_moment.as_ref(), &[0u8; 16]);
    assert_eq!(ungrouped.index_bytes_moment.as_ref(), &[0u8; 16]);
    assert!(matches!(read.databases[1].outcome.as_ref(), Some(CensusOutcome::Refusal(proto::Refusal { reason: Some(Reason::Unauthorized(_)), .. }))));
    assert!(output.next().await.is_none());

    let census = proto::LogicalCensusRequest { databases: vec![lookup(allowed, current + 1)] };
    let request = footprint_exchange_request("rtdb.data.v1.logical_census", census.encode_to_vec());
    let mut output = server.exchange(call(None), request).await.unwrap().into_inner();
    output.next().await.unwrap().unwrap();
    let reply = proto::LogicalCensusReply::decode(output.next().await.unwrap().unwrap().app_metadata).unwrap();
    let Some(BatchOutcome::Read(read)) = reply.outcome else { panic!("{reply:?}") };
    assert!(matches!(read.databases[0].outcome.as_ref(), Some(CensusOutcome::HeadChanged(changed))
        if changed.current_head_version == current && changed.held.is_none()
            && changed.register_version == 1 && changed.register_digest.len() == 32
            && changed.current_cut == Some(proto::Cut { database_id: query(allowed).database_id, position: 0, time_micros: None })));
    assert!(output.next().await.is_none());
    let backend = route.bind(principal, None);
    assert!(backend.grant_roots(proto::GrantRootsRequest { pool: "pool".into() }).await.is_err());
    assert_eq!(backend.heads(vec![query(allowed)]).await.unwrap()[0].head, Some(refused(Reason::Unauthorized(Empty {}))));
}

#[tokio::test]
async fn a_crash_after_recording_the_restore_releases_only_the_saved_successor_on_retry() {
    use logkeeper::{Condition, RegisterError, RegisterStore, Tag};
    use logkeeper_contract::{BoxFuture, Refusal};
    use rtdb_fold_persisted::placed_roots::{ColdImage, recovery::Won};
    use rtdb_log::{DatabaseLog, scoped_head::decode_head_record};
    use rtdb_store::directory::registers::terminal::TerminalCut;
    use rtdb_testkit::placed::TestCell;
    use rtdb_format::log_record::restore::RestoreScopeChange;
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
                if decode_head_record(&bytes).is_some_and(|head| matches!(head.head, Head::Cold(..)))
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
    let cell = TestCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(100)));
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
        let limits = rtdb_log::CellLimits::from_quiet_ms(Q.as_millis() as u64, 64 << 20, 1 << 20);
        PoolLog::new(log, memory.identities(), limits, scope.clone()).with_scoped_heads(registers.clone()).database(db)
    };
    let log: DatabaseLog = connect(1);
    let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
    let cold = log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, birth.root.clone())).await.unwrap();
    let (hot, writer) = log.heads.seal(&log.db, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let mut database = storage.writer_database(db).await.unwrap();
    database.seat_lifecycle().open_writer(Won {
        log: log.clone(), writer: writer.unwrap(), version: hot.version, root: birth, tail: Vec::new(),
    }).await.unwrap();
    let scope_epoch = database.writes().adapter_writer().await.unwrap().epoch;
    database.writes().adapter_submit(scope_epoch, [1; 32], rtdb_tx::adapter_request::Submit {
        database_id: rtdb_budget::kernel::log_database_id(db).0,
        retry_key: vec![1; 16], guards: Vec::new(),
        ops: vec![rtdb_tx::adapter_request::Op::Put {
            key: rtdb_tx::adapter_request::Key { table: rtdb_value::id::TableRef::new("public", "bytes"), bytes: Bytes::from_static(b"k") },
            value: Bytes::from_static(b"undone"),
        }],
        alternative: None,
        within: None,
    }).await.unwrap();
    let parked = database.seat_lifecycle().park_cold().await.unwrap();
    let predecessor = database.seat_lifecycle().seal_parked(parked).await.unwrap();
    let retry = [7; 32];
    let change = RestoreScopeChange {
        database: db.into_bytes(), retry_digest: retry, kept_database: None,
        predecessor_epoch: predecessor.version.0, successor_epoch: predecessor.version.0 + 1,
        pool: pool_id().as_str().into(), cell: cell_id().as_str().into(), cut_time_micros: None, proof: None,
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
    assert!(VerifiedSeal::verify(&marker.genesis, &marker.seal.unwrap()).unwrap().holds(Lsn(saved.restore.at)));
}

fn query(db: Db) -> proto::HeadQuery {
    proto::HeadQuery { database_id: Bytes::copy_from_slice(db.0.as_bytes()) }
}

#[tokio::test]
async fn pool_watch_checks_each_entries_signature_against_the_returned_genesis() {
    use rtdb_cell::pool_watch::SealStep;
    use super::pool_watch::{seal_step, wire_head};
    use rtdb_cell::pool_watch::KeeperWatchEntry;

    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let address = address(db);
    let sealed = fixture.log.seal(&address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None })
        .await.unwrap();
    let (versioned, writer) = sealed.into_parts();
    let genesis = Arc::new(versioned.value.segment().unwrap().genesis);
    let writer = writer.unwrap();
    writer.append(Lsn(1), vec![evidence_record(&35i64.to_be_bytes())]).await.unwrap();
    let segment = logkeeper_contract::SegmentRef::new(genesis.as_ref().clone());
    let seal = fixture.log.seal_holding(&segment, Lsn(1)).await.unwrap();
    let pool = Pool::new("pool");
    let log = fixture.heads.access.watch_log(pool.as_str()).unwrap().unwrap();
    let observed = log.current_head(&address).await.unwrap();
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let cursor = proto::PoolWatchDatabaseCursor {
        database_id: id.clone(), head: Some(wire_head(&observed, &address, &id).unwrap()), ..Default::default()
    };
    let mut entry = KeeperWatchEntry { sequence: 1, feed_key: genesis.feed_key.clone().into(), genesis, seal, encoded_bytes: 0 };
    assert_eq!(seal_step(&log, &cursor, &entry).await, Ok(SealStep::Advance));
    let consumed = proto::PoolWatchDatabaseCursor {
        last: Some(crate::protocol::seal_evidence::seal_evidence(&entry.genesis, Some(&seal), proto::SealKind::Covering)),
        ..cursor.clone()
    };
    assert_eq!(seal_step(&log, &consumed, &entry).await, Ok(SealStep::Duplicate));
    entry.seal.chain[3] ^= 1;
    assert_eq!(seal_step(&log, &cursor, &entry).await, Err(Reason::IncompleteHistory(Empty {})));
    entry.seal = seal;
    entry.feed_key = Bytes::from_static(b"elsewhere");
    assert_eq!(seal_step(&log, &cursor, &entry).await, Err(Reason::IncompleteHistory(Empty {})));
}

#[tokio::test]
async fn pool_watch_waits_for_the_fenced_end_of_a_roll() {
    use rtdb_cell::pool_watch::ChangeKind;

    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let address = address(db);
    let (previous, writer) = fixture.log.seal(&address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None })
        .await.unwrap().into_parts();
    let segment = previous.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=2 {
        writer.append(Lsn(at), vec![evidence_record(&at.to_be_bytes())]).await.unwrap();
    }
    let before = fixture.log.seal_holding(&segment, Lsn(1)).await.unwrap();
    let final_seal = fixture.log.seal_holding(&segment, Lsn(2)).await.unwrap();
    let (next, _) = fixture.log.seal(&address, previous.version, Next::Hot { checkpoint: None })
        .await.unwrap().into_parts();

    let log = fixture.heads.access.watch_log("pool").unwrap().unwrap();
    let held = |seal| Some((segment.genesis.clone(), seal));
    assert!(!log.links_head(Some(previous.value.clone()), None, &next.value, ChangeKind::Continued).unwrap());
    assert!(!log.links_head(Some(previous.value.clone()), held(before), &next.value, ChangeKind::Continued).unwrap());
    assert!(log.links_head(Some(previous.value), held(final_seal), &next.value, ChangeKind::Continued).unwrap());
}

#[tokio::test]
async fn seals_after_pages_from_the_archive_into_the_live_segment_and_refuses_a_retired_anchor() {
    use rtdb_cell::seal_history::{HistoryStart, SealHistory};
    use rtdb_unit_store::seal_archive::{Archive, SegmentRange};
    use rtdb_log::restorable_floor::RestorableFloor;
    use rtdb_testkit::memory_store::MemoryStore;

    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let db_address = address(db);
    let pool = Pool::new("pool");
    let store = Arc::new(MemoryStore::default());
    fixture.heads.attach_seal_history(SealHistory::new(store.clone(), "domain".into()));
    let archive = Archive::new(store.as_ref(), "domain", db.0);

    let (hot, writer) = fixture.log.seal(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None })
        .await.unwrap().into_parts();
    let first = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1..=2 {
        writer.append(Lsn(at), vec![evidence_record(&at.to_be_bytes())]).await.unwrap();
    }
    let old = fixture.log.seals_after(&first, Lsn(0), 2).await.unwrap();
    let (hot, writer) = fixture.log.seal(&db_address, hot.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let second = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 3_u64..=4 {
        writer.append(Lsn(at), vec![evidence_record(&at.to_be_bytes())]).await.unwrap();
    }

    let openings = (1_u64..=2).map(|at| {
        let record = evidence_record(&at.to_be_bytes());
        rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes).unwrap().opening
    }).collect::<Vec<_>>();
    let packed = rtdb_log::seal_pack::encode(&first.genesis, &old, &openings).unwrap();
    assert!(!packed.windows(32).any(|window| window == [6; 32]));
    assert!(!packed.windows(b"fixture ciphertext".len()).any(|window| window == b"fixture ciphertext"));
    let packed = archive.keep(store.as_ref(), SegmentRange { first: 1, last: 2, segment: first.id.0 }, packed).await.unwrap();
    assert!(archive.cut(1).await.unwrap().is_none());
    archive.publish(packed).await.unwrap();
    let log = fixture.logs.of(&pool).unwrap().database(db.0);
    let history = SealHistory::new(store.clone(), "domain".into());
    let anchor = WriterSeal { genesis: first.genesis, seal: Some(old[0]) };
    let page = history.page(&log, HistoryStart::After(anchor.clone()), Lsn(4), 2).await.unwrap();
    assert_eq!(page.iter().map(|entry| entry.witness.seal.unwrap().last).collect::<Vec<_>>(), [Lsn(2), Lsn(3)]);
    assert_eq!(page[1].witness.genesis, second.genesis);
    let end = history.page(&log, HistoryStart::After(page[1].witness.clone()), Lsn(4), 2).await.unwrap();
    assert_eq!(end[0].witness.seal.unwrap().last, Lsn(4));

    let mut bad = anchor.clone();
    bad.seal.as_mut().unwrap().chain[0] ^= 1;
    assert!(matches!(history.page(&log, HistoryStart::After(bad), Lsn(4), 2).await, Err(rtdb_cell::seal_history::HistoryError::Discontinuous)));

    use proto::seals_after_request::Start;
    let id = query(db).database_id;
    let request = proto::SealsAfterRequest {
        database_id: id.clone(), start: Some(Start::After(seal_evidence(&anchor.genesis, anchor.seal.as_ref(), proto::SealKind::Exact))),
        through: Some(proto::Cut { database_id: id.clone(), position: 4, time_micros: None }),
    };
    let denied = HeadsRoute(fixture.heads.clone()).bind(reader(&["other"]).await, None);
    assert_eq!(denied.seals_after(request.clone()).await, Err(Reason::Unauthorized(Empty {})));
    let reader = HeadsRoute(fixture.heads.clone()).bind(reader(&["orders"]).await, None);
    let reply = reader.seals_after(request.clone()).await.unwrap();
    assert_eq!(reply.entries.len(), 3);
    assert!(reply.continuation.is_none());
    for (at, entry) in (2..=4).zip(reply.entries.iter()) {
        let header = crate::protocol::seal_evidence::verify_frame(
            &entry.frames[0], entry.sealed.as_ref().unwrap(), Lsn(at),
        ).unwrap();
        let rtdb_log::frame_header::FrameHeader::Continuing(header) = header else { panic!("continuing frame") };
        assert_eq!(header.system_time(), Some(rtdb_value::timestamp::Timestamp(at as i64)));
    }

    let from_genesis = |genesis: &logkeeper_contract::SegmentGenesis| proto::SealsAfterRequest {
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&genesis.id().0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&chain_base(genesis.id())),
            position: genesis.predecessor_end().0,
        })),
        ..request.clone()
    };
    for (genesis, first, len) in [(&anchor.genesis, Lsn(1), 4), (&second.genesis, Lsn(3), 2)] {
        let page = reader.seals_after(from_genesis(genesis)).await.unwrap();
        assert_eq!(page.entries.len(), len);
        let (held, seal) = decode(page.entries[0].sealed.as_ref().unwrap(), None).unwrap();
        let seal = seal.unwrap();
        assert_eq!(&held, genesis);
        assert_eq!(seal.last, first);
        assert_eq!(seal.previous_last, genesis.predecessor_end());
        assert_eq!(seal.previous, chain_base(genesis.id()));
    }

    let foreign = fixture.create("foreign", 8).await;
    let (other, _) = fixture.log.seal(&address(foreign), logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None })
        .await.unwrap().into_parts();
    let foreign = other.value.segment().unwrap().genesis;
    assert_eq!(reader.seals_after(from_genesis(&foreign)).await, Err(Reason::IncompleteHistory(Empty {})));
    let mut wrong_base = from_genesis(&anchor.genesis);
    if let Some(Start::Genesis(genesis)) = &mut wrong_base.start {
        genesis.chain_base = Bytes::from_static(&[0; 32]);
    }
    assert_eq!(reader.seals_after(wrong_base).await, Err(Reason::IncompleteHistory(Empty {})));

    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 2, time_micros: Some(2) }).await.unwrap();
    assert_eq!(reader.seals_after(from_genesis(&anchor.genesis)).await, Err(Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: id.clone(), position: 2, time_micros: None }),
    })));
    assert_eq!(reader.seals_after(request).await, Err(Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: id, position: 2, time_micros: None }),
    })));
}

#[tokio::test(start_paused = true)]
async fn an_idle_subscription_reads_the_feed_once_then_waits_for_publication() {
    use std::sync::atomic::Ordering;
    use rtdb_trust::capability::PoolSigner;

    let store = Arc::new(MemoryStore::default());
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let db = fixture.create("idle", 29).await;
    let pool = Pool::new("pool");
    let signer = PoolSigner::new(1, &[1; 32]);
    rtdb_cell::grant_roots::GrantRoots::new(store, &rtdb_testkit::TestHostClock).activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    watch.roots.for_version(1).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let chain = signer.issue("cell", "pool", *db.0.as_bytes(), [7; 32], now).unwrap();
    let auth = Authenticator::open(
        AuthConfig::default(), MemoryBudget::new(1 << 20), Arc::new(rtdb_testkit::TestHostClock), Arc::new(NoHttp),
    ).await.unwrap();
    let principal = auth.authenticate_capability_chain(&serde_json::to_vec(&chain).unwrap(), Some([7; 32]), now).unwrap();
    let backend = HeadsRoute(Arc::clone(&fixture.heads)).bind(principal, None);
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let mut subscription = backend.subscribe(proto::SubscribeRequest {
        database_id: id.clone(), from: Some(proto::Cut { database_id: id, position: 0, time_micros: None }),
        ..Default::default()
    }, MemoryBudget::new(32 << 20)).await.unwrap();
    let next = subscription.next();
    tokio::pin!(next);
    let before = fixture.changing.reads.load(Ordering::Relaxed);
    assert!(futures::poll!(&mut next).is_pending());
    let at_tail = fixture.changing.reads.load(Ordering::Relaxed);
    assert!(at_tail > before);

    tokio::time::advance(Duration::from_secs(6)).await;
    assert!(futures::poll!(&mut next).is_pending());
    assert_eq!(fixture.changing.reads.load(Ordering::Relaxed), at_tail);
}

#[tokio::test]
async fn pool_watch_refuses_a_database_reader_before_any_log_reads() {
    let fixture = Fixture::new();
    fixture.create("idle", 28).await;
    fixture.take();
    let principal = reader(&["idle"]).await;

    let backend = HeadsRoute(fixture.heads.clone()).bind(principal, None);
    let selection = proto::PoolWatchRequest {
        pool: "pool".into(), intervals: vec![proto::FeedKeyInterval { start: Bytes::new(), end: None }],
        ..Default::default()
    };
    let answer = backend.pool_watch(selection.clone()).await;
    assert_eq!(answer, Err(Reason::Forbidden(Empty {})));
    let replay = proto::PoolHeadReplayRequest { pool: selection.pool.clone(), interval: selection.intervals.first().cloned(), ..Default::default() };
    assert_eq!(backend.pool_head_replay(replay).await, Err(Reason::Forbidden(Empty {})));
    assert!(matches!(backend.subscribe_feed(selection, MemoryBudget::new(32 << 20)).await, Err(Reason::Forbidden(_))));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::new()));
}

#[tokio::test(start_paused = true)]
async fn pool_feed_resumes_a_sampled_position_and_reads_on_a_range_signal() {
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_crypto::PublicKey;
    use rtdb_identity::NodeKey;
    use rtdb_trust::capability::{PoolSigner, RootDefinition, RootRule, Scope, Signature};

    let store = Arc::new(MemoryStore::default());
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let roots = GrantRoots::new(store, &rtdb_testkit::TestHostClock);
    let pool = Pool::new("pool");
    let key = NodeKey::generate().unwrap();
    let range = Scope::FeedKey { start: b"a".to_vec(), end: b"b".to_vec() };
    let definition = RootDefinition {
        maximum_scope: range.clone(),
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap()},
    };
    roots.edit(&Cell::new("cell"), &pool, 1, RootEdit::Register { root_id: "range-reader".into(), definition }).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let due = PoolSigner::new(2, &[1; 32]);
    let mut chain = due.issue("cell", "pool", [1; 16], [7; 32], now).unwrap();
    chain.root_id = "range-reader".into();
    chain.root_version = 1;
    chain.links[0].scope = range;
    let signature = key.signer().sign(&chain.signing_bytes(0).unwrap()).unwrap();
    chain.links[0].signatures = vec![Signature { key_id: None, signature }];
    let auth = Authenticator::open(
        AuthConfig::default(), MemoryBudget::new(1 << 20), Arc::new(rtdb_testkit::TestHostClock), Arc::new(NoHttp),
    ).await.unwrap();
    let principal = auth.authenticate_capability_chain(&serde_json::to_vec(&chain).unwrap(), Some([7; 32]), now).unwrap();
    let backend = HeadsRoute(Arc::clone(&fixture.heads)).bind(principal, None);
    let intervals = vec![proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }];
    let position = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: intervals.clone(), row_selections: Vec::new(), database_id: None,
    }).await.unwrap();
    let replay = proto::PoolHeadReplayRequest {
        pool: "pool".into(), interval: intervals.first().cloned(), through: Some(position.clone()), ..Default::default()
    };
    let initial = backend.pool_head_replay(replay.clone()).await.unwrap();
    assert_eq!(initial.interval, replay.interval);
    assert_eq!(initial.through, replay.through);
    assert_eq!(initial.remainder, Some(proto::pool_head_replay_page::Remainder::Complete(Empty {})));
    let replay = proto::PoolHeadReplayRequest { after: Some(position.clone()), ..replay };
    let empty = backend.pool_head_replay(replay.clone()).await.unwrap();
    assert_eq!(empty.from, replay.after);
    assert!(empty.changes.is_empty());
    assert_eq!(empty.remainder, Some(proto::pool_head_replay_page::Remainder::Complete(Empty {})));
    let outside = proto::FeedKeyInterval { start: Bytes::from_static(b"b"), end: Some(Bytes::from_static(b"c")) };
    assert!(backend.pool_head_replay(proto::PoolHeadReplayRequest { interval: Some(outside), ..replay }).await.is_err());
    let mut subscription = backend.subscribe_feed(proto::PoolWatchRequest {
        pool: "pool".into(), intervals, position: Some(position), databases: Vec::new(),
        row_selections: Vec::new(), database_id: None,
    }, MemoryBudget::new(32 << 20)).await.unwrap();
    let next = subscription.next();
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());

    roots.activate_signer(&pool, 2, &SeedCustody(1)).await.unwrap();
    watch.roots.for_version(2).await.unwrap();
    fixture.feed.notifier().wake_summary(&pool_id(), b'a', [b"a".as_slice()]);
    let std::task::Poll::Ready(Some(Ok(page))) = futures::poll!(&mut next) else { panic!("expected a page after the range signal") };
    assert_eq!(page.position.unwrap().root_set_version, 2);
    assert!(matches!(page.pool_lifecycle[0].detail, Some(proto::pool_watch_lifecycle::Detail::RootsRotated(_))));
}

#[tokio::test]
async fn pool_head_replay_repairs_only_the_expired_keeper_range_and_the_watch_resumes() {
    use logkeeper_contract::{
        AdvanceReplayChange, AdvanceReplayPage, AdvanceReplayPoint, AdvanceRouting, AdvanceStream,
        AdvanceVector, FeedKeyRange, KeeperId, OwnerCursor, OwnerRoute, ReadResult,
    };
    use rtdb_cell::{grant_roots::GrantRoots, pool_watch::{KeeperWatch, KeeperWatchEntry, KeeperWatchPage}};
    use rtdb_crypto::PublicKey;
    use rtdb_identity::NodeKey;
    use rtdb_trust::capability::{PoolSigner, RootDefinition, RootRule, Scope, Signature};
    use std::sync::{OnceLock, atomic::{AtomicBool, Ordering}};

    struct ReplayOwner {
        stream: AdvanceStream,
        expired: AtomicBool,
        vector_lost: AtomicBool,
        live: OnceLock<KeeperWatchEntry>,
    }

    impl ReplayOwner {
        fn floor(&self) -> OwnerCursor {
            OwnerCursor { stream: self.stream.clone(), owner: KeeperId(29), generation: 23, seq: 7 }
        }
    }

    #[async_trait::async_trait]
    impl KeeperWatch for ReplayOwner {
        async fn watch_routes(
            &self, _: &logkeeper_contract::Scope, interval: &FeedKeyRange, held: &[AdvanceStream],
        ) -> ReadResult<AdvanceRouting> {
            assert_eq!(interval.start.as_bytes(), b"a");
            assert!(held.is_empty() || held == std::slice::from_ref(&self.stream));
            Ok(AdvanceRouting {
                view: 4, routes: vec![OwnerRoute { stream: self.stream.clone(), owners: vec![KeeperId(29)], active: true }],
            })
        }

        async fn watch_owner_tail(&self, route: &OwnerRoute, _: u64) -> ReadResult<OwnerCursor> {
            Ok(OwnerCursor { stream: route.stream.clone(), owner: KeeperId(29), generation: 23, seq: 90 })
        }

        async fn watch_advances(
            &self, route: &OwnerRoute, cursor: Option<&OwnerCursor>, delivered: Option<&AdvanceVector>,
            _: &FeedKeyRange, _: usize, _: u64,
        ) -> ReadResult<KeeperWatchPage> {
            let held = cursor.unwrap();
            if held.owner == KeeperId(17) {
                return Err(Refusal::CursorExpired { floor: self.floor() });
            }
            assert_eq!(held, &self.floor());
            let first = AdvanceReplayPoint::new(KeeperId(31), 9, 4);
            let second = AdvanceReplayPoint::new(KeeperId(31), 10, 2);
            assert_eq!(delivered.unwrap(), &AdvanceVector::from([(first.source, 4), (second.source, 2)]));
            let live = self.live.get().unwrap();
            Ok(KeeperWatchPage {
                entries: vec![KeeperWatchEntry {
                    sequence: live.sequence, feed_key: live.feed_key.clone(), genesis: live.genesis.clone(),
                    seal: live.seal, encoded_bytes: live.encoded_bytes,
                }],
                next: OwnerCursor { stream: route.stream.clone(), owner: KeeperId(29), generation: 23, seq: live.sequence },
                successors: Vec::new(),
            })
        }

        async fn watch_replay_vector(&self, cursor: &OwnerCursor) -> ReadResult<AdvanceVector> {
            if *cursor == self.floor() {
                if self.vector_lost.load(Ordering::Relaxed) { return Err(Refusal::NotFound); }
                return Ok([
                    (AdvanceReplayPoint::new(KeeperId(31), 9, 4).source, 4),
                    (AdvanceReplayPoint::new(KeeperId(31), 10, 2).source, 2),
                ].into());
            }
            let sequence = if cursor.seq == 90 { 8 } else { 9 };
            Ok([(AdvanceReplayPoint::new(KeeperId(31), 10, sequence).source, sequence)].into())
        }

        async fn watch_replay(
            &self, route: &OwnerRoute, view: u64, interval: &FeedKeyRange, after: &AdvanceVector, through: &AdvanceVector,
            point: Option<AdvanceReplayPoint>, _: usize,
        ) -> ReadResult<AdvanceReplayPage> {
            assert_eq!(view, 4);
            assert_eq!(route.stream, self.stream);
            assert_eq!(route.owners, [KeeperId(29)]);
            assert_eq!(interval.start.as_bytes(), b"a");
            assert_eq!(interval.end.as_ref().unwrap().as_bytes(), b"b");
            let first = AdvanceReplayPoint::new(KeeperId(31), 9, 4);
            let second = AdvanceReplayPoint::new(KeeperId(31), 10, 8);
            assert_eq!(after, &AdvanceVector::from([(first.source, 3)]));
            assert_eq!(through, &AdvanceVector::from([(first.source, 4), (second.source, 8)]));
            if self.expired.load(Ordering::Relaxed) {
                return Err(Refusal::CursorExpired {
                    floor: OwnerCursor { stream: self.stream.clone(), owner: KeeperId(29), generation: 23, seq: 91 },
                });
            }
            assert!(point.is_none() || point == Some(first));
            let live = self.live.get().unwrap();
            Ok(AdvanceReplayPage {
                changes: vec![AdvanceReplayChange {
                    point: point.map_or(first, |_| second), db: live.genesis.db.db,
                    feed_key: live.genesis.feed_key.clone(), segment: live.genesis.id(),
                    committed: Lsn(if point.is_none() { 2 } else { 3 }),
                }],
                more: point.is_none(),
            })
        }
    }

    let store = Arc::new(MemoryStore::default());
    let owner = Arc::new(ReplayOwner {
        stream: AdvanceStream {
            scope: logkeeper_contract::Scope { cell: cell_id(), pool: pool_id() },
            range: FeedKeyRange::default(), birth: 3,
        },
        expired: AtomicBool::new(false),
        vector_lost: AtomicBool::new(false),
        live: OnceLock::new(),
    });
    let fixture = Fixture::with_keeper_watch(Registers::new(store.clone()), None, Some(owner.clone()));
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let db_address = address(db);
    let (hot, writer) = fixture.log.seal(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None })
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.append(Lsn(at), vec![evidence_record(&at.to_be_bytes())]).await.unwrap();
    }
    let held_seal = fixture.log.seal_holding(&segment, Lsn(1)).await.unwrap();
    let live_seal = fixture.log.seal_holding(&segment, Lsn(4)).await.unwrap();
    assert_eq!(live_seal.previous_last, Lsn(3));
    assert!(owner.live.set(KeeperWatchEntry {
        sequence: 91, feed_key: segment.genesis.feed_key.clone().into(),
        genesis: Arc::new(segment.genesis.clone()), seal: live_seal, encoded_bytes: 1,
    }).is_ok());
    let log = fixture.heads.access.watch_log("pool").unwrap().unwrap();
    let observed = log.current_head(&db_address).await.unwrap();
    let database_id = query(db).database_id;
    let db_cursor = proto::PoolWatchDatabaseCursor {
        database_id: database_id.clone(),
        head: Some(super::pool_watch::wire_head(&observed, &db_address, &database_id).unwrap()),
        committed: Some(proto::Cut { database_id: database_id.clone(), position: 1, time_micros: Some(1) }),
        last: Some(seal_evidence(&segment.genesis, Some(&held_seal), proto::SealKind::Covering)),
    };

    let roots = GrantRoots::new(store, &rtdb_testkit::TestHostClock);
    let pool = Pool::new("pool");
    let key = NodeKey::generate().unwrap();
    let range = Scope::FeedKey { start: b"a".to_vec(), end: b"b".to_vec() };
    let definition = RootDefinition {
        maximum_scope: range.clone(),
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap()},
    };
    roots.edit(&Cell::new("cell"), &pool, 1, RootEdit::Register { root_id: "range-reader".into(), definition }).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let due = PoolSigner::new(2, &[1; 32]);
    let mut chain = due.issue("cell", "pool", [1; 16], [7; 32], now).unwrap();
    chain.root_id = "range-reader".into();
    chain.root_version = 1;
    chain.links[0].scope = range;
    let signature = key.signer().sign(&chain.signing_bytes(0).unwrap()).unwrap();
    chain.links[0].signatures = vec![Signature { key_id: None, signature }];
    let auth = Authenticator::open(
        AuthConfig::default(), MemoryBudget::new(1 << 20), Arc::new(rtdb_testkit::TestHostClock), Arc::new(NoHttp),
    ).await.unwrap();
    let principal = auth.authenticate_capability_chain(&serde_json::to_vec(&chain).unwrap(), Some([7; 32]), now).unwrap();
    let backend = HeadsRoute(Arc::clone(&fixture.heads)).bind(principal, None);
    let interval = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
    let through = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }).await.unwrap();
    let mark = |generation: u128, sequence| proto::KeeperSourcePosition {
        keeper_id: 31u128.to_be_bytes().to_vec().into(), generation: generation.to_be_bytes().to_vec().into(), sequence,
    };
    let mut after = through.clone();
    let held = &mut after.keeper_streams[0];
    held.owner_id = 17u128.to_be_bytes().to_vec().into();
    held.generation = 19u128.to_be_bytes().to_vec().into();
    held.seq = 90;
    held.source_vector = Some(proto::KeeperSourceVector { positions: vec![mark(9, 3)] });
    let mut floor = held.clone();
    floor.owner_id = 29u128.to_be_bytes().to_vec().into();
    floor.generation = 23u128.to_be_bytes().to_vec().into();
    floor.seq = 7;
    floor.source_vector = Some(proto::KeeperSourceVector { positions: vec![mark(9, 4), mark(10, 2)] });
    let request = proto::PoolHeadReplayRequest {
        pool: "pool".into(), interval: Some(interval.clone()), after: Some(after), through: Some(through),
        keeper_floor: Some(floor.clone()), continuation: None,
    };
    let watch = |position| proto::PoolWatchRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], position,
        databases: vec![db_cursor.clone()], ..Default::default()
    };
    assert_eq!(backend.pool_watch(watch(request.after.clone())).await, Err(Reason::CursorExpired(
        proto::refusal::CursorExpired { keeper_feed_floor: Some(floor.clone()), ..Default::default() },
    )));

    let first = backend.pool_head_replay(request.clone()).await.unwrap();
    assert_eq!(first.from, request.after);
    assert_eq!(first.through, request.through);
    let segment_id = Bytes::copy_from_slice(&segment.id.0.to_be_bytes());
    assert_eq!(first.changes[0].replay_segment_id, Some(segment_id.clone()));
    assert_eq!(first.changes[0].committed.as_ref().unwrap().position, 2);
    assert!(first.changes[0].cursor.is_none());
    assert!(first.changes[0].lifecycle.is_empty());
    assert!(first.repaired_keeper.is_none());
    use proto::pool_head_replay_page::Remainder;
    let Some(Remainder::Continuation(continuation)) = first.remainder else { panic!("expected keeper continuation") };
    let request = proto::PoolHeadReplayRequest { continuation: Some(continuation), ..request };

    let mut changed = request.clone();
    changed.keeper_floor.as_mut().unwrap().source_vector.as_mut().unwrap().positions[1] = mark(11, 2);
    assert!(backend.pool_head_replay(changed).await.is_err());
    owner.expired.store(true, Ordering::Relaxed);
    assert_eq!(backend.pool_head_replay(request.clone()).await, Err(Reason::PoolHeadReplayHistoryLoss(
        proto::refusal::PoolHeadReplayHistoryLoss { interval: Some(interval.clone()), floor: Vec::new(), keeper_floor: Some(floor.clone()) },
    )));
    owner.expired.store(false, Ordering::Relaxed);

    let last = backend.pool_head_replay(request.clone()).await.unwrap();
    assert_eq!(last.from, request.after);
    assert_eq!(last.through, request.through);
    assert_eq!(last.changes[0].replay_segment_id, Some(segment_id));
    assert_eq!(last.changes[0].committed.as_ref().unwrap().position, 3);
    assert!(last.changes[0].cursor.is_none());
    assert_eq!(last.remainder, Some(Remainder::Complete(Empty {})));
    assert_eq!(last.repaired_keeper, Some(floor.clone()));
    let mut repaired = request.after.clone().unwrap();
    repaired.keeper_streams[0] = last.repaired_keeper.unwrap();
    let resumed = backend.pool_watch(watch(Some(repaired))).await.unwrap();
    assert_eq!(resumed.position.unwrap().keeper_streams[0].seq, 91);
    let [change] = resumed.changes.as_slice() else { panic!("expected the first live advance after the repair") };
    assert_eq!(change.database_id, database_id);
    assert_eq!(change.committed.as_ref().unwrap().position, 4);
    let live = change.cursor.as_ref().unwrap().last.as_ref().unwrap();
    assert!(decode(live, None).unwrap().1.unwrap().reseals(&live_seal));

    owner.vector_lost.store(true, Ordering::Relaxed);
    let unbound = proto::KeeperFeedCursor { source_vector: None, ..floor };
    let expected = Reason::PoolHeadReplayHistoryLoss(proto::refusal::PoolHeadReplayHistoryLoss {
        interval: Some(interval.clone()), floor: Vec::new(), keeper_floor: Some(unbound.clone()),
    });
    assert_eq!(backend.pool_watch(watch(request.after.clone())).await, Err(expected.clone()));
    let mut rejected = request.after.clone().unwrap();
    rejected.keeper_streams[0] = unbound.clone();
    assert_eq!(backend.pool_watch(watch(Some(rejected))).await, Err(expected));
    let repair = proto::PoolHeadReplayRequest { keeper_floor: Some(unbound), continuation: None, ..request };
    assert!(matches!(backend.pool_head_replay(repair).await, Err(Reason::InvalidRequest(_))));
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
    assert!(matches!(after.value, Head::Cold(..)));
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
    assert!(matches!(fixture.log.head(&address(db)).await.unwrap().unwrap().value, Head::Cold(..)));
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
        assert!(matches!(fixture.log.head(&address(db)).await.unwrap().unwrap().value, Head::Cold(..)), "still parked");
    }
}

#[tokio::test]
async fn heads_refuses_a_retired_head_without_refusing_other_databases() {

    let fixture = Fixture::new();
    let awake = fixture.create("awake", 1).await;
    let cold = fixture.log.head(&address(awake)).await.unwrap().unwrap();
    let (_, writer) = fixture.log.seal(&address(awake), cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.expect("a hot seal");
    writer.append(Lsn(1), vec![evidence_record(b"one")]).await.unwrap();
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
    let writer = Seat::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    let first = 9i64.to_be_bytes();
    writer.append(Lsn(1), vec![evidence_record(&first)]).await.unwrap();
    writer.roll(writer.segment().id, None).await.unwrap();
    let first_roll = fixture.log.head(&address).await.unwrap().unwrap();
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    writer.append(Lsn(2), vec![evidence_record(&19i64.to_be_bytes())]).await.unwrap();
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
    assert_eq!(answer.frame_digest, Some(Bytes::copy_from_slice(&frame(&evidence_record(&first).bytes).unwrap().0)));
    let Some(Kind::Awake(awake)) = &answer.head else { panic!("expected an awake answer: {answer:?}") };
    assert_eq!(decode(awake.sealed.as_ref().unwrap(), None).unwrap().0.id(), first_roll.value.segment().unwrap().id);
    assert_eq!(fixture.take().1, BTreeMap::from([("get", 1)]));
    assert_eq!(fixture.log.head(&address).await.unwrap().unwrap(), replacement);
}

#[tokio::test]
async fn heads_reads_the_awake_restorable_floor_from_one_register_version() {
    use rtdb_log::restorable_floor::RestorableFloor;
    use proto::restorable_floor::Evidence;

    let fixture = Fixture::new();
    let db = fixture.create("awake", 1).await;
    let address = address(db);
    let log = fixture.logs.of(&Pool::new("pool")).unwrap().database(db.0);
    let cold = log.head().await.unwrap();
    let (hot, writer) = log.seal(cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.append(Lsn(1), vec![evidence_record(&9i64.to_be_bytes())]).await.unwrap();
    let seal = writer.committed_seal(Lsn(1)).unwrap();
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    let raised = log.raise_restorable_floor(log.observe_head().await.unwrap(),
        RestorableFloor { position: 1, time_micros: Some(9) }).await.unwrap();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put(&key, old, Condition::Matches(tag)).await.unwrap();
    *fixture.changing.after_get.lock().unwrap() = Some(new);
    fixture.take();

    let principal = reader(&["awake"]).await;
    let before = fixture.read(principal.clone(), &[query(db)]).await.pop().unwrap();
    assert!(matches!(before.head, Some(Kind::Awake(_))));
    assert_eq!(before.version, hot.version.0);
    let Evidence::Genesis(genesis) = before.restorable_floor.unwrap().evidence.unwrap() else { panic!("expected Genesis") };
    assert_eq!(genesis.segment_id.as_ref(), writer.segment().id.0.to_be_bytes().as_slice());
    assert_eq!(fixture.take().1, BTreeMap::from([("get", 1)]));

    let after = fixture.read(principal, &[query(db)]).await.pop().unwrap();
    assert!(matches!(after.head, Some(Kind::Awake(_))));
    assert_eq!(after.version, raised.version.0);
    assert_eq!(after.scope, before.scope);
    assert_eq!(after.cut, before.cut);
    assert_eq!(after.cut.unwrap().position, 0);
    let floor = after.restorable_floor.unwrap();
    assert_eq!(floor.cut.unwrap().position, 1);
    let Evidence::Exact(exact) = floor.evidence.unwrap() else { panic!("expected Exact") };
    assert_eq!(decode(&exact, None).unwrap(), (writer.segment().genesis.clone(), Some(seal)));
    assert_eq!(fixture.take().1, BTreeMap::from([("get", 1)]));
}

#[tokio::test]
async fn heads_reports_the_fork_cut_until_the_first_own_raise() {
    use crate::protocol::seal_evidence::verify_fork_birth;
    use proto::restorable_floor::Evidence;
    use rtdb_log::restorable_floor::RestorableFloor;
    use rtdb_history::lineage::{Birth, ForkOrigin, ForkPoint, ForkedBirth};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};
    use rtdb_log::sealed_frame::SealedBirth;

    let fixture = Fixture::new();
    let parent = fixture.create("parent", 1).await;
    let child = fixture.bind("child", 2).await;
    let pool = fixture.logs.of(&Pool::new("pool")).unwrap();
    let parent_log = pool.database(parent.0);
    let child_log = pool.database(child.0);
    let cold = parent_log.head().await.unwrap();
    let (_, writer) = parent_log.seal(cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.append(Lsn(1), vec![evidence_record(&5i64.to_be_bytes())]).await.unwrap();
    let root = Bytes::from_static(b"parent catalog");
    let checkpoint = writer.checkpoint(Lsn(1), root_digest(&root), Lsn(0)).await.unwrap();
    fixture.roots.0.lock().unwrap().push(FetchedRoot {
        bytes: root, db: address(parent), through: checkpoint.through, chain: checkpoint.chain,
        basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
    });
    let cold = child_log.adopt_fork(Bytes::from_static(b"inherited"),
        RootBasis::Fork { parent: Box::new(checkpoint), cap: Lsn(1) }).await.unwrap();
    let principal = reader(&["child"]).await;
    let pending = fixture.read(principal.clone(), &[query(child)]).await.pop().unwrap();
    assert!(matches!(pending.head, Some(Kind::Refusal(proto::Refusal { reason: Some(Reason::Unavailable(_)), .. }))));
    assert_eq!(child_log.head().await.unwrap(), cold);

    let (hot, writer) = child_log.seal(cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let at = Lsn(hot.value.recorded().0 + 1);
    let fork = ForkedBirth::new(child.0.into(), ForkOrigin::Branch {
        from: ForkPoint {
            cut: TimedCut { basis: Cut::new(parent.0.into_bytes(), 1), system_time: Timestamp(5) },
            filter: None,
        },
    }).unwrap();
    writer.append(at, vec![evidence_record_with_birth(b"birth", Some(Birth::Forked(fork)))]).await.unwrap();
    let birth = SealedBirth::from_batch(child_log.frame_batch(writer.segment(), at).await.unwrap()).unwrap();
    child_log.scoped_heads.as_ref().unwrap().publish_fork_birth(&birth).await.unwrap();
    let awake = fixture.read(principal.clone(), &[query(child)]).await.pop().unwrap();
    assert!(matches!(awake.head, Some(Kind::Awake(_))));
    let floor = awake.restorable_floor.unwrap();
    assert_eq!(floor.cut, Some(proto::Cut { database_id: query(child).database_id, position: 1, time_micros: Some(5) }));
    let Some(Evidence::ForkBirth(proof)) = floor.evidence else { panic!("expected the child's sealed birth") };
    assert_eq!(verify_fork_birth(&proof).unwrap(), fork);
    assert_eq!(awake.birth, Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(proof.clone())) }));

    let at = Lsn(at.0 + 1);
    writer.append(at, vec![evidence_record(&9i64.to_be_bytes())]).await.unwrap();
    let raised = child_log.raise_restorable_floor(child_log.observe_head().await.unwrap(),
        RestorableFloor { position: at.0, time_micros: Some(9) }).await.unwrap();
    let own = fixture.read(principal, &[query(child)]).await.pop().unwrap();
    assert!(matches!(own.head, Some(Kind::Awake(_))));
    assert_eq!(own.version, raised.version.0);
    assert_eq!(own.restorable_floor.unwrap().cut.unwrap().position, at.0);
    assert_eq!(own.birth, Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(proof)) }));
}

#[tokio::test]
async fn heads_reports_created_birth_before_and_after_restorable_floor_advances() {
    use crate::protocol::seal_evidence::verify_created_birth;
    use proto::restorable_floor::Evidence;
    use rtdb_log::restorable_floor::RestorableFloor;
    use rtdb_history::lineage::Birth;
    use rtdb_log::sealed_frame::SealedBirth;
    use rtdb_value::coord::WriterEpoch;

    let fixture = Fixture::new();
    let db = fixture.create("created", 1).await;
    let pool = fixture.logs.of(&Pool::new("pool")).unwrap();
    let log = pool.database(db.0);
    let cold = log.head().await.unwrap();
    let (hot, writer) = log.seal(cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let created = Birth::Created { database: db.0.into(), writer_epoch: WriterEpoch(hot.version.0) };
    writer.append(Lsn(1), vec![evidence_record_with_birth(b"birth", Some(created))]).await.unwrap();
    let birth = SealedBirth::from_batch(log.frame_batch(writer.segment(), Lsn(1)).await.unwrap()).unwrap();
    log.scoped_heads.as_ref().unwrap().publish_birth(&birth).await.unwrap();

    let principal = reader(&["created"]).await;
    let initial = fixture.read(principal.clone(), &[query(db)]).await.pop().unwrap();
    let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(proof)) }) = initial.birth else {
        panic!("expected signed created birth evidence");
    };
    let (verified, genesis) = verify_created_birth(&proof).unwrap();
    assert_eq!(verified, created.created().unwrap());
    assert_eq!(genesis.id(), writer.segment().id);
    let Some(Evidence::Genesis(start)) = initial.restorable_floor.unwrap().evidence else { panic!("expected Genesis floor") };
    assert_eq!(start.segment_id.as_ref(), writer.segment().id.0.to_be_bytes().as_slice());

    writer.append(Lsn(2), vec![evidence_record(&15i64.to_be_bytes())]).await.unwrap();
    log.raise_restorable_floor(log.observe_head().await.unwrap(),
        RestorableFloor { position: 2, time_micros: Some(15) }).await.unwrap();
    let after = fixture.read(principal, &[query(db)]).await.pop().unwrap();
    let floor = after.restorable_floor.unwrap();
    assert_eq!(floor.cut.unwrap().position, 2);
    assert!(matches!(floor.evidence, Some(Evidence::Exact(_))));
    assert_eq!(after.birth, Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(proof)) }));
}

#[tokio::test(start_paused = true)]
async fn heads_reports_the_declared_loss_successors_surviving_basis() {
    use logkeeper_contract::LossEvidence;
    use proto::restorable_floor::Evidence;
    use rtdb_store::directory::registers::named::{LossRecord, LossStage, SurvivingCut};

    let fixture = Fixture::new();
    let cell = Cell::new("cell");
    let pool = Pool::new("pool");
    let lost = fixture.create("orders", 1).await;
    let successor = Db(Uuid::from_u128(2));
    let log = fixture.logs.of(&pool).unwrap().database(lost.0);
    let (hot, writer) = log.seal(log.head().await.unwrap().version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.append(Lsn(1), vec![evidence_record(&5i64.to_be_bytes())]).await.unwrap();
    let root = Bytes::from_static(b"surviving catalog");
    let checkpoint = writer.checkpoint(Lsn(1), root_digest(&root), Lsn(0)).await.unwrap();
    fixture.roots.0.lock().unwrap().push(FetchedRoot {
        bytes: root, db: address(lost), through: checkpoint.through, chain: checkpoint.chain,
        basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
    });
    log.sibling(successor.0).adopt_fork(Bytes::from_static(b"successor catalog"),
        RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap: Lsn(1) }).await.unwrap();

    let names = fixture.registers.shared().named_records();
    let observed = names.named(&cell, lost).await.unwrap().unwrap();
    let surviving = SurvivingCut { position: 1, time_micros: Some(5) };
    let record = NamedRecord { loss: Some(LossRecord { successor, surviving, stage: LossStage::Pending }), ..observed.value };
    names.replace_named(&cell, lost, &observed.tag, &record).await.unwrap().applied().unwrap();
    names.create_named(&cell, successor, &NamedRecord { succeeds: Some(lost), ..NamedRecord::new("orders") })
        .await.unwrap().applied().unwrap();
    let keepers: Vec<_> = writer.segment().genesis.members[..2].iter().map(|member| member.keeper).collect();
    for keeper in &keepers { fixture.memory.stop(*keeper); }
    let ended = log.seal(hot.version, Next::End(Ending::Lost {
        evidence: LossEvidence { keepers, statement: Bytes::from_static(b"terminated") },
        durable: Some(checkpoint),
        successor: Some((pool_id(), address(successor).db)),
    })).await.unwrap().into_head();
    let observed = fixture.registers.control_records().name(&pool, "orders").await.unwrap().unwrap();
    fixture.registers.control_records().put_name(&pool, "orders", Some(&observed), &NameRecord::bound(successor)).await.unwrap();

    let answered = fixture.read(reader(&["orders"]).await, &[query(successor)]).await.pop().unwrap();
    assert!(matches!(answered.head, Some(Kind::Parked(_))));
    let floor = answered.restorable_floor.unwrap();
    assert_eq!(floor.cut, Some(proto::Cut { database_id: query(successor).database_id, position: 1, time_micros: Some(5) }));
    let Some(Evidence::DeclaredLoss(evidence)) = floor.evidence else { panic!("expected declared-loss evidence") };
    assert_eq!(evidence.surviving_prefix, Some(proto::Cut { database_id: query(lost).database_id, position: 1, time_micros: Some(5) }));
    let Head::End { basis, .. } = ended.value else { panic!("expected the lost predecessor's End") };
    assert_eq!(RootBasis::decode(&evidence.basis), Some(basis));
}

#[tokio::test]
async fn heads_reads_the_retained_exact_parked_seal_after_segment_drop() {
    use rtdb_cell::seal_history::SealHistory;
    use rtdb_unit_store::seal_archive::{Archive, SegmentRange};
    use rtdb_log::restorable_floor::RestorableFloor;
    use rtdb_testkit::memory_store::MemoryStore;

    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(&address, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let segment = writer.segment().clone();
    let bytes = 9i64.to_be_bytes();
    let end = writer.append(Lsn(1), vec![evidence_record(&bytes)]).await.unwrap();
    let seal = writer.committed_seal(Lsn(1)).unwrap();
    let root = Bytes::from_static(b"root at 1");
    let log = fixture.logs.of(&Pool::new("pool")).unwrap().database(db.0);
    let digest = frame(&evidence_record(&bytes).bytes).unwrap().0;
    let parked = log.seal_parked(hot.version, Next::Park { root: root.clone(), through: Lsn(1), chain: end.chain, last_masking: Lsn(0) },
        RecordedCut::parked(Some(9), digest)).await.unwrap();
    let checkpoint = parked.value.checkpoint().unwrap();
    let basis = RootBasis::Checkpoint(Box::new(checkpoint.clone()));
    fixture.roots.0.lock().unwrap().push(FetchedRoot { bytes: root.clone(), db: address.clone(), through: Lsn(1), chain: end.chain, basis: basis.clone() });
    let kept = WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) };
    fixture.registers.shared().parked_seals().keep_parked_seal(&Cell::new("cell"), db,
        &rtdb_store::directory::registers::parked_seal::ParkedSeal::Exact {
            writer_epoch: parked.version.0, sealed: kept.bytes().unwrap(),
        }).await.unwrap();
    fixture.log.drop_segment(&segment, checkpoint).await.unwrap();
    let store = Arc::new(MemoryStore::default());
    fixture.heads.attach_seal_history(SealHistory::new(store.clone(), "domain".into()));
    let record = evidence_record(&bytes);
    let opening = rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes).unwrap().opening;
    let pack = rtdb_log::seal_pack::encode(&segment.genesis, &[seal], &[opening]).unwrap();
    let archive = Archive::new(store.as_ref(), "domain", db.0);
    let pack = archive.keep(store.as_ref(), SegmentRange { first: 1, last: 1, segment: segment.id.0 }, pack).await.unwrap();
    archive.publish(pack).await.unwrap();
    let observed = log.observe_head().await.unwrap();
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    log.raise_restorable_floor(observed, RestorableFloor { position: 1, time_micros: Some(9) }).await.unwrap();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put(&key, old, Condition::Matches(tag)).await.unwrap();
    *fixture.changing.after_get.lock().unwrap() = Some(new);
    fixture.take();

    let principal = reader(&["parked"]).await;
    let heads = fixture.read(principal.clone(), &[query(db)]).await;
    assert_eq!(heads[0].version, parked.version.0);
    assert_eq!(heads[0].cut.as_ref().unwrap().time_micros, Some(9));
    assert_eq!(heads[0].frame_digest.as_deref(), Some(digest.as_slice()));
    let Some(Kind::Parked(evidence)) = &heads[0].head else { panic!("expected parked evidence: {heads:?}") };
    assert_eq!(evidence.root, root);
    assert_eq!(RootBasis::decode(&evidence.basis), Some(basis));
    let Some(proto::parked_head::Evidence::Exact(exact)) = &evidence.evidence else { panic!("expected Exact evidence") };
    assert_eq!(exact.kind, i32::from(proto::SealKind::Exact));
    assert_eq!(decode(exact, None).unwrap(), (kept.genesis.clone(), kept.seal));
    let floor = heads[0].restorable_floor.as_ref().unwrap();
    assert_eq!(floor.cut.as_ref().unwrap().position, 0);
    let Some(proto::restorable_floor::Evidence::Genesis(genesis)) = &floor.evidence else { panic!("expected Genesis evidence") };
    assert_eq!(genesis.segment_id.as_ref(), segment.id.0.to_be_bytes().as_slice());
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));

    let heads = fixture.read(principal, &[query(db)]).await;
    assert_eq!(heads[0].version, parked.version.0 + 1);
    assert_eq!(heads[0].scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch, parked.version.0);
    let floor = heads[0].restorable_floor.as_ref().unwrap();
    assert_eq!(floor.cut, heads[0].cut);
    let Some(proto::restorable_floor::Evidence::Exact(exact)) = &floor.evidence else { panic!("expected Exact floor evidence") };
    assert_eq!(decode(exact, None).unwrap(), (kept.genesis, kept.seal));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
}

#[tokio::test]
async fn heads_returns_fence_backed_evidence_that_cannot_anchor_a_batch() {
    use crate::protocol::seal_evidence::{verify_parked_exact, verify_parked_fence};

    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(&address, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let at = writer.unwrap().append(Lsn(1), vec![evidence_record(&9i64.to_be_bytes())]).await.unwrap().end;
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
    let log = fixture.logs.of(&Pool::new("pool")).unwrap().database(db.0);
    let checkpoint = verify_parked_fence(&heads[0], log.verifier.as_ref()).unwrap();
    assert_eq!(Some(&checkpoint), parked.value.checkpoint());
    assert!(verify_parked_exact(&heads[0]).is_err());
    assert_eq!(fixture.take().1, BTreeMap::from([("get", 1)]));

    use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};
    let route = HeadsRoute(fixture.heads.clone());
    let answer = route.bind(reader(&["parked"]).await, None).retained_footprint(vec![query(db)]).await.unwrap();
    let Some(Outcome::Footprint(footprint)) = &answer[0].outcome else { panic!("{answer:?}") };
    assert_eq!(footprint.head_version, parked.version.0);
    assert_eq!(footprint.cut.as_ref().unwrap().position, at.0);
    assert_eq!(footprint.restorable_floor.as_ref().unwrap().position, 0);
    assert_eq!(footprint.bound_reason, BoundReason::InventoryUnavailable as i32);
    assert_eq!(footprint.retained_bytes.as_ref().unwrap().bound, Some(Bound::Unknown(Empty {})));
    assert!(fixture.take().0.is_empty());
}

#[tokio::test]
async fn footprint_counts_the_birth_root_and_preserves_a_quarantined_entry() {
    use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};
    use rtdb_cell::head_access::FootprintInventory;
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, placed_roots::{ColdImage, put_birth_root}};
    use rtdb_store::directory::registers::quarantine::{QuarantineRecord, QuarantineStatus};

    let fixture = Fixture::new();
    let cell = rtdb_testkit::placed::TestCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(1)));
    fixture.heads.attach_footprint_inventory(FootprintInventory::new(cell.storage().clone()));
    let blank = fixture.bind("blank", 1).await;
    let birth = ColdImage::empty(DEFAULT_HISTORY_WINDOW).unwrap();
    put_birth_root(cell.storage().store().as_ref(), blank.0, &birth).await.unwrap();
    fixture.log.birth(&address(blank), logkeeper_contract::Birth::empty(address(blank).db, birth.root.clone())).await.unwrap();
    let quarantined = fixture.create("incident", 2).await;
    let incident = QuarantineRecord { genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending };
    fixture.registers.shared().quarantines().record(&Cell::new("cell"), quarantined, &incident).await.unwrap();
    let denied = fixture.create("private", 3).await;
    fixture.take();

    let route = HeadsRoute(fixture.heads.clone());
    let answer = route.bind(reader(&["blank", "incident"]).await, None)
        .retained_footprint(vec![query(quarantined), query(denied), query(blank)]).await.unwrap();
    let [incident, private, blank] = answer.as_slice() else { panic!("{answer:?}") };
    let Some(Outcome::Footprint(incident)) = &incident.outcome else { panic!("{incident:?}") };
    assert_eq!(incident.bound_reason, BoundReason::WriterQuarantined as i32);
    assert_eq!(incident.retained_bytes.as_ref().unwrap().bound, Some(Bound::Unknown(Empty {})));
    assert!(matches!(private.outcome.as_ref(), Some(Outcome::Refusal(proto::Refusal { reason: Some(Reason::Unauthorized(_)), .. }))));
    let Some(Outcome::Footprint(blank)) = &blank.outcome else { panic!("{blank:?}") };
    assert_eq!(blank.cut.as_ref().unwrap().position, 0);
    assert_eq!(blank.restorable_floor.as_ref().unwrap().position, 0);
    assert_eq!(blank.retained_bytes.as_ref().unwrap().bound, Some(Bound::Exact(birth.object().encode().unwrap().len() as u64)));
    assert!(fixture.take().0.is_empty());
}

#[tokio::test]
async fn footprint_counts_only_confirmed_catalog_storage_at_a_parked_cut() {
    use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};
    use rtdb_cell::head_access::FootprintInventory;
    use rtdb_fold_persisted::placed_roots::{ColdImage, ColdRoot, RootRef, root_object};
    use rtdb_log::restorable_floor::RestorableFloor;

    let fixture = Fixture::new();
    let cell = rtdb_testkit::placed::TestCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(1)));
    fixture.heads.attach_footprint_inventory(FootprintInventory::new(cell.storage().clone()));
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(&address, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
    let end = writer.unwrap().append(Lsn(1), vec![evidence_record(&9i64.to_be_bytes())]).await.unwrap();
    let root = ColdRoot::Root(RootRef {
        through: end.end, last_masking: Lsn(0), depth: 0,
        root_publish: rtdb_budget::kernel::RootPublish {
            frontier: rtdb_value::coord::Version(1), through: rtdb_value::coord::Lsn(1),
            root: [7; 32], codec: rtdb_format::FORMAT_VERSION.into(), chain: end.chain, fold: [8; 32],
            t_through: rtdb_value::timestamp::Timestamp(9), reader_lease_floor: rtdb_value::timestamp::Timestamp(0),
            writer_history_floor: 0,
        },
    }).encode().unwrap();
    let parked = fixture.log.seal(&address, hot.version, Next::Park { root, through: end.end, chain: end.chain, last_masking: Lsn(0) })
        .await.unwrap().into_head();
    let image = ColdImage::of_cold_head(&parked.value).unwrap();
    let stored = image.object().encode().unwrap();
    root_object(db.0, image.through).unwrap().write(cell.storage().store().as_ref(), stored.clone()).await.unwrap();
    fixture.take();

    let route = HeadsRoute(fixture.heads.clone());
    let backend = route.bind(reader(&["parked"]).await, None);
    let answer = backend.retained_footprint(vec![query(db)]).await.unwrap();
    let Some(Outcome::Footprint(footprint)) = &answer[0].outcome else { panic!("{answer:?}") };
    assert_eq!(footprint.head_version, parked.version.0);
    assert_eq!(footprint.cut.as_ref().unwrap().position, 1);
    assert_eq!(footprint.retained_bytes.as_ref().unwrap().bound, Some(Bound::LowerBound(stored.len() as u64)));
    assert!(fixture.take().0.is_empty());

    let log = fixture.logs.of(&Pool::new("pool")).unwrap().database(db.0);
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 1, time_micros: Some(9) })
        .await.unwrap();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put(&key, old, Condition::Matches(tag)).await.unwrap();
    *fixture.changing.after_get.lock().unwrap() = Some(new);

    let answer = backend.retained_footprint(vec![query(db)]).await.unwrap();
    let Some(Outcome::Footprint(footprint)) = &answer[0].outcome else { panic!("{answer:?}") };
    assert_eq!(footprint.head_version, parked.version.0);
    assert_eq!(footprint.bound_reason, BoundReason::HeadChanged as i32);
    assert_eq!(footprint.retained_bytes.as_ref().unwrap().bound, Some(Bound::Unknown(Empty {})));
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
    let writer = Seat::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    writer.append(Lsn(1), vec![evidence_record(b"before roll")]).await.unwrap();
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

#[tokio::test(start_paused = true)]
async fn row_prefix_pool_watch_delivers_cold_snapshot_resumes_and_resets_on_cursor_expiry() {
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_cell::pool_watch::row_feed::{
        RowChangesOutcome, RowDelta, RowFeedReader, RowKeySpace, RowOp, RowSelection, RowSnapshotCursor, RowSnapshotPage,
    };
    use rtdb_crypto::PublicKey;
    use rtdb_identity::NodeKey;
    use rtdb_trust::capability::{PoolSigner, RootDefinition, RootRule, Scope, Signature};
    use rtdb_log::feed_key::FeedInterval;
    use rtdb_value::id::TableRef;

    struct FakeRowFeed {
        databases: Vec<(Vec<u8>, uuid::Uuid)>,
        snapshot_rows: std::sync::Mutex<Vec<RowDelta>>,
        deltas_outcome: std::sync::Mutex<RowChangesOutcome>,
    }

    #[async_trait::async_trait]
    impl RowFeedReader for FakeRowFeed {
        async fn databases(
            &self, _pool: &str, intervals: &[FeedInterval], database: Option<uuid::Uuid>,
        ) -> rtdb_value::error::Result<Vec<(Vec<u8>, uuid::Uuid)>> {
            Ok(self.databases.iter()
                .filter(|(key, id)| intervals.iter().any(|range| range.contains(key)) && database.is_none_or(|db| db == *id))
                .cloned()
                .collect())
        }

        async fn snapshot(
            &self, _pool: &str, database: uuid::Uuid, selections: &[RowSelection], _after: Option<&RowSnapshotCursor>, _byte_budget: usize,
        ) -> rtdb_value::error::Result<Option<RowSnapshotPage>> {
            let rows: Vec<_> = self.snapshot_rows.lock().unwrap().iter()
                .filter(|row| row.database == database && selections.iter().any(|sel| row.row_key.starts_with(&sel.prefix)))
                .cloned()
                .collect();
            let cut_position = rows.iter().map(|row| row.position).max().unwrap_or(1);
            Ok(Some(RowSnapshotPage { cut_position, cut_time_micros: Some(100), rows, resume: None }))
        }

        async fn deltas(
            &self, _pool: &str, _database: uuid::Uuid, _selections: &[RowSelection], _after: u64,
        ) -> rtdb_value::error::Result<RowChangesOutcome> {
            Ok(self.deltas_outcome.lock().unwrap().clone())
        }
    }

    let store = Arc::new(MemoryStore::default());
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let roots = GrantRoots::new(store, &rtdb_testkit::TestHostClock);
    let pool = Pool::new("pool");
    let key = NodeKey::generate().unwrap();
    let range = Scope::FeedKey { start: b"a".to_vec(), end: b"z".to_vec() };
    let definition = RootDefinition {
        maximum_scope: range.clone(),
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap()},
    };
    roots.edit(&Cell::new("cell"), &pool, 1, RootEdit::Register { root_id: "range-reader".into(), definition }).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let due = PoolSigner::new(2, &[1; 32]);
    let mut chain = due.issue("cell", "pool", [1; 16], [7; 32], now).unwrap();
    chain.root_id = "range-reader".into();
    chain.root_version = 1;
    chain.links[0].scope = range;
    let signature = key.signer().sign(&chain.signing_bytes(0).unwrap()).unwrap();
    chain.links[0].signatures = vec![Signature { key_id: None, signature }];
    let auth = Authenticator::open(
        AuthConfig::default(), MemoryBudget::new(1 << 20), Arc::new(rtdb_testkit::TestHostClock), Arc::new(NoHttp),
    ).await.unwrap();
    let principal = auth.authenticate_capability_chain(&serde_json::to_vec(&chain).unwrap(), Some([7; 32]), now).unwrap();

    let db = fixture.create("machine", 0x6100_0000_0000_0000_0000_0000_0000_0001).await;
    let table = TableRef::new("bijection", "store");
    let fake = Arc::new(FakeRowFeed {
        databases: vec![(db.0.as_bytes().to_vec(), db.0)],
        snapshot_rows: std::sync::Mutex::new(vec![
            RowDelta {
                database: db.0, key_space: RowKeySpace::Data, table: table.clone(),
                row_key: b"m/seat-1".to_vec(), position: 3, time_micros: Some(100), ordinal: 0,
                op: RowOp::Put(b"active".to_vec()),
            },
            RowDelta {
                database: db.0, key_space: RowKeySpace::Data, table: table.clone(),
                row_key: b"other/seat-2".to_vec(), position: 3, time_micros: Some(100), ordinal: 1,
                op: RowOp::Put(b"hidden".to_vec()),
            },
        ]),
        deltas_outcome: std::sync::Mutex::new(RowChangesOutcome::Deltas {
            through: 4, through_time_micros: Some(200),
            deltas: vec![RowDelta {
                database: db.0, key_space: RowKeySpace::Data, table: table.clone(),
                row_key: b"m/seat-1".to_vec(), position: 4, time_micros: Some(200), ordinal: 0,
                op: RowOp::Delete,
            }],
        }),
    });
    fixture.heads.attach_row_feed_reader(fake.clone());

    let backend = HeadsRoute(Arc::clone(&fixture.heads)).bind(principal, None);
    let intervals = vec![proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"z")) }];
    let selections = vec![proto::RowFeedSelection {
        key_space: proto::RowKeySpace::Data as i32,
        prefix: Bytes::from_static(b"m/"),
        table: Some(proto::Table { schema: "bijection".into(), name: "store".into() }),
    }];

    // feed_position binds row_selections into the returned PoolWatchPosition.
    let baseline = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: intervals.clone(), row_selections: selections.clone(), database_id: None,
    }).await.unwrap();
    assert_eq!(baseline.row_selections, selections);

    // Cold start (position: None) returns the selected prefix snapshot with its continuation.
    let cold_page = backend.pool_watch(proto::PoolWatchRequest {
        pool: "pool".into(), intervals: intervals.clone(), position: None, databases: Vec::new(),
        row_selections: selections.clone(), database_id: None,
    }).await.unwrap();
    assert!(cold_page.snapshot_reset);
    assert!(cold_page.snapshot_complete);
    assert!(cold_page.changes.is_empty());
    assert_eq!(cold_page.row_changes.len(), 1);
    assert_eq!(cold_page.row_changes[0].row_key, Bytes::from_static(b"m/seat-1"));
    assert_eq!(cold_page.row_changes[0].op, Some(proto::row_change::Op::Put(Bytes::from_static(b"active"))));
    let continuation = cold_page.position.clone().unwrap();
    assert_eq!(continuation.row_selections, selections);
    assert_eq!(continuation.row_databases.len(), 1);
    assert_eq!(continuation.row_databases[0].through, 3);

    // Publish an update and verify resumed incremental RowChange delivery.
    fixture.create("tick-1", 0x6100_0000_0000_0000_0000_0000_0000_0002).await;
    let resumed = backend.pool_watch(proto::PoolWatchRequest {
        pool: "pool".into(), intervals: intervals.clone(), position: Some(continuation),
        databases: Vec::new(), row_selections: selections.clone(), database_id: None,
    }).await.unwrap();
    assert!(!resumed.snapshot_reset);
    assert!(resumed.snapshot_complete);
    assert_eq!(resumed.row_changes.len(), 1);
    assert_eq!(resumed.row_changes[0].row_key, Bytes::from_static(b"m/seat-1"));
    assert_eq!(resumed.row_changes[0].op, Some(proto::row_change::Op::Delete(Empty {})));
    let after_delta = resumed.position.clone().unwrap();
    assert_eq!(after_delta.row_databases[0].through, 4);

    // Cursor expiry / rescan returns a fresh selected prefix snapshot with its new continuation.
    *fake.deltas_outcome.lock().unwrap() = RowChangesOutcome::Rescan;
    *fake.snapshot_rows.lock().unwrap() = vec![RowDelta {
        database: db.0, key_space: RowKeySpace::Data, table: table.clone(),
        row_key: b"m/seat-2".to_vec(), position: 9, time_micros: Some(500), ordinal: 0,
        op: RowOp::Put(b"rebuilt".to_vec()),
    }];
    fixture.create("tick-2", 0x6100_0000_0000_0000_0000_0000_0000_0003).await;
    let reset = backend.pool_watch(proto::PoolWatchRequest {
        pool: "pool".into(), intervals: intervals.clone(), position: Some(after_delta),
        databases: Vec::new(), row_selections: selections.clone(), database_id: None,
    }).await.unwrap();
    assert!(reset.snapshot_reset);
    assert!(reset.snapshot_complete);
    assert_eq!(reset.row_changes.len(), 1);
    assert_eq!(reset.row_changes[0].row_key, Bytes::from_static(b"m/seat-2"));
    assert_eq!(reset.row_changes[0].op, Some(proto::row_change::Op::Put(Bytes::from_static(b"rebuilt"))));
    assert_eq!(reset.position.as_ref().unwrap().row_databases[0].through, 9);

    // A cold-start pool_feed subscription streams the snapshot page first and then waits quietly.
    let mut subscription = backend.subscribe_feed(proto::PoolWatchRequest {
        pool: "pool".into(), intervals, position: None, databases: Vec::new(),
        row_selections: selections, database_id: None,
    }, MemoryBudget::new(32 << 20)).await.unwrap();
    let first = subscription.next().await.unwrap().unwrap();
    assert!(first.snapshot_reset);
    assert!(first.snapshot_complete);
    assert_eq!(first.row_changes.len(), 1);
    assert_eq!(first.row_changes[0].row_key, Bytes::from_static(b"m/seat-2"));
}

#[tokio::test]
async fn sealed_changes_refuses_writer_epoch_unauthorized_and_unattached_reader() {
    let fixture = Fixture::new();
    let db = fixture.create("sealed", 9).await;
    let request = proto::SealedChangesRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        after: 0,
        through: None,
        ranges: vec![],
        projection: proto::ChangeProjection::Full.into(),
        limit_groups: 10,
        table: Some(proto::Table { schema: "public".into(), name: "bytes".into() }),
    };

    let bound_epoch = BoundHeads { heads: fixture.heads.clone(), principal: reader(&["sealed"]).await, writer_epoch: Some(1) };
    assert_eq!(bound_epoch.sealed_changes(request.clone()).await.err(), Some(Reason::Forbidden(Empty {})));

    let wrong_grant = BoundHeads { heads: fixture.heads.clone(), principal: reader(&["other"]).await, writer_epoch: None };
    assert_eq!(wrong_grant.sealed_changes(request.clone()).await.err(), Some(Reason::Unauthorized(Empty {})));

    let authorized = BoundHeads { heads: fixture.heads.clone(), principal: reader(&["sealed"]).await, writer_epoch: None };
    assert_eq!(authorized.sealed_changes(request.clone()).await.err(), Some(Reason::Unavailable(Empty {})));

    let missing_table = proto::SealedChangesRequest { table: None, ..request.clone() };
    assert_eq!(authorized.sealed_changes(missing_table).await.err(), Some(Reason::UnknownTable(Empty {})));

    let bad_id = proto::SealedChangesRequest { database_id: Bytes::from_static(b"short"), ..request };
    assert!(matches!(authorized.sealed_changes(bad_id).await.err(), Some(Reason::InvalidRequest(_))));
}

#[tokio::test]
async fn head_evidence_exposes_last_restore_and_seals_after_refuses_undone_intervals() {
    use logkeeper_contract::chain_base;
    use rtdb_cell::seal_history::SealHistory;
    use rtdb_log::frame_header::RestoredControlFields;
    use rtdb_testkit::memory_store::MemoryStore;
    use proto::seals_after_request::Start;

    let fixture = Fixture::new();
    let db = fixture.create("orders", 41).await;
    let db_address = address(db);
    let pool = Pool::new("pool");
    let store = Arc::new(MemoryStore::default());
    fixture.heads.attach_seal_history(SealHistory::new(store, "domain".into()));

    let (hot, writer) = fixture.log.seal(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None })
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.append(Lsn(at), vec![evidence_record(&at.to_be_bytes())]).await.unwrap();
    }
    let first_fields = RestoredControlFields {
        marker_position: 5,
        cap_position: 2,
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(2),
    };
    let (first_record, first_frame, first_opening) = restored_evidence_record(
        first_fields,
        [0xa1; 32],
        b"first restore plaintext",
    );
    writer.append(Lsn(5), vec![first_record]).await.unwrap();
    let seals = fixture.log.seals_after(&segment, Lsn(0), 5).await.unwrap();
    let log = fixture.logs.of(&pool).unwrap().database(db.0);
    let principal = reader(&["orders"]).await;
    let route = HeadsRoute(fixture.heads.clone()).bind(principal.clone(), None);
    let id = query(db).database_id;

    // Before any restore, HeadEvidence.last_restore is absent.
    let before_heads = route.heads(vec![query(db)]).await.unwrap();
    assert!(before_heads[0].last_restore.is_none());
    crate::protocol::validate::head_evidence(&proto::HeadsRequest { databases: vec![query(db)] }, &before_heads).unwrap();

    // Publish first restore: marker=5, cap=2 (undone interval (2, 5)).
    let first_restore = sealed_restore_from_singleton(&segment.genesis, seals[4], first_frame, first_opening);
    log.scoped_heads.as_ref().unwrap().publish_last_restore(&log.db, &first_restore).await.unwrap();

    let after_first_heads = route.heads(vec![query(db)]).await.unwrap();
    crate::protocol::validate::head_evidence(&proto::HeadsRequest { databases: vec![query(db)] }, &after_first_heads).unwrap();
    let observed_restore = after_first_heads[0].last_restore.as_ref().expect("last_restore present after restore");
    assert_eq!(observed_restore.marker, Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: Some(2) }));
    assert_eq!(observed_restore.cap, Some(proto::Cut { database_id: id.clone(), position: 2, time_micros: Some(2) }));
    assert!(observed_restore.sealed.is_some());
    assert!(observed_restore.frame.is_some());
    assert!(observed_restore.opening.is_some());

    let from_genesis = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&segment.genesis.id().0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&chain_base(segment.genesis.id())),
            position: 0,
        })),
        through: Some(proto::Cut { database_id: id.clone(), position: 2, time_micros: Some(2) }),
    };
    assert_eq!(route.seals_after(from_genesis.clone()).await.unwrap().entries.len(), 2, "positions at or below cap stay readable");

    let expected_first_undone = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: Some(2) }),
        cap: Some(proto::Cut { database_id: id.clone(), position: 2, time_micros: Some(2) }),
    });
    // `through` inside (2, 5) refuses Undone.
    let through_undone = proto::SealsAfterRequest {
        through: Some(proto::Cut { database_id: id.clone(), position: 4, time_micros: None }),
        ..from_genesis.clone()
    };
    assert_eq!(route.seals_after(through_undone).await, Err(expected_first_undone.clone()));
    // `start` inside (2, 5) refuses Undone.
    let start_undone = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::After(seal_evidence(&segment.genesis, Some(&seals[2]), proto::SealKind::Exact))),
        through: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
    };
    assert_eq!(route.seals_after(start_undone).await, Err(expected_first_undone));

    // Nested second restore: append 6 and Restored at 7, publish marker=7, cap=1, previous_marker=5.
    writer.append(Lsn(6), vec![evidence_record(&6_u64.to_be_bytes())]).await.unwrap();
    let second_fields = RestoredControlFields {
        marker_position: 7,
        cap_position: 1,
        cap_time_micros: Some(1),
        previous_marker: Some(5),
        restore_time_micros: Some(1),
    };
    let (second_record, second_frame, second_opening) = restored_evidence_record(
        second_fields,
        [0xa2; 32],
        b"second restore plaintext",
    );
    writer.append(Lsn(7), vec![second_record]).await.unwrap();
    let more = fixture.log.seals_after(&segment, Lsn(5), 2).await.unwrap();
    let second_restore = sealed_restore_from_singleton(&segment.genesis, more[1], second_frame, second_opening);
    log.scoped_heads.as_ref().unwrap().publish_last_restore(&log.db, &second_restore).await.unwrap();

    let after_second_heads = route.heads(vec![query(db)]).await.unwrap();
    crate::protocol::validate::head_evidence(&proto::HeadsRequest { databases: vec![query(db)] }, &after_second_heads).unwrap();
    let observed_second = after_second_heads[0].last_restore.as_ref().expect("last_restore updated");
    assert_eq!(observed_second.marker, Some(proto::Cut { database_id: id.clone(), position: 7, time_micros: Some(1) }));
    assert_eq!(observed_second.cap, Some(proto::Cut { database_id: id.clone(), position: 1, time_micros: Some(1) }));

    let expected_second_undone = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: id.clone(), position: 7, time_micros: Some(1) }),
        cap: Some(proto::Cut { database_id: id.clone(), position: 1, time_micros: Some(1) }),
    });
    // Previously readable cap position 2 and old marker 5 now both refuse Undone under (1, 7).
    assert_eq!(route.seals_after(from_genesis.clone()).await, Err(expected_second_undone.clone()));
    let at_old_marker = proto::SealsAfterRequest {
        through: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
        ..from_genesis.clone()
    };
    assert_eq!(route.seals_after(at_old_marker).await, Err(expected_second_undone));
    // Position 1 (at new cap) stays readable.
    let at_new_cap = proto::SealsAfterRequest {
        through: Some(proto::Cut { database_id: id, position: 1, time_micros: Some(1) }),
        ..from_genesis
    };
    assert_eq!(route.seals_after(at_new_cap).await.unwrap().entries.len(), 1);
}

#[tokio::test]
async fn moved_at_admission_returns_gone_moved_for_covered_credentials_and_unauthorized_for_uncovered() {
    use proto::{
        logical_census_entry::Outcome as CensusOutcome,
        refusal::{Effect, Gone, GoneCause, Rescope},
        retained_footprint_entry::Outcome as FootprintOutcome,
    };
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_crypto::PublicKey;
    use rtdb_identity::NodeKey;
    use rtdb_trust::capability::{PoolSigner, RootDefinition, RootRule, Scope, Signature};

    let store = Arc::new(MemoryStore::default());
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let moved = fixture.bind("moved", 101).await;
    let other = fixture.bind("other", 102).await;
    let born_in_dest = Db(Uuid::from_u128(103));
    let cell = Cell::new("cell");
    let source_pool = Pool::new("pool");
    let dest_pool = Pool::new("dest");
    fixture.registers.shared().named_records().create_named(&cell, born_in_dest, &NamedRecord::new("born-dest")).await.unwrap();
    fixture.registers.routes().put_route(&cell, "born-dest", None, &RouteRecord::new(dest_pool.clone(), Tier::default())).await.unwrap();
    fixture.registers.control_records().put_name(&dest_pool, "born-dest", None, &NameRecord::bound(born_in_dest)).await.unwrap();

    for db in [moved, other] {
        let image = rtdb_fold_persisted::placed_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        fixture.log.birth(&address(db), logkeeper_contract::Birth::empty(address(db).db, image.root)).await.unwrap();
    }
    let cold = fixture.log.head(&address(moved)).await.unwrap().unwrap();
    let expected_version = cold.version.0;
    let dest_pool_id = PoolId::new("dest").unwrap();
    fixture.log.seal(
        &address(moved), cold.version, Next::End(Ending::Moved { to: (dest_pool_id, address(moved).db), checkpoint: None }),
    ).await.unwrap();

    let expected_gone_refusal = proto::Refusal::new(
        Reason::Gone(Gone {
            cause: GoneCause::Moved.into(),
            current_scope: None,
            rescope: Some(Rescope { pool: Some("dest".into()), database_id: None, surviving_prefix: None }),
        }),
        crate::protocol::RefusalEffect::NotApplied,
    );
    assert_eq!(expected_gone_refusal.effect(), Effect::NotApplied);
    let expected_unauth_refusal = proto::Refusal::new(
        Reason::Unauthorized(Empty {}),
        crate::protocol::RefusalEffect::NotApplied,
    );

    // Before route rebind: heads with End(Moved) returns Gone(Moved) with destination for covered user, Unauthorized for uncovered.
    let route = HeadsRoute(fixture.heads.clone());
    let covered_heads = route.bind(reader(&["moved"]).await, None).heads(vec![query(moved)]).await.unwrap();
    assert_eq!(covered_heads[0].head, Some(Kind::Refusal(expected_gone_refusal.clone())));
    let uncovered_heads = route.bind(reader(&["other"]).await, None).heads(vec![query(moved)]).await.unwrap();
    assert_eq!(uncovered_heads[0].head, Some(Kind::Refusal(expected_unauth_refusal.clone())));

    // Rebind the directory to destination pool before the source reads the head.
    let prior_route = fixture.registers.routes().route(&cell, "moved").await.unwrap().unwrap();
    fixture.registers.routes().put_route(&cell, "moved", Some(&prior_route.tag), &RouteRecord::new(dest_pool.clone(), Tier::default())).await.unwrap();
    fixture.registers.control_records().put_name(&dest_pool, "moved", None, &NameRecord::bound(moved)).await.unwrap();

    let key = NodeKey::generate().unwrap();
    let roots = GrantRoots::new(store, &rtdb_testkit::TestHostClock);
    let pool_scope = Scope::Footprint { scope: Box::new(Scope::Pool) };
    roots.edit(&Cell::new("cell"), &source_pool, 1, RootEdit::Register { root_id: "billing".into(), definition: RootDefinition {
        maximum_scope: pool_scope.clone(),
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap()},
    }}).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(fixture.heads.pool_watch.get().unwrap().wall.now().as_micros());
    let auth = Authenticator::open(
        AuthConfig::default(), MemoryBudget::new(1 << 20), Arc::new(rtdb_testkit::TestHostClock), Arc::new(NoHttp),
    ).await.unwrap();
    let issue = |scope: Scope| {
        let mut chain = PoolSigner::new(1, &[1; 32]).issue("cell", "pool", *moved.0.as_bytes(), [7; 32], now).unwrap();
        chain.root_id = "billing".into();
        chain.links[0].scope = scope;
        let signature = key.signer().sign(&chain.signing_bytes(0).unwrap()).unwrap();
        chain.links[0].signatures = vec![Signature { key_id: None, signature }];
        auth.authenticate_capability_chain(&serde_json::to_vec(&chain).unwrap(), Some([7; 32]), now).unwrap()
    };

    let moved_key = rtdb_log::feed_key::at_birth(&[], moved.0);
    let mut moved_key_end = moved_key.clone();
    moved_key_end.push(0);
    let covered_by_db = issue(Scope::Footprint { scope: Box::new(Scope::DatabaseId { database_id: *moved.0.as_bytes() }) });
    let covered_by_feed = issue(Scope::Footprint { scope: Box::new(Scope::FeedKey { start: moved_key, end: moved_key_end }) });
    let covered_by_pool = issue(pool_scope);
    let uncovered_by_db = issue(Scope::Footprint { scope: Box::new(Scope::DatabaseId { database_id: *other.0.as_bytes() }) });
    let uncovered_by_feed = issue(Scope::Footprint { scope: Box::new(Scope::FeedKey { start: vec![0xff; 16], end: vec![0xff; 17] }) });

    let census_query = |db| proto::LogicalCensusQuery { database_id: query(db).database_id, expected_head_version: expected_version };

    for principal in [&covered_by_db, &covered_by_feed, &covered_by_pool] {
        let backend = route.bind(Arc::clone(principal), None);
        let fp = backend.retained_footprint(vec![query(moved)]).await.unwrap();
        assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(expected_gone_refusal.clone())));
        let census = backend.logical_census(vec![census_query(moved)]).await.unwrap();
        assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(expected_gone_refusal.clone())));
    }
    for principal in [&uncovered_by_db, &uncovered_by_feed] {
        let backend = route.bind(Arc::clone(principal), None);
        let fp = backend.retained_footprint(vec![query(moved)]).await.unwrap();
        assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(expected_unauth_refusal.clone())));
        let census = backend.logical_census(vec![census_query(moved)]).await.unwrap();
        assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(expected_unauth_refusal.clone())));
    }
    // A pool-scoped credential on the source pool never leaks a database born in another pool.
    let pool_backend = route.bind(covered_by_pool, None);
    let fp = pool_backend.retained_footprint(vec![query(born_in_dest)]).await.unwrap();
    assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(expected_unauth_refusal.clone())));
    let census = pool_backend.logical_census(vec![census_query(born_in_dest)]).await.unwrap();
    assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(expected_unauth_refusal)));
}

#[tokio::test]
async fn seals_after_refuses_starts_inside_undone_or_retired_history() {
    use proto::seals_after_request::Start;
    use rtdb_cell::seal_history::SealHistory;
    use rtdb_log::{frame_header::RestoredControlFields, restorable_floor::RestorableFloor};

    let fixture = Fixture::new();
    let db = fixture.create("orders", 42).await;
    let db_address = address(db);
    let pool = Pool::new("pool");
    let store = Arc::new(MemoryStore::default());
    fixture.heads.attach_seal_history(SealHistory::new(store, "domain".into()));

    let (hot, writer) = fixture.log.seal(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None })
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.append(Lsn(at), vec![evidence_record(&at.to_be_bytes())]).await.unwrap();
    }
    let fields = RestoredControlFields {
        marker_position: 5,
        cap_position: 2,
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(2),
    };
    let (restore_record, restore_frame, restore_opening) = restored_evidence_record(
        fields,
        [0xb1; 32],
        b"restore payload",
    );
    writer.append(Lsn(5), vec![restore_record]).await.unwrap();
    let seals = fixture.log.seals_after(&segment, Lsn(0), 5).await.unwrap();
    let log = fixture.logs.of(&pool).unwrap().database(db.0);
    let route = HeadsRoute(fixture.heads.clone()).bind(reader(&["orders"]).await, None);
    let id = query(db).database_id;

    let restore = sealed_restore_from_singleton(&segment.genesis, seals[4], restore_frame, restore_opening);
    log.scoped_heads.as_ref().unwrap().publish_last_restore(&log.db, &restore).await.unwrap();

    let expected_undone = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: Some(2) }),
        cap: Some(proto::Cut { database_id: id.clone(), position: 2, time_micros: Some(2) }),
    });
    let undone_after = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::After(seal_evidence(&segment.genesis, Some(&seals[2]), proto::SealKind::Exact))),
        through: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
    };
    assert_eq!(route.seals_after(undone_after).await, Err(expected_undone.clone()));
    let undone_genesis = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&segment.genesis.id().0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&chain_base(segment.genesis.id())),
            position: 3,
        })),
        through: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
    };
    assert_eq!(route.seals_after(undone_genesis).await, Err(expected_undone));

    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 5, time_micros: Some(2) }).await.unwrap();
    let expected_retired = Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
    });
    let retired_after = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::After(seal_evidence(&segment.genesis, Some(&seals[1]), proto::SealKind::Exact))),
        through: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
    };
    assert_eq!(route.seals_after(retired_after).await, Err(expected_retired.clone()));
    let retired_genesis = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&segment.genesis.id().0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&chain_base(segment.genesis.id())),
            position: 0,
        })),
        through: Some(proto::Cut { database_id: id, position: 5, time_micros: None }),
    };
    assert_eq!(route.seals_after(retired_genesis).await, Err(expected_retired));
}

#[tokio::test]
async fn two_restore_chain_verifies_back_to_birth_or_floor_and_rejects_tampering() {
    use proto::restore_chain_page::End;
    use rtdb_cell::seal_history::SealHistory;
    use rtdb_log::{frame_header::RestoredControlFields, restorable_floor::RestorableFloor};

    let fixture = Fixture::new();
    let db = fixture.create("orders", 43).await;
    let db_address = address(db);
    let pool = Pool::new("pool");
    let store = Arc::new(MemoryStore::default());
    fixture.heads.attach_seal_history(SealHistory::new(store.clone(), "domain".into()));

    let (hot, writer) = fixture.log.seal(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None })
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();

    for at in 1_u64..=3 {
        writer.append(Lsn(at), vec![evidence_record(&at.to_be_bytes())]).await.unwrap();
    }
    let first_record_salt = [0xc1; 32];
    let first_fields = RestoredControlFields {
        marker_position: 4,
        cap_position: 2,
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(2),
    };
    let (first_record, first_frame, first_opening) = restored_evidence_record(
        first_fields,
        first_record_salt,
        b"kept_name=secret-first-fork;row=tenant-secret-1",
    );
    writer.append(Lsn(4), vec![first_record]).await.unwrap();

    for at in 5_u64..=6 {
        writer.append(Lsn(at), vec![evidence_record(&at.to_be_bytes())]).await.unwrap();
    }
    let second_record_salt = [0xc2; 32];
    let second_fields = RestoredControlFields {
        marker_position: 7,
        cap_position: 1,
        cap_time_micros: Some(1),
        previous_marker: Some(4),
        restore_time_micros: Some(1),
    };
    let (second_record, second_frame, second_opening) = restored_evidence_record(
        second_fields,
        second_record_salt,
        b"kept_name=secret-second-fork;row=tenant-secret-2",
    );
    writer.append(Lsn(7), vec![second_record]).await.unwrap();

    let seals = fixture.log.seals_after(&segment, Lsn(0), 7).await.unwrap();
    let first_sealed = sealed_restore_from_singleton(&segment.genesis, seals[3], first_frame, first_opening);
    let second_sealed = sealed_restore_from_singleton(&segment.genesis, seals[6], second_frame, second_opening);
    rtdb_unit_store::receipt_seals::record_restore_opening(
        store.as_ref(), "domain", db.0, first_sealed.marker_position(), first_sealed.encode().unwrap().into(),
    ).await.unwrap();
    rtdb_unit_store::receipt_seals::record_restore_opening(
        store.as_ref(), "domain", db.0, second_sealed.marker_position(), second_sealed.encode().unwrap().into(),
    ).await.unwrap();

    let log = fixture.logs.of(&pool).unwrap().database(db.0);
    log.scoped_heads.as_ref().unwrap().publish_last_restore(&log.db, &first_sealed).await.unwrap();
    log.scoped_heads.as_ref().unwrap().publish_last_restore(&log.db, &second_sealed).await.unwrap();

    let id = query(db).database_id;
    let route = HeadsRoute(fixture.heads.clone()).bind(reader(&["orders"]).await, None);
    let denied = HeadsRoute(fixture.heads.clone()).bind(reader(&["other"]).await, None);

    // Authorization matches heads: unauthorized principal is refused Unauthorized.
    assert_eq!(
        denied.restore_chain(proto::RestoreChainRequest { database_id: id.clone(), from_marker: None }).await,
        Err(Reason::Unauthorized(Empty {})),
    );
    assert_eq!(
        route.restore_chain(proto::RestoreChainRequest { database_id: id.clone(), from_marker: Some(0) }).await,
        Err(Reason::InvalidRequest(Empty {})),
    );

    // HeadEvidence.last_restore carries the authenticated opening of the newest restore and never leaks record salt or plaintext.
    let heads = route.heads(vec![query(db)]).await.unwrap();
    crate::protocol::validate::head_evidence(&proto::HeadsRequest { databases: vec![query(db)] }, &heads).unwrap();
    let last_restore = heads[0].last_restore.as_ref().unwrap();
    let (verified_head_restore, _) = crate::protocol::seal_evidence::verify_restored_opening(
        &id, last_restore.sealed.as_ref().unwrap(), last_restore.frame.as_ref().unwrap(), last_restore.opening.as_ref().unwrap(),
    ).unwrap();
    assert_eq!(verified_head_restore, second_fields);
    let opening_bytes = last_restore.opening.as_ref().unwrap().encode_to_vec();
    assert!(!opening_bytes.windows(32).any(|w| w == second_record_salt));
    assert!(!opening_bytes.windows(b"secret-second-fork".len()).any(|w| w == b"secret-second-fork"));
    assert_ne!(last_restore.opening.as_ref().unwrap().salt.as_ref(), second_record_salt.as_slice());

    // restore_chain returns both openings back to End::Birth and verifies end to end.
    let full_req = proto::RestoreChainRequest { database_id: id.clone(), from_marker: None };
    let page = route.restore_chain(full_req.clone()).await.unwrap();
    crate::protocol::validate::restore_chain_reply(&full_req, &page).unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.end, Some(End::Birth(Empty {})));
    let (verified_chain, end) = crate::protocol::seal_evidence::verify_restore_chain_page(
        &id,
        crate::protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
        &page,
    ).unwrap();
    assert_eq!(verified_chain, vec![second_fields, first_fields]);
    assert_eq!(end, crate::protocol::seal_evidence::VerifiedChainEnd::Birth);

    // Starting at the earlier marker returns the remaining tail back to End::Birth.
    let tail_req = proto::RestoreChainRequest { database_id: id.clone(), from_marker: Some(4) };
    let tail = route.restore_chain(tail_req.clone()).await.unwrap();
    crate::protocol::validate::restore_chain_reply(&tail_req, &tail).unwrap();
    assert_eq!(tail.entries.len(), 1);
    assert_eq!(tail.end, Some(End::Birth(Empty {})));
    assert_eq!(
        crate::protocol::seal_evidence::verify_restore_chain_page(
            &id,
            crate::protocol::seal_evidence::RestoreChainStart::FromMarker(4),
            &tail,
        ),
        Ok((vec![first_fields], crate::protocol::seal_evidence::VerifiedChainEnd::Birth)),
    );
    assert_eq!(
        crate::protocol::seal_evidence::verify_restore_chain_page(
            &id,
            crate::protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
            &tail,
        ),
        Err(crate::protocol::seal_evidence::SealRefused::Discontinuous),
    );

    let mut after_birth = page.clone();
    after_birth.entries.push(page.entries[1].clone());
    assert_eq!(
        crate::protocol::seal_evidence::verify_restore_chain_page(
            &id,
            crate::protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
            &after_birth,
        ),
        Err(crate::protocol::seal_evidence::SealRefused::Discontinuous),
    );
    assert!(crate::protocol::validate::restore_chain_reply(&full_req, &after_birth).is_err());

    // Tampering previous_marker or appending an extra byte to plaintext fails verification.
    let mut tampered_prev = page.clone();
    tampered_prev.entries[0].opening.as_mut().unwrap().previous_marker = Some(3);
    assert!(crate::protocol::seal_evidence::verify_sealed_restore(&id, &tampered_prev.entries[0]).is_err());
    assert!(crate::protocol::validate::restore_chain_reply(&full_req, &tampered_prev).is_err());

    let mut tampered_plaintext = page.clone();
    let mut extra = tampered_plaintext.entries[0].opening.as_ref().unwrap().plaintext.to_vec();
    extra.push(0);
    tampered_plaintext.entries[0].opening.as_mut().unwrap().plaintext = Bytes::from(extra);
    assert!(crate::protocol::seal_evidence::verify_sealed_restore(&id, &tampered_plaintext.entries[0]).is_err());
    assert!(crate::protocol::validate::restore_chain_reply(&full_req, &tampered_plaintext).is_err());

    // A chain skipping a link or omitting `end` fails verification.
    let mut skipped_link = page.clone();
    skipped_link.entries.pop();
    assert!(crate::protocol::validate::restore_chain_reply(&full_req, &skipped_link).is_err());
    let mut missing_end = page.clone();
    missing_end.end = None;
    assert!(crate::protocol::validate::restore_chain_reply(&full_req, &missing_end).is_err());

    // Raising the restorable floor above marker 4 ends the chain with typed End::Floor carrying authenticated floor evidence.
    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 6, time_micros: Some(6) }).await.unwrap();
    let floored_page = route.restore_chain(full_req.clone()).await.unwrap();
    crate::protocol::validate::restore_chain_reply(&full_req, &floored_page).unwrap();
    assert_eq!(floored_page.entries.len(), 1);
    let Some(End::Floor(floor)) = &floored_page.end else {
        panic!("expected typed End::Floor, got {:?}", floored_page.end);
    };
    assert_eq!(floor.cut.as_ref().map(|cut| cut.position), Some(6));
    assert!(floor.evidence.is_some());

    // An evidence-less End::Floor is refused.
    let mut no_evidence_floor = floored_page.clone();
    let Some(End::Floor(bad_floor)) = no_evidence_floor.end.as_mut() else { unreachable!() };
    bad_floor.evidence = None;
    assert!(crate::protocol::validate::restore_chain_reply(&full_req, &no_evidence_floor).is_err());

    let mut tampered_heads = heads.clone();
    tampered_heads[0].last_restore.as_mut().unwrap().opening.as_mut().unwrap().previous_marker = None;
    assert!(crate::protocol::validate::head_evidence(&proto::HeadsRequest { databases: vec![query(db)] }, &tampered_heads).is_err());
}
