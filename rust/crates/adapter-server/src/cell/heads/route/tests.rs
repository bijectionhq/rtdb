use rtdb_value::labels::DecisionVisibility;
use rtdb_trust::capability::{PoolSigner as TestPoolSigner, SignerCustody};
use rtdb_trust::rights::{Right, RightSet};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::Duration;

use logkeeper::{Condition, KeeperSet, Log, LogConfig, MemoryRegisters, RegisterError, Objects, Tag, head_key};
use logkeeper_contract::{
    BoxFuture, CellId, DbRef, EMPTY_CHAIN, Ending, FetchedRoot, Head, IdentityVerifier, Lsn, Next, NodeId, PoolId, Record, Refusal,
    RootBasis, RootFetch, Scope, Writer as _, chain_base, root_digest,
};
use logkeeper_testkit::{CountingPort, CountingRegisters, MemoryKeepers, MemorySegmentKeys};
use prost::Message as _;
use rtdb_adapter_protocol::seal_evidence::decode;
use rtdb_history::writer_evidence::VerifiedSeal;
use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PasswordHash};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::records::NamedRecord;
use rtdb_cell::records::NameRecord;
use rtdb_cell::PoolLogs;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_cell::registers::Registers;
use rtdb_log::{PoolLog, append_capacity::AppendKind, seat::Seat, scoped_head::{RecordedCut, ScopedHeadRegisters}};
use rtdb_log::writer_seal::WriterSeal;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;

fn footprint_query(database: Db) -> FootprintQuery {
    FootprintQuery::Database(DatabaseId(database.0.into_bytes()))
}

const Q: Duration = Duration::from_millis(1000);

fn cell_id() -> CellId { CellId::new("cell").unwrap() }

fn pool_id() -> PoolId { logkeeper_testkit::test_pool("pool") }

fn address(db: Db) -> DbRef { rtdb_log::log_address::db_ref(&Scope { cell: cell_id(), pool: pool_id() }, db.0) }

struct RouteLogs {
    log: Arc<Log>,
    scoped_heads: Arc<ScopedHeadRegisters>,
    verifier: Arc<dyn IdentityVerifier>,
    destination: Arc<std::sync::OnceLock<PoolLog>>,
}

#[async_trait::async_trait]
impl PoolLogs for RouteLogs {
    async fn of(&self, pool: &Pool) -> Result<PoolLog> {
        if let Some(destination) = self.destination.get()
            && pool.as_str() == destination.scope.pool.name.as_str()
        {
            return Ok(destination.clone());
        }
        Ok(PoolLog::new(Arc::clone(&self.log), Arc::clone(&self.verifier), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id(), pool: pool_id() })
            .with_scoped_heads(Arc::clone(&self.scoped_heads)))
    }
}

struct ChangingRegisters {
    inner: MemoryRegisters,
    after_get: std::sync::Mutex<Option<Bytes>>,
    reads: std::sync::atomic::AtomicUsize,
}

impl Objects for ChangingRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let observed = self.inner.get(key).await?;
            let next = self.after_get.lock().unwrap().take();
            if let Some(next) = next {
                let (_, tag) = observed.as_ref().unwrap();
                self.inner.put_if(key, next, Condition::Matches(tag.clone())).await?;
            }
            Ok(observed)
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        self.inner.put_if(key, bytes, condition)
    }
}

impl rtdb_log::scoped_head::FeedKeyLookup for ChangingRegisters {
    fn feed_key<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, std::result::Result<Vec<u8>, RegisterError>> {
        Box::pin(async move { Ok(db.db.0.to_be_bytes().to_vec()) })
    }
}

#[derive(Default)]
struct EmptyAdvanceSource {
    reads: std::sync::atomic::AtomicUsize,
    waits: std::sync::atomic::AtomicUsize,
    advance: tokio::sync::Notify,
    elapsed: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl rtdb_cell::pool_feed::KeeperAdvanceSource for EmptyAdvanceSource {
    fn admits_replay_bounds(&self, after: &rtdb_cell::pool_feed::RangeCursor, through: &rtdb_cell::pool_feed::RangeCursor) -> bool {
        after == through && after.at.as_slice() == 0u64.to_be_bytes().as_slice()
    }

    async fn lookup(
        &self,
        selection: &[rtdb_log::feed_key::FeedInterval],
    ) -> std::result::Result<Vec<rtdb_cell::pool_feed::RangeRef>, Refusal> {
        let range_id = rtdb_cell::pool_feed::RangeId {
            interval: selection[0].clone(),
            birth_view: 1,
        };
        Ok(vec![rtdb_cell::pool_feed::RangeRef {
            start_cursor: rtdb_cell::pool_feed::RangeCursor {
                range_id: range_id.clone(),
                at: 0u64.to_be_bytes().to_vec(),
            },
            range_id,
        }])
    }

    async fn read(
        &self,
        cursor: &rtdb_cell::pool_feed::RangeCursor,
        _limit: usize,
    ) -> std::result::Result<rtdb_cell::pool_feed::RangePage, rtdb_cell::pool_feed::ReadRangeError> {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(rtdb_cell::pool_feed::RangePage {
            complete_through_us: None,
            entries: Vec::new(),
            end: rtdb_cell::pool_feed::RangePageEnd::More { next_cursor: cursor.clone() },
        })
    }

    async fn replay(
        &self,
        cursor: &rtdb_cell::pool_feed::RangeCursor,
        _span: &rtdb_cell::pool_feed::ReplaySpan<'_>,
    ) -> std::result::Result<rtdb_cell::pool_feed::ReplayOutcome, rtdb_cell::pool_feed::ReadRangeError> {
        Ok(rtdb_cell::pool_feed::ReplayOutcome::Page {
            examined: 0,
            page: rtdb_cell::pool_feed::RangePage {
                complete_through_us: None,
                entries: Vec::new(),
                end: rtdb_cell::pool_feed::RangePageEnd::More { next_cursor: cursor.clone() },
            },
        })
    }

    async fn await_advance(
        &self,
        _cursor: &rtdb_cell::pool_feed::RangeCursor,
        bound: std::time::Duration,
    ) -> std::result::Result<rtdb_cell::pool_feed::AdvanceWait, rtdb_cell::pool_feed::ReadRangeError> {
        self.waits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        use rtdb_cell::pool_feed::AdvanceWait;
        Ok(tokio::select! {
            _ = self.advance.notified() => AdvanceWait::Advanced,
            _ = self.elapsed.notified() => AdvanceWait::Elapsed,
            _ = tokio::time::sleep(bound) => AdvanceWait::Elapsed,
        })
    }
}

fn evidence_record(segment: logkeeper_contract::SegmentId, bytes: &[u8]) -> Record {
    evidence_record_with_birth(segment, bytes, None)
}

fn evidence_record_with_birth(segment: logkeeper_contract::SegmentId, bytes: &[u8], birth: Option<rtdb_history::lineage::Birth>) -> Record {
    evidence_record_at(segment, bytes, birth, Default::default())
}

fn evidence_record_at(
    segment: logkeeper_contract::SegmentId,
    bytes: &[u8], birth: Option<rtdb_history::lineage::Birth>, coordinates: rtdb_history::frame_header::FrameCoordinates,
) -> Record {
    use rtdb_history::frame_header::{ContinuingHeader, FrameHeader, ContinuingTime, FrameOpening, hiding_digest, record_leaf};
    let time = <[u8; 8]>::try_from(bytes).ok().map_or(ContinuingTime::Untimed, |bytes| {
        ContinuingTime::Committed(rtdb_value::timestamp::Timestamp(i64::from_be_bytes(bytes)))
    });
    let salt = [6; 32];
    let digest = hiding_digest(&salt, bytes);
    let header = match birth {
        Some(birth) => FrameHeader::Genesis { segment, birth, coordinates, digest },
        None => FrameHeader::Continuing(ContinuingHeader { segment, idle_rounds: Vec::new(), time, coordinates, digest, commitment: None }),
    };
    let opening = FrameOpening { header, record_leaf: record_leaf(&salt, bytes) };
    let commit = opening.commitment().unwrap();
    let bytes = rtdb_log::segment_log::commitment::StoredFrame { opening, ciphertext: b"fixture ciphertext" }.encode().unwrap();
    Record::plain(bytes, commit)
}

fn restored_evidence_record(
    segment: logkeeper_contract::SegmentId,
    fields: rtdb_history::frame_header::RestoredControlFields,
    record_salt: [u8; 32],
    plaintext: &[u8],
) -> (Record, rtdb_history::frame_header::FrameOpening, rtdb_history::frame_header::RestoredRecordOpening) {
    use rtdb_history::frame_header::{ContinuingHeader, FrameHeader, ContinuingTime, FrameOpening, RestoredRecordOpening, hiding_digest, record_leaf, restore_open_salt};
    let restore_opening = RestoredRecordOpening {
        fields,
        salt: restore_open_salt(&record_salt),
    };
    let header = FrameHeader::Continuing(ContinuingHeader { segment, idle_rounds: Vec::new(),
        time: ContinuingTime::Untimed,
        coordinates: rtdb_history::frame_header::FrameCoordinates::aligned_at(fields.marker_position, fields.marker_version).unwrap(),
        digest: hiding_digest(&record_salt, plaintext),
        commitment: Some(rtdb_history::frame_header::HeaderCommitment::Restore(restore_opening.digest().unwrap())),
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
    frame_opening: rtdb_history::frame_header::FrameOpening,
    opening: rtdb_history::frame_header::RestoredRecordOpening,
) -> rtdb_log::sealed_frame::SealedRestore {
    let witness = WriterSeal { genesis: genesis.clone(), seal: Some(seal) };
    let batch = rtdb_log::sealed_frame::SealedFrames::open(witness.clone(), vec![frame_opening]).unwrap();
    let [frame] = <[rtdb_log::sealed_frame::FrameProof; 1]>::try_from(batch.frames).unwrap();
    rtdb_log::sealed_frame::SealedRestore { sealed: witness, frame, opening }
}

/// A principal that may read the databases named in `grants` and no others.
pub(super) async fn reader(grants: &[&str]) -> Arc<Principal> {
    configured_reader(grants, rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadProtected))).await
}

async fn footprint_reader(grants: &[&str]) -> Arc<Principal> {
    configured_reader(grants, rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadFootprint).with(Right::ReadProtected))).await
}

async fn configured_reader(grants: &[&str], grant: rtdb_auth::PolicyGrant) -> Arc<Principal> {
    let auth = Authenticator::open(AuthConfig::UserList {
        users: [("reader".into(), PasswordHash::bcrypt("secret").unwrap())].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("reader".into(), grants.iter().map(|name| (name.to_string(), grant.clone())).collect())].into(),
    }, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
    auth.verify_password("reader", "secret").await.unwrap()
}

#[tokio::test]
async fn pool_feed_is_scoped_to_its_configured_pool() {
    let fixture = Fixture::new();
    let access = &fixture.heads.access;
    assert!(access.feed_verifier("pool").await.unwrap().is_some());
    assert!(access.feed_verifier("another").await.unwrap().is_none());
    assert!(access.pool_feed("another").is_none());
}

/// A pool's log over counting keepers and a counting head register, and the directory's registers beside it.
struct Fixture {
    memory: MemoryKeepers,
    keepers: Arc<CountingPort>,
    head_registers: Arc<CountingRegisters>,
    logs: Arc<dyn PoolLogs>,
    destination: Arc<std::sync::OnceLock<PoolLog>>,
    log: Arc<Log>,
    scoped_heads: Arc<ScopedHeadRegisters>,
    changing: Arc<ChangingRegisters>,
    feed: Arc<rtdb_cell::pool_feed::PoolFeed>,
    registers: Registers,
    heads: Arc<NodeHeads>,
    roots: Arc<WatchRoots>,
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
        Self::with_registers(Registers::in_memory())
    }

    fn with_registers(registers: Registers) -> Self {
        Self::with_root_fetch(registers, None)
    }

    fn with_root_fetch(registers: Registers, root_fetch: Option<Arc<dyn RootFetch>>) -> Self {
        Self::with_advance_source(registers, root_fetch, Arc::new(EmptyAdvanceSource::default()))
    }

    fn with_advance_source(
        registers: Registers,
        root_fetch: Option<Arc<dyn RootFetch>>,
        source: Arc<dyn rtdb_cell::pool_feed::KeeperAdvanceSource>,
    ) -> Self {
        let memory = MemoryKeepers::new(3, 3, u64::try_from(Q.as_millis()).unwrap()).in_cell(cell_id()).unwrap();
        let keepers = CountingPort::new(memory.port([1; 32], NodeId(1), cell_id(), pool_id()));
        let changing = Arc::new(ChangingRegisters { inner: MemoryRegisters::new(), after_get: Default::default(), reads: Default::default() });
        let head_registers = CountingRegisters::new(changing.clone());
        let scoped_heads = Arc::new(ScopedHeadRegisters::new(head_registers.clone()));
        let segment_keys = Arc::new(MemorySegmentKeys::new());
        let roots = Arc::new(WatchRoots::default());
        let root_fetch = root_fetch.unwrap_or_else(|| roots.clone());
        let log = Arc::new(Log::new(
            keepers.clone(), scoped_heads.clone(), segment_keys.clone(), KeeperSet::new(memory.members()),
            cell_id(), pool_id(), LogConfig::new(Q), memory.identities(), Arc::clone(&root_fetch),
        ).unwrap());
        scoped_heads.bind_log(&log, Scope { cell: cell_id(), pool: pool_id() }, root_fetch, Some(|_| Ok(None)));
        let feed = Arc::new(rtdb_cell::pool_feed::PoolFeed::new(source));
        let destination = Arc::new(std::sync::OnceLock::new());
        let logs: Arc<dyn PoolLogs> = Arc::new(RouteLogs {
            log: Arc::clone(&log), scoped_heads: Arc::clone(&scoped_heads), verifier: memory.identities(),
            destination: Arc::clone(&destination),
        });
        let heads = NodeHeads::new(HeadAccess::new(
            registers.clone(), Arc::clone(&logs), Some((Pool::new("pool"), Arc::clone(&feed))), Cell::new("cell"),
        ), &rtdb_history::frame_facts::AlignedFacts);
        let source = rtdb_cell::grant_roots::GrantSource::new(registers.shared().clone(), Cell::new("cell"), Pool::new("pool"));
        let effects = rtdb_effects::system::effects();
        let follower = rtdb_trust::trust_roots::follower::TrustRootFollower::new(Arc::clone(effects.monotonic()), source, SeedCustody(1));
        heads.attach_pool_watch("pool".into(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), follower.freshness());
        let rotations = rtdb_cell::grant_roots::GrantRotations::new(registers.shared().clone(), Cell::new("cell"), Pool::new("pool"));
        drop(tokio::spawn(follower.follow(rotations, CancellationToken::new())));
        Self { memory, keepers, head_registers, logs, destination, log, scoped_heads, changing, feed, registers, heads, roots }
    }

    fn add_destination(&self, pool: &Pool) -> PoolLog {
        use rtdb_log::keeper::{LogTier, Placement};
        let cell = cell_id();
        let pool = logkeeper_testkit::test_pool(pool.as_str());
        let port = self.memory.port([2; 32], NodeId(2), cell.clone(), pool.clone());
        let tier = LogTier::new(port, self.head_registers.clone(), Placement::Static(self.memory.members()),
            cell.clone(), pool.clone(), Q.as_millis() as u64, LogConfig::new(Q), self.memory.identities(),
            Arc::new(MemorySegmentKeys::new()), self.roots.clone()).unwrap();
        let log = PoolLog::new(tier.log().unwrap(), self.memory.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell, pool })
            .with_scoped_heads(tier.scoped_heads());
        assert!(self.destination.set(log.clone()).is_ok());
        log
    }

    async fn bind(&self, name: &str, n: u128) -> Db {
        self.bind_with_birth_access(name, n, Some(rtdb_database::attached::TenantAccess::Open)).await
    }

    async fn bind_with_birth_access(&self, name: &str, n: u128, birth_access: Option<rtdb_database::attached::TenantAccess>) -> Db {
        let (cell, pool, db) = (Cell::new("cell"), Pool::new("pool"), Db(Uuid::from_u128(n)));
        self.registers.control_records().create_named(&cell, db, &NamedRecord { birth_access, ..NamedRecord::new(name) }).await.unwrap();
        self.registers.control_records().claim_route(&cell, name, &pool, db, true).await.unwrap();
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
        Arc::clone(&self.heads).bind(principal, None).heads(queries.iter().map(|query| DatabaseId::from_slice(&query.database_id).unwrap().into()).collect()).await.unwrap()
    }

}

#[tokio::test]
async fn default_closed_heads_hide_unprovisioned_databases_from_routes_and_sealed_reads() {
    let fixture = Fixture::with_root_fetch(Registers::in_memory(), None);
    let database = DatabaseId::from(fixture.bind_with_birth_access("orders", 1, None).await.0);
    let access = rtdb_database::attached::TenantAccess::for_local(
        rtdb_value::names::CellName::try_from("cell".to_owned()).unwrap(), "other",
    ).unwrap();
    let denied = DatabaseId::from(fixture.bind_with_birth_access("other", 3, Some(access)).await.0);
    let absent = DatabaseId::from(Uuid::from_u128(2));
    let bound = fixture.heads.clone().bind(reader(&["orders", "other"]).await, None);
    let hidden = gone(GoneCause::Unspecified);
    assert_eq!(bound.database_route(database).await.unwrap_err(), hidden);
    assert_eq!(bound.database_route(absent).await.unwrap_err(), hidden);
    assert_eq!(bound.database_route(denied).await.unwrap_err(), hidden);
    assert_eq!(bound.sealed_read_scope(database.uuid()).await.unwrap_err(), hidden);
    assert_eq!(bound.sealed_read_scope(absent.uuid()).await.unwrap_err(), hidden);
    assert_eq!(bound.sealed_read_scope(denied.uuid()).await.unwrap_err(), hidden);
}

#[tokio::test]
async fn database_routes_refuse_public_and_label_scoped_grants_with_the_same_typed_feature() {
    let fixture = Fixture::new();
    let database = DatabaseId::from(fixture.bind("orders", 1).await.0);
    let read = RightSet::only(Right::Read);
    let labels = rtdb_value::labels::LabelScope { read: [b"private".to_vec()].into(), ..Default::default() };
    for grant in [
        rtdb_auth::PolicyGrant::rights(read),
        rtdb_auth::PolicyGrant::scoped(read.with(Right::ReadProtected), labels),
    ] {
        let bound = fixture.heads.clone().bind(configured_reader(&["orders"], grant).await, None);
        assert_eq!(bound.database_route(database).await.unwrap_err(),
            Reason::Unsupported(proto::refusal::Unsupported { feature: rtdb_auth::ROW_VISIBILITY.into() }));
        assert_ne!(bound.sealed_read_scope(database.uuid()).await.unwrap().1, rtdb_value::labels::ReaderScope::Unrestricted);
    }
}

#[tokio::test]
async fn a_parent_read_grant_cannot_open_the_childs_fork_filter() {
    let fixture = Fixture::new();
    fixture.bind("parent", 1).await;
    let child = fixture.bind("child", 2).await;
    let backend = BoundHeads { heads: fixture.heads.clone(), principal: reader(&["parent"]).await, writer_epoch: None };
    let child = DatabaseId(child.0.into_bytes());
    assert_eq!(backend.fork_filter_opening(child).await, Err(Reason::Unauthorized(Default::default())));
}

#[tokio::test]
async fn the_fork_filter_exchange_opens_a_signed_birth_then_refuses_after_erasure() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom, durable_roots::{ColdImage, put_birth_root, recovery::Won}};
    use crate::test_support::hosted_cell::HostedCell;
    use {rtdb_history::fork_filter::ForkFilter, rtdb_value::{coord::TimedCut as Cut, timestamp::Timestamp}};

    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let storage = cell.storage();
    let registers = Registers::in_memory();
    let fixture = Fixture::with_root_fetch(registers, Some(storage.parent_roots()));
    let parent = fixture.bind("parent", 1).await.0;
    let child = fixture.bind("child", 2).await.0;
    fixture.heads.attach_fork_filter_reader(ForkFilterReader::new(Pool::new("pool"), storage.clone()));
    let mut pool = fixture.logs.of(&Pool::new("pool")).await.unwrap();
    pool.limits = rtdb_log::CellLimits::from_quiet_ms(Q.as_millis() as u64, 64 << 20, 1 << 20);
    let log = pool.database(parent);
    let root = ColdImage::empty(DEFAULT_HISTORY_WINDOW).unwrap();
    put_birth_root(storage.buffers().object_store().as_ref(), parent, &root, None).await.unwrap();
    let created = log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, root.root.clone())).await.unwrap();
    let (head, writer) = log.heads.seal(logkeeper_contract::SealEnvelope::new(&log.db, created.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let database = storage.writer_database(parent).await.unwrap();
    database.open_writer(Won {
        log, writer: writer.unwrap(), version: head.version, root, tail: Vec::new(),
    }).await.unwrap();
    let epoch = database.adapter_writer().await.unwrap().epoch;
    let table = rtdb_typed::model::TableName::new("app", "rows").unwrap();
    let (submitted, _) = database.adapter_submit(epoch, [1; 32], rtdb_typed::submit::Submit {
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(parent.into_bytes())).bytes(),
        retry_key: vec![1; 16], guards: Vec::new(),
        ops: vec![
            rtdb_typed::submit::Mutation::Define(rtdb_typed::model::TableDef {
                table: table.clone(),
                columns: vec![rtdb_typed::model::ColumnDef {
                    name: "v".to_owned(), ty: rtdb_typed::model::ColumnType::Utf8, nullable: true, backfill: None,
                }],
                indexes: Vec::new(), valid_time: false, expires: false, place_by: None,
            }),
            rtdb_typed::submit::Mutation::Put {
                table,
                row: rtdb_typed::submit::PutRow {
                    bound_debits: Default::default(),
                    id: b"k".to_vec(), place: b"public".to_vec(), units: Default::default(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: [("v".to_owned(), rtdb_typed::submit::Term::Value(rtdb_typed::model::Value::Utf8("value".to_owned())))].into(),
                },
            },
        ],
        alternative: None,
        within: None,
    }, rtdb_typed::submit::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let cut = Cut { basis: submitted.basis, system_time: submitted.system_time };
    let parked = database.park_cold().await.unwrap();
    database.seal_parked(parked).await.unwrap();
    let parent_reader = storage.reader_database(parent).await.unwrap();
    let origin = parent_reader.cold_fork_point(child, ForkFrom::Position(cut.basis.position())).await.unwrap();
    let filter = ForkFilter::new(vec![
        rtdb_history::fork_filter::ForkFilterEntry::new(rtdb_value::id::TableRef::new("app", "rows"), rtdb_value::place::Selector::Family(b"private account".to_vec()), None).unwrap(),
        rtdb_history::fork_filter::ForkFilterEntry::new(
            rtdb_value::id::TableRef::new("app", "rows"), rtdb_value::place::Selector::Places([b"public".to_vec()].into()),
            Some(rtdb_history::fork_filter::ForkIdRange::new(b"/".to_vec(), None).unwrap()),
        ).unwrap(),
    ]).unwrap();
    let root = parent_reader.filtered_birth(child, &origin, DEFAULT_HISTORY_WINDOW, &filter, cut, None).await.unwrap();
    put_birth_root(storage.buffers().object_store().as_ref(), child, &root, None).await.unwrap();
    let log = pool.database(child);
    let created = log.adopt_fork(root.root.clone(), root.basis.clone()).await.unwrap();
    let (head, writer) = log.heads.seal(logkeeper_contract::SealEnvelope::new(&log.db, created.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let database = storage.writer_database(child).await.unwrap();
    database.open_writer(Won {
        log: log.clone(), writer: writer.unwrap(), version: head.version, root, tail: Vec::new(),
    }).await.unwrap();
    let signed = log.scoped_heads.as_ref().unwrap().fork_birth(&log.db).await.unwrap().unwrap();
    let birth = rtdb_adapter_protocol::seal_evidence::fork_birth(&signed).unwrap();
    let backend = BoundHeads { heads: fixture.heads, principal: reader(&["child"]).await, writer_epoch: None };
    let child_id = DatabaseId(child.into_bytes());
    let opening = backend.fork_filter_opening(child_id).await.unwrap();
    assert_eq!(rtdb_adapter_protocol::seal_evidence::verify_fork_filter_opening(&birth, &opening).unwrap(), filter);

    let (_, ciphertext) = log.fork_birth_ciphertext().await.unwrap().unwrap();
    let keys = rtdb_unit_store::record_payload::RecordKeys::new(
        storage.units().keys().clone(), rtdb_keys::names::LineageId(parent.into_bytes()), child,
    );
    keys.puncture(rtdb_history::frame_header::FrameAddress::birth(signed.witness.genesis.base), &ciphertext).await.unwrap();
    assert!(log.fork_birth_ciphertext().await.unwrap().is_some());
    assert_eq!(backend.fork_filter_opening(child_id).await,
        Err(Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: None })));
}

#[test]
fn a_split_feed_head_carries_only_the_ordered_child_digests() {
    use prost::Message;
    use rtdb_cell::pool_feed::HeadObservation;
    use rtdb_history::lineage::{fork_filter_digest};
    use rtdb_history::fork_filter::ForkFilter;
    use super::pool_watch::wire_head;

    let parent = address(Db(Uuid::from_u128(1)));
    let child = address(Db(Uuid::from_u128(2)));
    let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"private split filter").unwrap();
    let digest = fork_filter_digest(&[4; 32], &filter).unwrap();
    let observed = HeadObservation::from_parts(logkeeper_contract::Versioned {
        version: logkeeper_contract::HeadVersion(3),
        pool: parent.pool.clone(),
        value: Head::End {
            end: Lsn(4), root: None, chain: [0; 32], basis: RootBasis::Empty, last_masking: Lsn(0),
            cause: logkeeper_contract::EndCause::Split { successors: vec![(child, digest)] },
        },
        annex: Bytes::new(),
    }, 2, logkeeper_contract::HeadVersion(3), RecordedCut::parked(Some(40), [7; 32]));
    let entry = wire_head(&observed, &parent, &Bytes::copy_from_slice(&parent.db.0.to_be_bytes())).unwrap();
    let encoded = entry.encode_to_vec();
    let clear = b"private split filter";
    assert!(!encoded.windows(clear.len()).any(|window| window == clear));
    let Some(proto::pool_watch_head::Head::Ended(ended)) = entry.head else { panic!("expected an ended head") };
    let Some(proto::pool_watch_ended::Cause::Split(split)) = ended.cause else { panic!("expected a split end") };
    assert_eq!(split.successors[0].child.as_ref().unwrap().filter_digest.as_ref(), digest.as_slice());
}

#[tokio::test]
async fn pool_watch_round_trips_a_terminal_head_with_its_segment_genesis() {
    use super::pool_watch::{cursor_head, wire_head};
    use logkeeper_contract::{EndCause, Ending, HeadVersion};
    use rtdb_cell::pool_feed::HeadObservation;

    let fixture = Fixture::new();
    let database = fixture.create("orders", 1).await;
    let db = address(database);
    let head = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db, HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_head();
    let end = Next::End(Ending::Terminal { expected_end: Lsn(0), memo: Bytes::new() });
    let read_log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(database.0);
    let ended = read_log.seal_terminal_at(head.version, end, Bytes::from(serde_json::json!({"predecessor": head.version.0}).to_string())).await.unwrap().into_head();
    let expected = ended.value.clone();
    let observation = HeadObservation::from_parts(ended.clone(), head.version.0, ended.version, RecordedCut::default());
    let id = Bytes::copy_from_slice(database.0.as_bytes());
    let cursor = proto::PoolWatchDatabaseCursor {
        database_id: id.clone(), head: Some(wire_head(&observation, &db, &id).unwrap()), ..Default::default()
    };
    let verifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    assert_eq!(cursor_head(&verifier, &db, &cursor).unwrap(), Some(expected));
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
async fn the_root_set_is_answered_to_any_caller_and_carries_only_public_verification_material() {
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_trust::access::{ASSIGNMENT_ROOT, AssignmentRoot};
    use rtdb_trust::capability::{PoolSigner, RootCeiling, RootRule, RootVersions};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let grants = GrantRoots::new(store, Cell::new("cell"));
    let watch = fixture.heads.pool_watch.get().unwrap();
    let signer = PoolSigner::new(1, &[1; 32]);
    let assignment = AssignmentRoot::new(PoolSigner::new(1, &[9; 32]).slot().key().clone());
    grants.activate_signer(&Pool::new("pool"), 1, &SeedCustody(1)).await.unwrap();
    grants.genesis(&assignment).await.unwrap();
    watch.roots.roots_rotated(RootVersions { cell: 1, signer: 1 });
    watch.roots.for_version(RootVersions { cell: 1, signer: 1 }).await.unwrap();

    let pool = Pool::new("pool");
    let set = fixture.heads.grant_roots(&pool).unwrap();
    assert_eq!(set.version, 1, "the cell root set version a chain under the assignment root names");
    let ids: Vec<_> = set.roots.iter().map(|root| root.root_id.as_str()).collect();
    assert_eq!(ids, ["pool-signer", ASSIGNMENT_ROOT]);
    assert_eq!(set.roots[0].version, 1);
    assert_eq!(serde_json::from_slice::<RootRule>(&set.roots[0].rule).unwrap(), signer.slot().rule());
    assert_eq!(serde_json::from_slice::<RootCeiling>(&set.roots[0].maximum_scope).unwrap(), signer.slot().ceiling());
    assert_eq!(set.roots[1].version, 1);
    assert_eq!(serde_json::from_slice::<RootRule>(&set.roots[1].rule).unwrap(), RootRule::Single { key: assignment.key().clone() });
    assert_eq!(serde_json::from_slice::<RootCeiling>(&set.roots[1].maximum_scope).unwrap(), AssignmentRoot::ceiling());

    for root in &set.roots {
        let rule: serde_json::Value = serde_json::from_slice(&root.rule).unwrap();
        assert!(rule.as_object().unwrap().keys().all(|field| ["kind", "key", "k", "keys"].contains(&field.as_str())), "{rule}");
        let scope: serde_json::Value = serde_json::from_slice(&root.maximum_scope).unwrap();
        assert!(scope.as_object().unwrap().keys().all(|field| ["coverage", "rights"].contains(&field.as_str())), "{scope}");
    }
    let encoded = set.encode_to_vec();
    for seed in [[1u8; 32], [9u8; 32]] {
        assert!(!encoded.windows(32).any(|window| window == seed), "no signing seed is answered");
    }

    assert_eq!(fixture.heads.grant_roots(&Pool::new("elsewhere")), Err(Reason::Forbidden(Empty {})),
        "a node answers its own pool's set only");
    watch.roots.roots_rotated(RootVersions { cell: 2, signer: 1 });
    assert!(fixture.heads.grant_roots(&pool).is_err(), "a superseded set is never answered");
}

#[tokio::test]
async fn footprint_grant_admits_only_retained_footprint_within_its_database() {
    use proto::retained_footprint_entry::Outcome;
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::{
        capability::{Chain, Coverage, DUE_TICKET_MICROS, LabelCoverage, Leaf, RootCeiling, RootRef, RootRule, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_value::names::{CellName, RootId};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let allowed = fixture.bind("orders", 1).await;
    let denied = fixture.bind("other", 2).await;
    for db in [allowed, denied] {
        let image = rtdb_fold_persisted::durable_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        fixture.log.birth(&address(db), logkeeper_contract::Birth::empty(address(db).db, image.root)).await.unwrap();
    }
    let birth_key = rtdb_log::feed_key::at_birth(&[], allowed.0);
    let coverage = Coverage::Database { id: *allowed.0.as_bytes(), birth_key, labels: LabelCoverage::All };
    let rights = RightSet::only(Right::ReadFootprint);
    let key = NodeKey::generate().unwrap();
    let root_id = RootId::try_from("billing".to_owned()).unwrap();
    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { coverage: coverage.clone(), rights: rights.with(Right::Read) },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let wall_now = watch.wall.now();
    let now = rtdb_value::timestamp::Timestamp(wall_now.as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = Leaf {
        cell: cell.clone(),
        root: RootRef::Operator(root_id),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: KeyDigest::from([7; 32]),
        coverage: coverage.clone(),
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let raw = chain.encode_cbor();
    assert!(auth.admit_capability_chain(&raw, rtdb_crypto::ConnectionProof::Anonymous, rtdb_auth::ChainBearer::KeyOnly, &watch.roots, wall_now).is_err());
    assert!(auth.admit_capability_chain(&raw, rtdb_crypto::ConnectionProof::Keyed([8; 32]), rtdb_auth::ChainBearer::KeyOnly, &watch.roots, wall_now).is_err());
    let principal = auth.admit_capability_chain(&raw, rtdb_crypto::ConnectionProof::Keyed([7; 32]), rtdb_auth::ChainBearer::KeyOnly, &watch.roots, wall_now).unwrap();
    assert!(principal.authorize_whole("orders", Right::Read).is_err());
    let route = fixture.heads.clone();
    let bound = route.bind(principal.clone(), None);
    let table = proto::Table { schema: "app".into(), name: "orders".into() };
    let heads_reply = bound.heads(vec![DatabaseId(allowed.0.into_bytes()).into()]).await.unwrap();
    assert!(matches!(
        heads_reply[0].head.as_ref(),
        Some(proto::head_evidence::Head::Refusal(proto::Refusal { reason: Some(Reason::Unauthorized(_)), .. }))
    ));
    let changes = proto::SealedChangesRequest {
        database_id: query(allowed).database_id, limit_groups: 10,
        interests: vec![proto::Interest { id: 1, target: Some(proto::interest::Target::Selection(proto::Selection { table: Some(table), ..Default::default() })) }],
        ..Default::default()
    };
    assert!(matches!(bound.sealed_changes(changes.try_into().unwrap()).await, Err(Reason::Unauthorized(_))));
    let malformed = Bytes::from_static(&[0; 15]);
    let request = proto::RetainedFootprintRequest {
        databases: vec![query(allowed), proto::HeadQuery { database_id: malformed.clone(), incarnation_name: None }, query(denied)],
    };
    let reply = crate::verbs::retained_footprint(&bound, request).await.unwrap();
    let Some(proto::retained_footprint_reply::Outcome::Read(answer)) = reply.outcome else { panic!("{reply:?}") };
    let answer = answer.databases;
    assert_eq!(answer.len(), 3);
    assert_eq!(answer[0].database_id, query(allowed).database_id);
    assert_eq!(answer[1].database_id, malformed);
    assert_eq!(answer[2].database_id, query(denied).database_id);
    assert!(matches!(answer[0].outcome.as_ref(), Some(Outcome::Footprint(_))));
    assert!(matches!(answer[1].outcome.as_ref(), Some(Outcome::Refusal(proto::Refusal { reason: Some(Reason::InvalidRequest(_)), .. }))));
    assert!(matches!(answer[2].outcome.as_ref(), Some(Outcome::Refusal(proto::Refusal { reason: Some(Reason::Unauthorized(_)), .. }))));
    let current = fixture.log.head(&address(allowed)).await.unwrap().unwrap().version.0;
    let lookup = |db, expected_head_version| CensusQuery {
        database: DatabaseId::from_slice(&query(db).database_id).unwrap(),
        expected_head_version: std::num::NonZeroU64::new(expected_head_version).unwrap(),
    };
    let entries = bound.logical_census(vec![lookup(allowed, current), lookup(denied, current)]).await.unwrap();
    use proto::logical_census_entry::Outcome as CensusOutcome;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].database_id, query(allowed).database_id);
    assert_eq!(entries[1].database_id, query(denied).database_id);
    let Some(CensusOutcome::Census(census)) = entries[0].outcome.as_ref() else {
        panic!("expected census outcome: {:?}", entries[0].outcome);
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
    assert!(matches!(entries[1].outcome.as_ref(), Some(CensusOutcome::Refusal(proto::Refusal { reason: Some(Reason::Unauthorized(_)), .. }))));

    let entries = bound.logical_census(vec![lookup(allowed, current + 1)]).await.unwrap();
    assert!(matches!(entries[0].outcome.as_ref(), Some(CensusOutcome::HeadChanged(changed))
        if changed.current_head_version == current && changed.held.is_none()
            && changed.register_version == 1 && changed.register_digest.len() == 32
            && changed.current_cut == Some(proto::Cut { database_id: query(allowed).database_id, position: 0, time_micros: None })));
    let read_only = Leaf { rights: RightSet::only(Right::Read), ..leaf };
    let signed = Signed::sign(&read_only, key.signer().as_ref()).unwrap();
    let raw = Chain::single_leaf(read_only.cell.clone(), read_only.root.clone(), 1, signed).unwrap().encode_cbor();
    let configured = footprint_reader(&["orders"]).await;
    let beside = auth.admit_capability_chain(
        &raw, rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::ChainBearer::Account(configured.proved_account().unwrap()), &watch.roots, wall_now,
    ).unwrap();
    let empty_labels = configured_reader(&["orders"], rtdb_auth::PolicyGrant::scoped(
        RightSet::only(Right::Read), rtdb_value::labels::LabelScope::default(),
    )).await;
    let not_applied = proto::Refusal::new(Reason::Unauthorized(Default::default()), rtdb_adapter_protocol::RefusalEffect::NotApplied);
    for denied_principal in [beside, empty_labels] {
        let denied = route.bind(denied_principal, None);
        let census = denied.logical_census(vec![lookup(allowed, current)]).await.unwrap();
        assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(not_applied.clone())));
        let footprint = denied.retained_footprint(vec![footprint_query(allowed)]).await.unwrap();
        assert_eq!(footprint[0].outcome, Some(Outcome::Refusal(not_applied.clone())));
        let id = DatabaseId(allowed.0.into_bytes());
        assert_eq!(denied.retained_floor(id).await, Err(Reason::Unauthorized(Default::default())));
        assert_eq!(denied.restorable_floors(id).await, Err(Reason::Unauthorized(Default::default())));
    }
    let backend = route.bind(principal, None);
    assert_eq!(route.grant_roots(&Pool::new("pool")).unwrap().version, 1);
    assert_eq!(backend.heads(vec![DatabaseId(allowed.0.into_bytes()).into()]).await.unwrap()[0].head, Some(refused(Reason::Unauthorized(Default::default()))));
}

#[tokio::test]
async fn a_crash_after_recording_the_restore_releases_only_the_saved_successor_on_retry() {
    private_restore_retry().await;
}


async fn private_restore_retry() {
    use logkeeper::{Condition, RegisterError, Objects, Tag};
    use logkeeper_contract::{BoxFuture, HeadVersion, Refusal};
    use rtdb_fold_persisted::durable_roots::{ColdImage, recovery::Won};
    use rtdb_log::{DatabaseLog, scoped_head::decode_head_record};
    use rtdb_value::coord::TerminalCut;
    use crate::test_support::hosted_cell::HostedCell;
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_value::timestamp::Timestamp;
    use std::sync::{Mutex, atomic::{AtomicI64, Ordering}};

    #[derive(Default)]
    struct PausePublication {
        inner: MemoryRegisters,
        after: Mutex<Option<HeadVersion>>,
    }

    impl Objects for PausePublication {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            self.inner.get(key)
        }

        fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            Box::pin(async move {
                if let Some(head) = decode_head_record(&bytes).filter(|head| matches!(head.head, Head::Cold(..))) {
                    let mut after = self.after.lock().unwrap();
                    if after.is_some_and(|predecessor| head.version > predecessor) {
                        after.take();
                        return Err(RegisterError::Busy);
                    }
                }
                self.inner.put_if(key, bytes, condition).await
            })
        }
    }

    let store = Arc::new(PausePublication::default());
    let db = Uuid::from_u128(42);
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(db).await;
    let storage = cell.storage().clone();
    let memory = MemoryKeepers::new(3, 3, Q.as_millis() as u64).in_cell(cell_id()).unwrap();
    let scope = Scope { cell: cell_id(), pool: pool_id() };
    let keys = Arc::new(MemorySegmentKeys::new());
    let connect = |node| {
        let registers = Arc::new(ScopedHeadRegisters::new(store.clone()).with_frame_facts(&rtdb_history::frame_facts::AlignedFacts));
        let roots = storage.parent_roots();
        let log = Arc::new(Log::new(
            memory.port([node; 32], NodeId(u128::from(node)), cell_id(), pool_id()),
            registers.clone(), keys.clone(), KeeperSet::new(memory.members()), cell_id(), pool_id(),
            LogConfig::new(Q), memory.identities(), roots.clone(),
        ).unwrap());
        registers.bind_log(&log, scope.clone(), roots, None);
        let limits = rtdb_log::CellLimits::from_quiet_ms(Q.as_millis() as u64, 64 << 20, 1 << 20);
        PoolLog::new(log, memory.identities(), limits, scope.clone()).with_scoped_heads(registers).database(db)
    };
    let log: DatabaseLog = connect(1);
    let registers = log.scoped_heads.as_ref().unwrap();
    let birth = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
    let cold = log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, birth.root.clone())).await.unwrap();
    let (hot, writer) = log.heads.seal(logkeeper_contract::SealEnvelope::new(&log.db, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let database = storage.writer_database(db).await.unwrap();
    database.open_writer(Won {
        log: log.clone(), writer: writer.unwrap(), version: hot.version, root: birth, tail: Vec::new(),
    }).await.unwrap();
    let scope_epoch = database.adapter_writer().await.unwrap().epoch;
    let table = rtdb_typed::model::TableName::new("app", "rows").unwrap();
    let order = |key, mutation| rtdb_typed::submit::Submit {
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(db.into_bytes())).bytes(),
        retry_key: vec![key; 16], guards: Vec::new(), ops: vec![mutation], alternative: None, within: None,
    };
    let define = rtdb_typed::submit::Mutation::Define(rtdb_typed::model::TableDef {
        table: table.clone(),
        columns: vec![rtdb_typed::model::ColumnDef {
            name: "v".to_owned(), ty: rtdb_typed::model::ColumnType::Utf8, nullable: true, backfill: None,
        }],
        indexes: Vec::new(), valid_time: false, expires: false, place_by: None,
    });
    let (retained, _) = database.adapter_submit(scope_epoch, [1; 32], order(1, define),
        rtdb_typed::submit::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(retained.adapter, Some(rtdb_typed::submit::Evidence::Applied { .. })));
    let (covered, _) = database.retained_root(None).await.unwrap();
    assert!(covered >= retained.basis.position());
    let put = rtdb_typed::submit::Mutation::Put {
        table,
        row: rtdb_typed::submit::PutRow {
            bound_debits: Default::default(),
            id: b"k".to_vec(), place: b"public".to_vec(), units: Default::default(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("v".to_owned(), rtdb_typed::submit::Term::Value(rtdb_typed::model::Value::Utf8("undone".to_owned())))].into(),
        },
    };
    let (undone, _) = database.adapter_submit(scope_epoch, [1; 32], order(2, put),
        rtdb_typed::submit::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(undone.adapter, Some(rtdb_typed::submit::Evidence::Applied { .. })));
    assert!(undone.basis.position() > retained.basis.position());
    let to = TerminalCut { position: retained.basis.position(), time_micros: Some(retained.system_time.0) };
    let parked = database.park_cold().await.unwrap();
    let predecessor = database.seal_parked(parked).await.unwrap();
    let observed = log.observe_head().await.unwrap();
    assert_eq!(observed.head, predecessor);
    let retry = [7; 32];
    let change = RestoreScopeChange {
        database: db.into_bytes(), retry_digest: retry, kept_database: None,
        predecessor_epoch: observed.writer_epoch, successor_epoch: predecessor.version.0 + 1,
        pool: pool_id().name.as_str().into(), cell: cell_id().as_str().into(), cut_time_micros: to.time_micros, proof: None,
    };
    *store.after.lock().unwrap() = Some(predecessor.version);
    let restorer = storage.reader_database(db).await.unwrap();
    let failed = restorer.restore_cold_cut(&log, to, predecessor.version, change.clone(), None).await.unwrap_err();
    assert!(store.after.lock().unwrap().is_none(), "the restore failed before publication: {failed:?}");
    drop(restorer);
    assert_eq!(log.head_with_epoch().await, Err(Refusal::Busy));
    let (_, prepared) = registers.restore_state(&log.db, retry, change.predecessor_epoch).await.unwrap().unwrap();
    assert!(prepared.version > predecessor.version && matches!(prepared.value, Head::Cold(_)));

    let other = connect(2);
    let restarted = storage.reader_database(db).await.unwrap();
    let saved = restarted.recorded_restore(retry).await.unwrap().unwrap();
    let recorded_marker = {
        assert_eq!(saved.restore.at, prepared.value.recorded().0);
        saved.marker.frame_digest
    };
    let (published, replayed) = restarted.restore_cold_cut(&other, to, predecessor.version, change.clone(), None).await.unwrap();
    assert_eq!(replayed, Some(saved.clone()));
    assert_eq!(recorded_marker, saved.marker.frame_digest);
    assert_eq!(published, prepared);
    let observed = other.observe_head().await.unwrap();
    assert_eq!((observed.head, observed.writer_epoch), (published, change.successor_epoch));
    assert_eq!(observed.cut, RecordedCut::parked(to.time_micros, saved.marker.frame_digest));
    let marker = WriterSeal::decode(&saved.marker.sealed).unwrap();
    assert_eq!(marker.genesis.base.0, saved.restore.at);
    assert!(VerifiedSeal::verify(&marker.genesis, &marker.seal.unwrap()).unwrap().holds(Lsn(saved.restore.at)));
    assert_eq!(saved.restore.position, to.position);
    assert_eq!(marker.seal.unwrap().previous_last, predecessor.value.recorded());

}

fn query(db: Db) -> proto::HeadQuery {
    proto::HeadQuery { database_id: Bytes::copy_from_slice(db.0.as_bytes()), incarnation_name: None }
}

#[tokio::test]
async fn pool_watch_checks_each_entries_signature_against_the_returned_genesis() {
    use rtdb_cell::pool_feed::SealStep;
    use super::pool_watch::{seal_step, wire_head};

    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let address = address(db);
    let sealed = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap();
    let (versioned, writer) = sealed.into_parts();
    let genesis = Arc::new(versioned.value.segment().unwrap().genesis);
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &35i64.to_be_bytes())]).unwrap().await.unwrap();
    let segment = logkeeper_contract::SegmentRef::new(genesis.as_ref().clone());
    let seal = fixture.log.seal_holding(&segment, Lsn(1)).await.unwrap();
    let pool = Pool::new("pool");
    let verifier = fixture.heads.access.feed_verifier(pool.as_str()).await.unwrap().unwrap();
    let observed = verifier.current_head(&address).await.unwrap();
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let cursor = proto::PoolWatchDatabaseCursor {
        database_id: id.clone(), head: Some(wire_head(&observed, &address, &id).unwrap()), ..Default::default()
    };
    let feed_key: Bytes = genesis.feed_key.clone().into();
    assert_eq!(seal_step(&verifier, &cursor, &feed_key, &genesis, &seal).await, Ok(SealStep::Advance));
    let consumed = proto::PoolWatchDatabaseCursor {
        last: Some(rtdb_adapter_protocol::seal_evidence::seal_evidence(&genesis, Some(&seal), proto::SealKind::Covering)),
        ..cursor.clone()
    };
    assert_eq!(seal_step(&verifier, &consumed, &feed_key, &genesis, &seal).await, Ok(SealStep::Duplicate));
    let mut bad_seal = seal;
    bad_seal.chain[3] ^= 1;
    assert_eq!(seal_step(&verifier, &cursor, &feed_key, &genesis, &bad_seal).await, Err(Reason::IncompleteHistory(Empty {})));
    assert_eq!(seal_step(&verifier, &cursor, b"elsewhere", &genesis, &seal).await, Err(Reason::IncompleteHistory(Empty {})));
}

#[tokio::test]
async fn pool_watch_waits_for_the_fenced_end_of_a_roll() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let address = address(db);
    let (previous, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = previous.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=2 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let before = fixture.log.seal_holding(&segment, Lsn(1)).await.unwrap();
    let final_seal = fixture.log.seal_holding(&segment, Lsn(2)).await.unwrap();
    let (next, _) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, previous.version, Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();

    let verifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    let held = |seal| Some((segment.genesis.clone(), seal));
    assert!(!verifier.links_head(Some(previous.value.clone()), None, &next.value, false).unwrap());
    assert!(!verifier.links_head(Some(previous.value.clone()), held(before), &next.value, false).unwrap());
    assert!(verifier.links_head(Some(previous.value), held(final_seal), &next.value, false).unwrap());
}

#[tokio::test]
async fn seals_after_pages_from_the_archive_into_the_live_segment_and_refuses_a_retired_anchor() {
    use rtdb_cell::seal_history::{HistoryStart, SealHistory};
    use rtdb_unit_store::seal_archive::{Archive, SegmentRange};
    use rtdb_log::restorable_floor::RestorableFloor;

    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let db_address = address(db);
    let pool = Pool::new("pool");
    let store = rtdb_unit_store::memory::writer_for(db.0);
    fixture.heads.attach_seal_history(SealHistory::new(store.clone(), "domain".into()));
    let archive = Archive::new(store.as_ref(), "domain", db.0);

    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let first = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1..=2 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let old = fixture.log.seals_after(&first, Lsn(0), 2).await.unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, hot.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let second = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 3_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }

    let openings = (1_u64..=2).map(|at| {
        let record = evidence_record(first.id, &at.to_be_bytes());
        rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes).unwrap().opening
    }).collect::<Vec<_>>();
    let packed = rtdb_log::seal_pack::encode(&first.genesis, &old, &openings).unwrap();
    assert!(!packed.windows(32).any(|window| window == [6; 32]));
    assert!(!packed.windows(b"fixture ciphertext".len()).any(|window| window == b"fixture ciphertext"));
    let packed = archive.keep(store.as_ref(), SegmentRange { first: Lsn(1), last: Lsn(2), segment: first.id.0 }, packed).await.unwrap();
    assert!(archive.cut(Lsn(1)).await.unwrap().is_none());
    archive.publish(packed).await.unwrap();
    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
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
        writer_epoch: None,
    };
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);
    assert_eq!(denied.seals_after(request.clone().try_into().unwrap()).await, Err(Reason::Unauthorized(Default::default())));
    let reader = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    let reply = reader.seals_after(request.clone().try_into().unwrap()).await.unwrap();
    assert_eq!(reply.entries.len(), 3);
    assert!(reply.continuation.is_none());
    for (at, entry) in (2..=4).zip(reply.entries.iter()) {
        let header = rtdb_adapter_protocol::seal_evidence::verify_frame(
            &entry.frames[0], entry.sealed.as_ref().unwrap(), Lsn(at),
        ).unwrap();
        let rtdb_history::frame_header::FrameHeader::Continuing(header) = &header.opening().header else { panic!("continuing frame") };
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
        let page = reader.seals_after(from_genesis(genesis).try_into().unwrap()).await.unwrap();
        assert_eq!(page.entries.len(), len);
        let (held, seal) = decode(page.entries[0].sealed.as_ref().unwrap(), None).unwrap();
        let seal = seal.unwrap();
        assert_eq!(&held, genesis);
        assert_eq!(seal.last, first);
        assert_eq!(seal.previous_last, genesis.predecessor_end());
        assert_eq!(seal.previous, chain_base(genesis.id()));
    }

    let foreign = fixture.create("foreign", 8).await;
    let (other, _) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(foreign), logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let foreign = other.value.segment().unwrap().genesis;
    assert_eq!(reader.seals_after(from_genesis(&foreign).try_into().unwrap()).await, Err(Reason::IncompleteHistory(Empty {})));
    let mut wrong_base = from_genesis(&anchor.genesis);
    if let Some(Start::Genesis(genesis)) = &mut wrong_base.start {
        genesis.chain_base = Bytes::from_static(&[0; 32]);
    }
    assert_eq!(reader.seals_after(wrong_base.try_into().unwrap()).await, Err(Reason::IncompleteHistory(Empty {})));

    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 2, time_micros: Some(2) }, logkeeper_contract::Lsn(2)).await.unwrap();
    assert_eq!(reader.seals_after(from_genesis(&anchor.genesis).try_into().unwrap()).await, Err(Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: id.clone(), position: 2, time_micros: None }),
    })));
    assert_eq!(reader.seals_after(request.try_into().unwrap()).await, Err(Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: id, position: 2, time_micros: None }),
    })));
}

#[test]
fn an_idle_subscription_reads_the_feed_once_then_waits_for_publication() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    det.block_on(async move {
    use std::sync::atomic::Ordering;
    use rtdb_crypto::KeyDigest;
    use rtdb_trust::capability::PoolSigner;
    use rtdb_value::names::{CellName, PoolName};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(EmptyAdvanceSource::default());
    let fixture = Fixture::with_advance_source(Registers::new(store.clone()), None, source.clone());
    let db = fixture.create("idle", 29).await;
    let pool = Pool::new("pool");
    let signer = PoolSigner::new(1, &[1; 32]);
    rtdb_cell::grant_roots::GrantRoots::new(store, Cell::new("cell")).activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 0, signer: 1 }).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let birth_key = fixture.heads.access.birth_feed_key(db.0).await.unwrap().unwrap();
    let chain = signer.issue(
        &CellName::try_from("cell".to_owned()).unwrap(),
        &PoolName::try_from("pool".to_owned()).unwrap(),
        *db.0.as_bytes(),
        birth_key,
        KeyDigest::from([7; 32]),
        now,
    ).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let principal = auth.admit_capability_chain(
        &chain.encode_cbor(),
        rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::ChainBearer::KeyOnly,
        &watch.roots,
        watch.wall.now(),
    ).unwrap();
    let backend = Arc::clone(&fixture.heads).bind(principal, None);
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let mut subscription = backend.subscribe(proto::SubscribeRequest {
        database_id: id.clone(), from: Some(proto::Cut { database_id: id, position: 0, time_micros: None }),
        ..Default::default()
    }, MemoryBudget::new(32 << 20)).await.unwrap();
    let next = subscription.next();
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());
    assert_eq!(source.reads.load(Ordering::Relaxed), 1);
    assert_eq!(source.waits.load(Ordering::Relaxed), 1);

    source.elapsed.notify_one();
    assert!(futures::poll!(&mut next).is_pending());
    assert_eq!(source.reads.load(Ordering::Relaxed), 1);
    assert_eq!(source.waits.load(Ordering::Relaxed), 2);

    source.advance.notify_one();
    assert!(futures::poll!(&mut next).is_pending());
    assert_eq!(source.reads.load(Ordering::Relaxed), 2);
    assert_eq!(source.waits.load(Ordering::Relaxed), 3);
    });
}

#[tokio::test]
async fn pool_watch_refuses_a_database_reader_before_any_log_reads() {
    let fixture = Fixture::new();
    fixture.create("idle", 28).await;
    fixture.take();
    let principal = reader(&["idle"]).await;

    let backend = fixture.heads.clone().bind(principal, None);
    let selection = proto::PoolWatchRequest {
        owner_counters: false,
        pool: "pool".into(), intervals: vec![proto::FeedKeyInterval { start: Bytes::new(), end: None }],
        ..Default::default()
    };
    let answer = backend.pool_watch(selection.clone().try_into().unwrap()).await;
    assert_eq!(answer, Err(Reason::Forbidden(Empty {})));
    let replay = proto::PoolHeadReplayRequest {
        pool: selection.pool.clone(),
        interval: selection.intervals.first().cloned(),
        through: Some(proto::PoolWatchPosition {
            cell: "cell".into(), pool: selection.pool.clone(), intervals: selection.intervals.clone(),
            feed_position: rtdb_cell::pool_feed::FeedPosition::default().encode().unwrap().into(), ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(backend.pool_head_replay(replay.try_into().unwrap()).await, Err(Reason::Forbidden(Empty {})));
    assert!(matches!(backend.subscribe_feed(selection.try_into().unwrap(), MemoryBudget::new(32 << 20)).await, Err(Reason::Forbidden(_))));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::new()));
}

#[test]
fn pool_feed_resumes_a_sampled_position_and_reads_on_a_range_signal() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    det.block_on(async move {
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::{
        capability::{Chain, Coverage, DUE_TICKET_MICROS, Leaf, RootCeiling, RootRef, RootRule, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_value::{key_range::KeyRange, names::{CellName, RootId}};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let roots = GrantRoots::new(store, Cell::new("cell"));
    let pool = Pool::new("pool");
    let key = NodeKey::generate().unwrap();
    let coverage = Coverage::KeyRanges { ranges: vec![KeyRange::bounded(b"a".to_vec(), b"b".to_vec()).unwrap()] };
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let root_id = RootId::try_from("range-reader".to_owned()).unwrap();
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { coverage: coverage.clone(), rights },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = Leaf {
        cell: cell.clone(),
        root: RootRef::Operator(root_id),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: KeyDigest::from([7; 32]),
        coverage,
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let principal = auth.admit_capability_chain(
        &chain.encode_cbor(),
        rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::ChainBearer::KeyOnly,
        &watch.roots,
        watch.wall.now(),
    ).unwrap();
    let backend = Arc::clone(&fixture.heads).bind(principal, None);
    let intervals = vec![proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }];
    let position = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: intervals.clone(),
        writer_epoch: None,
    }.try_into().unwrap()).await.unwrap();
    let replay = proto::PoolHeadReplayRequest {
        pool: "pool".into(), interval: intervals.first().cloned(), through: Some(position.clone()), ..Default::default()
    };
    let initial = backend.pool_head_replay(replay.clone().try_into().unwrap()).await.unwrap();
    assert_eq!(initial.interval, replay.interval);
    assert_eq!(initial.through, replay.through);
    assert_eq!(initial.remainder, Some(proto::pool_head_replay_page::Remainder::Complete(Empty {})));
    let replay = proto::PoolHeadReplayRequest { after: Some(position.clone()), ..replay };
    let empty = backend.pool_head_replay(replay.clone().try_into().unwrap()).await.unwrap();
    assert_eq!(empty.from, replay.after);
    assert!(empty.changes.is_empty());
    assert_eq!(empty.remainder, Some(proto::pool_head_replay_page::Remainder::Complete(Empty {})));
    let outside = proto::FeedKeyInterval { start: Bytes::from_static(b"b"), end: Some(Bytes::from_static(b"c")) };
    assert!(DecodedPoolHeadReplay::try_from(proto::PoolHeadReplayRequest { interval: Some(outside), ..replay }).is_err());
    let mut subscription = backend.subscribe_feed(proto::PoolWatchRequest {
        owner_counters: false,
        pool: "pool".into(), intervals, position: Some(position), databases: Vec::new(),
        writer_epoch: None,
    }.try_into().unwrap(), MemoryBudget::new(32 << 20)).await.unwrap();
    let next = subscription.next();
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());

    roots.activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 1 }).await.unwrap();
    assert_eq!(watch.roots.versions(), rtdb_trust::capability::RootVersions { cell: 1, signer: 1 });
    });
}

#[tokio::test]
async fn pool_feed_repairs_expired_keeper_range_inline_and_reports_refused_gap_as_cursor_expired() {
    use rtdb_cell::{
        grant_roots::GrantRoots,
        pool_feed::{
            KeeperAdvance, KeeperAdvanceSource, RangeCursor, RangeId, RangePage, RangePageEnd,
            RangeRef, ReadRangeError, ReplayGap, ReplayOutcome, ReplaySpan,
        },
    };
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::{
        capability::{Chain, Coverage, DUE_TICKET_MICROS, Leaf, RootCeiling, RootRef, RootRule, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_value::{key_range::KeyRange, names::{CellName, RootId}};
    use std::sync::{OnceLock, atomic::{AtomicBool, Ordering}};

    struct RepairSource {
        range_id: RangeId,
        refuse_replay: AtomicBool,
        live: OnceLock<KeeperAdvance>,
    }

    #[async_trait::async_trait]
    impl KeeperAdvanceSource for RepairSource {
        fn admits_replay_bounds(&self, after: &RangeCursor, through: &RangeCursor) -> bool {
            after.range_id == through.range_id && after.at <= through.at
        }

        async fn lookup(&self, _selection: &[rtdb_log::feed_key::FeedInterval]) -> std::result::Result<Vec<RangeRef>, Refusal> {
            Ok(vec![RangeRef {
                range_id: self.range_id.clone(),
                start_cursor: RangeCursor {
                    range_id: self.range_id.clone(),
                    at: 1u64.to_be_bytes().to_vec(),
                },
            }])
        }

        async fn read(&self, cursor: &RangeCursor, _limit: usize) -> std::result::Result<RangePage, ReadRangeError> {
            let seq = u64::from_be_bytes(cursor.at.as_slice().try_into().unwrap());
            if seq < 5 {
                return Err(ReadRangeError::CursorExpired {
                    keeper_floor: 5u64.to_be_bytes().to_vec(),
                });
            }
            Ok(RangePage {
                complete_through_us: Some(456),
                entries: Vec::new(),
                end: RangePageEnd::More { next_cursor: cursor.clone() },
            })
        }

        async fn replay(&self, cursor: &RangeCursor, _span: &ReplaySpan<'_>) -> std::result::Result<ReplayOutcome, ReadRangeError> {
            if self.refuse_replay.load(Ordering::Relaxed) {
                return Ok(ReplayOutcome::ReplayRefused {
                    gap: ReplayGap {
                        range: cursor.range_id.clone(),
                        from: cursor.at.clone(),
                        to: 5u64.to_be_bytes().to_vec(),
                    },
                });
            }
            let live = self.live.get().unwrap().clone();
            Ok(ReplayOutcome::Page {
                examined: 1,
                page: RangePage {
                    complete_through_us: None,
                    entries: vec![live],
                    end: RangePageEnd::More {
                        next_cursor: RangeCursor {
                            range_id: cursor.range_id.clone(),
                            at: 5u64.to_be_bytes().to_vec(),
                        },
                    },
                },
            })
        }

        async fn await_advance(&self, _cursor: &RangeCursor, bound: std::time::Duration) -> std::result::Result<rtdb_cell::pool_feed::AdvanceWait, ReadRangeError> {
            tokio::time::sleep(bound).await;
            Ok(rtdb_cell::pool_feed::AdvanceWait::Elapsed)
        }
    }

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let range_id = RangeId {
        interval: rtdb_log::feed_key::FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) },
        birth_view: 3,
    };
    let source = Arc::new(RepairSource {
        range_id,
        refuse_replay: AtomicBool::new(false),
        live: OnceLock::new(),
    });
    let fixture = Fixture::with_advance_source(Registers::new(store.clone()), None, source.clone());
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let db_address = address(db);
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let held_seal = writer.committed_seal_holding(Lsn(1)).unwrap();
    let live_seal = writer.committed_seal_holding(Lsn(4)).unwrap();
    let verifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    let observed = verifier.current_head(&db_address).await.unwrap();
    assert!(source.live.set(KeeperAdvance {
        db: db_address.clone(),
        feed_key: segment.genesis.feed_key.clone().into(),
        head_version: observed.head.version.0,
        head: observed.head.value.clone(),
        annex_bytes: observed.head.annex.clone(),
        standing_bytes: Bytes::new(),
        previous_fired_root: None,
        source_id: 29,
        source_seq: 5,
        seal: Some((Arc::new(segment.genesis.clone()), live_seal)),
        birth: None,
    }).is_ok());

    let database_id = query(db).database_id;
    let db_cursor = proto::PoolWatchDatabaseCursor {
        database_id: database_id.clone(),
        head: Some(super::pool_watch::wire_head(&observed, &db_address, &database_id).unwrap()),
        committed: Some(proto::Cut { database_id: database_id.clone(), position: 1, time_micros: Some(1) }),
        last: Some(seal_evidence(&segment.genesis, Some(&held_seal), proto::SealKind::Covering)),
    };

    let roots = GrantRoots::new(store, Cell::new("cell"));
    let pool = Pool::new("pool");
    let key = NodeKey::generate().unwrap();
    let coverage = Coverage::KeyRanges { ranges: vec![KeyRange::bounded(b"a".to_vec(), b"b".to_vec()).unwrap()] };
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let root_id = RootId::try_from("range-reader".to_owned()).unwrap();
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { coverage: coverage.clone(), rights },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = Leaf {
        cell: cell.clone(),
        root: RootRef::Operator(root_id),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: KeyDigest::from([7; 32]),
        coverage,
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let principal = auth.admit_capability_chain(
        &chain.encode_cbor(),
        rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::ChainBearer::KeyOnly,
        &watch.roots,
        watch.wall.now(),
    ).unwrap();
    let backend = Arc::clone(&fixture.heads).bind(principal, None);
    let interval = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
    let initial = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap();

    let watch_req = |position| proto::PoolWatchRequest {
        owner_counters: false,
        pool: "pool".into(), intervals: vec![interval.clone()], position,
        databases: vec![db_cursor.clone()], ..Default::default()
    };
    let repaired = backend.pool_watch(watch_req(Some(initial.clone())).try_into().unwrap()).await.unwrap();
    let [change] = repaired.changes.as_slice() else { panic!("expected inline repaired advance") };
    assert_eq!(change.database_id, database_id);
    assert_eq!(change.committed.as_ref().unwrap().position, 4);
    let [horizon] = repaired.shard_horizons.as_slice() else { panic!("expected one feed shard") };
    assert_eq!(horizon.complete_through_us, Some(456));
    let live = change.cursor.as_ref().unwrap().last.as_ref().unwrap();
    assert!(decode(live, None).unwrap().1.unwrap().reseals(&live_seal));

    source.refuse_replay.store(true, Ordering::Relaxed);
    assert_eq!(
        backend.pool_watch(watch_req(Some(initial)).try_into().unwrap()).await,
        Err(Reason::CursorExpired(proto::refusal::CursorExpired::default())),
    );
}

#[tokio::test]
async fn serving_scope_reads_only_the_head_register_of_the_authorized_database() {
    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let id = query(db).database_id;
    let before = fixture.log.head(&address(db)).await.unwrap().unwrap();
    fixture.take();

    let route = Arc::clone(&fixture.heads);
    let denied = route.bind(reader(&["other"]).await, None).serving_scope(DatabaseId::from_slice(&id).unwrap()).await;
    assert_eq!(denied, Err(Reason::Unauthorized(Default::default())));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::new()));

    let scope = route.bind(reader(&["parked"]).await, None).serving_scope(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert_eq!(scope, proto::ServingScope::placed(
        proto::ScopeRef { database_id: id, writer_epoch: before.version.0 }, "pool", "cell",
    ));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
    let after = fixture.log.head(&address(db)).await.unwrap().unwrap();
    assert_eq!(after.version, before.version);
    assert!(matches!(after.value, Head::Cold(..)));
}

#[tokio::test]
async fn the_route_read_after_a_pool_move_shows_the_destination_and_the_next_route_generation() {
    let fixture = Fixture::new();
    let db = fixture.create("moving", 41).await;
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let (cell, source, dest) = (Cell::new("cell"), Pool::new("pool"), Pool::new("dest"));
    let destination = fixture.add_destination(&dest).database(db.0);
    let source_log = fixture.logs.of(&source).await.unwrap().database(db.0);
    let route = Arc::clone(&fixture.heads);

    assert_eq!(
        route.bind(reader(&["other"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await,
        Err(Reason::Unauthorized(Default::default())),
    );
    let before = route.bind(reader(&["moving"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert_eq!(before, proto::DatabaseRoute { pool: "pool".into(), route_generation: 1 });

    let move_id = Uuid::from_u128(42);
    let opened = source_log.observe_head().await.unwrap();
    source_log.fence_parked_for_move(&opened, move_id, Bytes::from_static(b"route fixture move")).await.unwrap();
    let fenced = source_log.observe_head().await.unwrap();
    destination.adopt_move_at(&fenced, move_id).await.unwrap();

    let records = fixture.registers.control_records();
    records.put_name(&dest, "moving", None, &NameRecord::bound(db)).await.unwrap();
    let bound = records.name(&source, "moving").await.unwrap().unwrap();
    records.put_name(&source, "moving", Some(&bound), &NameRecord::Moved { db, pool: dest.clone() }).await.unwrap();
    assert_eq!(
        route.bind(reader(&["moving"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await,
        Err(Reason::Unavailable(Empty {})),
    );

    records.move_route(&cell, "moving", &source, &dest, db).await.unwrap();
    let adopted = destination.observe_head().await.unwrap();
    destination.finish_move(&adopted, move_id, Bytes::new()).await.unwrap();
    let after = route.bind(reader(&["moving"]).await, None).database_route(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert_eq!(after, proto::DatabaseRoute { pool: "dest".into(), route_generation: before.route_generation + 1 });
}

/// Capability chains under a whole-cell root with Read, ReadProtected and ReadFootprint.
async fn route_feed_chains(fixture: &Fixture, store: rtdb_blob::RegisterSpace) -> impl Fn(rtdb_trust::capability::Coverage, RightSet) -> Arc<Principal> {
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::capability::{Chain, Coverage, DUE_TICKET_MICROS, Leaf, RootCeiling, RootRef, RootRule, RootTransition};
    use rtdb_value::names::{CellName, RootId};

    let key = NodeKey::generate().unwrap();
    let roots = GrantRoots::new(store, Cell::new("cell"));
    let root_id = RootId::try_from("routes".to_owned()).unwrap();
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { coverage: Coverage::Cell, rights: RightSet::only(Right::Read).with(Right::ReadFootprint).with(Right::ReadProtected) },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let wall_now = watch.wall.now();
    let now = rtdb_value::timestamp::Timestamp(wall_now.as_micros());
    let auth = Authenticator::open(AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None)
        .await.unwrap();
    let roots = Arc::clone(&watch.roots);
    move |coverage, rights| {
        let cell_name = CellName::try_from("cell".to_owned()).unwrap();
        let leaf = Leaf {
            cell: cell_name.clone(),
            root: RootRef::Operator(root_id.clone()),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key: KeyDigest::from([7; 32]),
            coverage,
            rights,
            expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
            access: None,
        };
        let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
        let chain = Chain::single_leaf(cell_name, leaf.root.clone(), 1, signed).unwrap();
        auth.admit_capability_chain(
            &chain.encode_cbor(), rtdb_crypto::ConnectionProof::Keyed([7; 32]), rtdb_auth::ChainBearer::KeyOnly, &roots, wall_now,
        ).unwrap()
    }
}

#[tokio::test]
async fn restricted_deadline_discovery_refuses_before_cursors_or_watch_pages() {
    use crate::verbs::{self, WatchRequest, WatchSubscription};
    use proto::{armed_deadlines_reply, fired_deadlines_reply, pool_watch_reply, watch_session_reply, watch_session_request};
    use rtdb_cell::due_queue::DueMarker;
    use rtdb_row_deadlines::{DueTarget, RowDeadlineTimer};
    use rtdb_trust::capability::Coverage;
    use rtdb_value::labels::LabelScope;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let db = fixture.bind("orders", 60).await;
    let timer = RowDeadlineTimer {
        target: DueTarget::Unsharded,
        table: rtdb_value::id::TableRef::new("app", "leases"),
        row_key: b"governed-lease".to_vec(),
        role: "owner".into(),
        at_micros: 1_000_000,
        event_id: Uuid::from_u128(62),
    };
    let marker = DueMarker::of_row_deadline(Pool::new("pool"), db, &timer);
    let payload = serde_json::to_string(&timer).unwrap();
    fixture.registers.timers().arm_named(&marker, "n", Some(&payload)).await.unwrap();
    let issue = route_feed_chains(&fixture, store).await;
    let public = issue(Coverage::Cell, RightSet::only(Right::Read));
    let labelled = |labels| issue(Coverage::Database {
        id: *db.0.as_bytes(),
        birth_key: rtdb_log::feed_key::at_birth(&[], db.0),
        labels: LabelCoverage::Only(labels),
    }, RightSet::only(Right::Read).with(Right::ReadProtected));
    let refusal = proto::Refusal::new(
        Reason::Unsupported(proto::refusal::Unsupported { feature: "row-visibility".into() }),
        rtdb_adapter_protocol::RefusalEffect::NotApplied,
    );
    let table = proto::Table { schema: "app".into(), name: "leases".into() };
    let armed = proto::ArmedDeadlinesRequest {
        pool: "pool".into(), table: Some(table.clone()), through_micros: 2_000_000, limit: 1, ..Default::default()
    };
    let unrestricted = issue(Coverage::Cell, RightSet::only(Right::Read).with(Right::ReadProtected));
    let opened = Arc::clone(&fixture.heads).bind(unrestricted, None);
    let page = opened.armed_deadlines(armed.clone().try_into().unwrap()).await.unwrap();
    let [deadline] = page.deadlines.as_slice() else { panic!("expected the armed deadline") };
    assert_eq!(deadline.address.as_ref().unwrap().row_key.as_ref(), timer.row_key.as_slice());
    assert!(matches!(page.remainder, Some(proto::armed_deadlines_page::Remainder::Continuation(_))));
    for principal in [
        Arc::clone(&public),
        labelled(LabelScope::default()),
        labelled(LabelScope { read: [b"a".to_vec()].into(), write: Default::default() }),
    ] {
        let bound = Arc::clone(&fixture.heads).bind(principal, None);
        for continuation in [None, Some(Bytes::from_static(b"invalid cursor"))] {
            let armed_reply = verbs::armed_deadlines(&bound, proto::ArmedDeadlinesRequest {
                continuation: continuation.clone(), ..armed.clone()
            }).await.unwrap();
            assert_eq!(armed_reply.outcome, Some(armed_deadlines_reply::Outcome::Refusal(refusal.clone())));
            let fired = verbs::fired_deadlines(&bound, proto::FiredDeadlinesRequest {
                pool: "pool".into(), table: Some(table.clone()), purpose: "owner".into(), continuation, ..Default::default()
            }).await.unwrap();
            assert_eq!(fired.outcome, Some(fired_deadlines_reply::Outcome::Refusal(refusal.clone())));
        }
    }

    let bound = Arc::new(Arc::clone(&fixture.heads).bind(public, None));
    let mut request = proto::PoolWatchRequest {
        pool: "pool".into(),
        intervals: vec![proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) }],
        ..Default::default()
    };
    let watch = verbs::pool_watch(&bound, request.clone()).await.unwrap();
    assert_eq!(watch.outcome, Some(pool_watch_reply::Outcome::Refusal(refusal.clone())));
    request.position = Some(proto::PoolWatchPosition {
        cell: "cell".into(), pool: "pool".into(), intervals: request.intervals.clone(), ..Default::default()
    });
    let command = proto::WatchSessionRequest {
        subscription_id: 1,
        command: Some(watch_session_request::Command::PoolFeed(proto::PoolFeedRequest {
            selection: Some(request), capability_chain: Bytes::new(),
        })),
    };
    let command_size = command.encoded_len();
    let mut replies = verbs::watch_session(stream::iter([Ok((command, command_size))]), MemoryBudget::new(32 << 20),
        move |request, memory| {
            let bound = Arc::clone(&bound);
            async move {
                let WatchRequest::PoolFeed { selection, .. } = request else { panic!("expected a pool feed") };
                bound.subscribe_feed(selection, memory).await.map(WatchSubscription::PoolFeed)
            }
        });
    let reply = replies.next().await.unwrap().unwrap();
    assert_eq!(reply.outcome, Some(watch_session_reply::Outcome::Refusal(refusal)));
    assert!(replies.next().await.is_none());
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::new()));
}

#[tokio::test]
async fn footprint_binding_storage_failure_is_unavailable_for_both_authorities() {
    use proto::retained_footprint_entry::Outcome;
    use rtdb_trust::capability::Coverage;

    let store = rtdb_store::register::RegisterStore::in_memory();
    let fixture = Fixture::with_registers(Registers::new(store.space().clone()));
    let cell = Cell::new("cell");
    let pool = Pool::new("pool");
    let database = Db(Uuid::from_u128(60));
    let move_candidate = Db(Uuid::from_u128(61));
    let records = fixture.registers.control_records();
    records.create_named(&cell, move_candidate, &NamedRecord {
        birth_access: Some(rtdb_database::attached::TenantAccess::Open),
        ..NamedRecord::new("moving")
    }).await.unwrap();
    records.claim_route(&cell, "moving", &pool, move_candidate, true).await.unwrap();
    for key in [records.named_key(&cell, database).unwrap(), records.name_key(&pool, "moving").unwrap()] {
        store.create(key.as_str(), Bytes::from_static(b"invalid register envelope")).await.unwrap();
    }
    let issue = route_feed_chains(&fixture, store.space().clone()).await;
    let capable = issue(Coverage::Cell, RightSet::only(Right::ReadFootprint));
    let expected = Outcome::Refusal(proto::Refusal::new(
        Reason::Unavailable(Empty {}), rtdb_adapter_protocol::RefusalEffect::NotApplied,
    ));
    let configured = Arc::clone(&fixture.heads).bind(footprint_reader(&["moving"]).await, None);
    let entries = configured.retained_footprint(vec![footprint_query(database)]).await.unwrap();
    assert_eq!(entries[0].outcome.as_ref(), Some(&expected));

    let bound = Arc::clone(&fixture.heads).bind(capable, None);
    let entries = bound.retained_footprint(vec![footprint_query(database), footprint_query(move_candidate)]).await.unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries.iter().all(|entry| entry.outcome.as_ref() == Some(&expected)));
}

#[tokio::test]
async fn the_route_feed_and_listing_admit_only_read_on_the_whole_cell() {
    use rtdb_adapter_protocol::decode::cell::{DecodedRouteChanges, DecodedRouteSnapshot};
    use rtdb_trust::capability::{Coverage, LabelCoverage};
    use rtdb_value::key_range::KeyRange;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let first = fixture.bind("first", 61).await;
    fixture.bind("second", 62).await;
    let issue = route_feed_chains(&fixture, store).await;
    let first_key = rtdb_log::feed_key::at_birth(&[], first.0);
    let refused = [
        issue(Coverage::Cell, RightSet::only(Right::ReadFootprint)),
        issue(Coverage::KeyRanges { ranges: vec![KeyRange::bounded(Vec::new(), vec![0xff; 32]).unwrap()] }, RightSet::only(Right::Read)),
        issue(Coverage::Database { id: *first.0.as_bytes(), birth_key: first_key, labels: LabelCoverage::All }, RightSet::only(Right::Read)),
        reader(&["first", "second"]).await,
    ];
    let pool = Some("pool".to_owned());
    let decode_changes = |request| DecodedRouteChanges::try_from(request).unwrap();
    let decode_snapshot = |request| DecodedRouteSnapshot::try_from(request).unwrap();
    for principal in refused {
        let backend = Arc::clone(&fixture.heads).bind(principal, None);
        assert_eq!(backend.route_changes(decode_changes(proto::RouteChangesRequest { pool: pool.clone(), ..Default::default() })).await, Err(Reason::Unauthorized(Default::default())));
        assert_eq!(backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest { pool: pool.clone(), ..Default::default() })).await, Err(Reason::Unauthorized(Default::default())));
    }

    let backend = Arc::clone(&fixture.heads).bind(issue(Coverage::Cell, RightSet::only(Right::Read)), None);
    assert!(matches!(DecodedRouteChanges::try_from(proto::RouteChangesRequest::default()), Err(status)
        if status.code() == tonic::Code::InvalidArgument));
    assert!(matches!(DecodedRouteSnapshot::try_from(proto::RouteSnapshotRequest::default()), Err(status)
        if status.code() == tonic::Code::InvalidArgument));
    let Ok(proto::route_changes_reply::Outcome::Page(page)) = backend.route_changes(decode_changes(proto::RouteChangesRequest { after: 0, limit: 0, wait_millis: 0, pool: pool.clone() })).await else {
        panic!("Read on the cell reads the route feed");
    };
    assert_eq!(page.pool, "pool");
    assert_eq!(page.changes.iter().map(|change| change.position).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(page.changes[0].database_id, Bytes::copy_from_slice(first.0.as_bytes()));
    assert_eq!(page.changes[0].route_generation, 1);
    assert_eq!(page.changes[0].change, Some(proto::route_change::Change::Claimed(proto::RouteClaimed { to_pool: "pool".into() })));

    let snapshot = backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: pool.clone(), ..Default::default()
    })).await.unwrap();
    assert_eq!(snapshot.pool, "pool");
    assert_eq!(snapshot.position, 2);
    assert_eq!(snapshot.routes.len(), 2);
    assert_eq!(snapshot.remainder, Some(proto::route_snapshot_page::Remainder::Complete(Empty {})));

    assert_eq!(backend.route_changes(decode_changes(proto::RouteChangesRequest { after: 3, limit: 0, wait_millis: 0, pool: pool.clone() })).await, Err(Reason::InvalidRequest(Empty {})));
    let partial = backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: pool.clone(), limit: 1, continuation: None,
    })).await.unwrap();
    let Some(proto::route_snapshot_page::Remainder::Continuation(continuation)) = partial.remainder else {
        panic!("one route fits on the first page");
    };
    assert_eq!(backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: Some("other".into()), limit: 1, continuation: Some(continuation.clone()),
    })).await, Err(Reason::InvalidRequest(Empty {})));
    let resumed = backend.route_snapshot(decode_snapshot(proto::RouteSnapshotRequest {
        pool: pool.clone(), limit: 1, continuation: Some(continuation),
    })).await.unwrap();
    assert_eq!(resumed.position, partial.position);

    let records = fixture.registers.control_records();
    let key = records.route_bounds_key(&Cell::new("cell"), &Pool::new("pool")).unwrap();
    let bounds = records.route_journal_bounds().read(&key).await.unwrap().unwrap();
    let raised = rtdb_cell::records::RouteJournalBounds { floor: rtdb_cell::records::RoutePosition(2), ..bounds.value };
    records.route_journal_bounds().cas(&key, Some(&bounds.tag), &raised).await.unwrap().applied().unwrap();
    assert_eq!(
        backend.route_changes(decode_changes(proto::RouteChangesRequest { after: 0, limit: 0, wait_millis: 0, pool: pool.clone() })).await,
        Ok(proto::route_changes_reply::Outcome::CursorExpired(proto::RouteCursorExpired { floor: 2, pool: "pool".into() })),
    );
}

#[tokio::test]
async fn the_pool_envelope_publishes_limits_headroom_and_writer_capacity_from_membership() {
    use rtdb_cell::membership::{Membership, MembershipClient};
    use rtdb_cell::pool_envelope::{PoolEnvelopeSource, PoolLimits};
    use rtdb_cell::records::{MemberRecord, MemberRole, WriterAppendCapacity, WriterSubmitGrouping};

    let fixture = Fixture::new();
    let principal = reader(&["anything"]).await;
    let envelope = || Arc::clone(&fixture.heads).bind(Arc::clone(&principal), None);
    assert_eq!(envelope().pool_envelope().await, Err(Reason::Unavailable(Empty {})));

    let time = Arc::new(std::sync::atomic::AtomicI64::new(rtdb_effects::system::wall().now().as_micros()));
    let wall = rtdb_effects::manual::SharedWall::over(Arc::clone(&time));
    let pool = Pool::new("pool");
    let membership = Arc::new(Membership::default());
    let limits = PoolLimits {
        max_nodes: std::num::NonZeroU32::new(12), max_open_per_node: 400, quota_bytes: 1 << 30, max_record_bytes: 1 << 20,
    };
    fixture.heads.attach_pool_envelope(PoolEnvelopeSource::new(pool.clone(), limits, Arc::clone(&membership), Arc::clone(&wall)));
    assert_eq!(envelope().pool_envelope().await, Err(Reason::Unavailable(Empty {})));

    let now = wall.now().as_millis().max(0);
    let node = MemberRecord {
        node: rtdb_store::register::NodeId::new("node-1"),
        instance: Uuid::nil(),
        zone: "a".into(),
        role: MemberRole::Node {
            writer_key: [7; 32], addr: "[::1]:1".into(), peer_cache: None, cache: None,
            schemas: Default::default(), draining: false,
        },
        expires_at_millis: now + 60_000,
        utilization: 0.25,
        writer_append_capacity: Some(WriterAppendCapacity {
            appends_per_second: 240,
            valid_until_millis: now + 60_000,
            grouping: Some(WriterSubmitGrouping { submits_per_batch_milli: 2_500, valid_until_millis: now + 45_000 }),
        }),
        placement_load: None,
    };
    let records = fixture.registers.control_records();
    let key = records.member_key(&pool, &node.node).unwrap();
    records.members().cas(&key, None, &node).await.unwrap().applied().unwrap();
    let authority = rtdb_identity::local::LocalAuthority::new(
        Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb(),
    ).unwrap();
    let client = MembershipClient::new(Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic())), "cell", authority.trust()).unwrap();
    membership.refresh_node(&fixture.registers, &client, &pool, &node.node, wall.as_ref(), Duration::from_secs(10), false)
        .await.unwrap();
    assert_eq!(envelope().pool_envelope().await, Err(Reason::Unavailable(Empty {})));
    time.fetch_add(10_000_000, std::sync::atomic::Ordering::SeqCst);
    membership.refresh_node(&fixture.registers, &client, &pool, &node.node, wall.as_ref(), Duration::from_secs(10), false)
        .await.unwrap();

    fixture.take();
    let published = envelope().pool_envelope().await.unwrap();
    assert_eq!(published.pool, "pool");
    assert_eq!(published.limits, Some(proto::PoolLimits {
        max_nodes: Some(12), max_open_per_node: 400, quota_bytes: 1 << 30, max_record_bytes: 1 << 20,
        writer_appends_per_second: Some(240),
        writer_submits_per_batch: Some(2_500),
        writer_submits_per_second: Some(600),
    }));
    let headroom = published.headroom.unwrap();
    assert_eq!((headroom.live_nodes, headroom.draining_nodes, headroom.free_node_capacity), (1, 0, 0.75));
    assert_eq!(headroom.summary_version, membership.pool(&pool).unwrap().version);
    assert!(headroom.refresh_by_millis > headroom.updated_at_millis);
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::new()));
}

#[tokio::test]
async fn serving_scope_tracks_a_wake_without_waking_the_parked_database() {
    let fixture = Fixture::new();
    let db = fixture.create("parked", 19).await;
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let principal = reader(&["parked"]).await;
    let other = reader(&["other"]).await;
    let before = fixture.log.head(&address(db)).await.unwrap().unwrap();
    fixture.take();

    let route = Arc::clone(&fixture.heads);
    let parked = route.bind(Arc::clone(&principal), None).serving_scope(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    let parked_ref = parked.r#ref.as_ref().unwrap();
    assert_eq!((parked.pool.as_str(), parked_ref.database_id.as_ref(), parked_ref.writer_epoch), ("pool", db.0.as_bytes().as_slice(), before.version.0));
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));
    assert!(matches!(fixture.log.head(&address(db)).await.unwrap().unwrap().value, Head::Cold(..)));
    assert!(route.bind(other, None).serving_scope(DatabaseId::from_slice(&id).unwrap()).await.is_err());

    let (_, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(db), before.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let _writer = writer.expect("the wake installed a writer");
    let awake = route.bind(principal, None).serving_scope(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    assert!(awake.r#ref.unwrap().writer_epoch > parked_ref.writer_epoch);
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
    let (_, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(awake), cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let writer = writer.expect("a hot seal");
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, b"one")]).unwrap().await.unwrap();
    let parked = fixture.create("parked", 2).await;
    let ended = fixture.create("ended", 3).await;
    let cold = fixture.log.head(&address(ended)).await.unwrap().unwrap();
    let terminal = Ending::Terminal { expected_end: Lsn(0), memo: Bytes::from_static(b"memo") };
    fixture.logs.of(&Pool::new("pool")).await.unwrap().database(ended.0)
        .seal_terminal_at(cold.version, Next::End(terminal), Bytes::from(serde_json::json!({"predecessor": cold.version.0}).to_string())).await.unwrap();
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
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let writer = Seat::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    let first = 9i64.to_be_bytes();
    writer.append(Lsn(1), vec![evidence_record(writer.segment().id, &first)], AppendKind::Other).await.unwrap();
    writer.roll(writer.segment().id, None).await.unwrap();
    let first_roll = fixture.log.head(&address).await.unwrap().unwrap();
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    writer.append(Lsn(2), vec![evidence_record(writer.segment().id, &19i64.to_be_bytes())], AppendKind::Other).await.unwrap();
    let replacement = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, first_roll.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_head();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put_if(&key, old, Condition::Matches(tag)).await.unwrap();
    *fixture.changing.after_get.lock().unwrap() = Some(new);
    fixture.take();

    let query = query(db);
    let route = fixture.heads.clone();
    let heads = route.bind(reader(&["awake"]).await, Some(hot.version.0)).heads(vec![DatabaseId::from_slice(&query.database_id).unwrap().into()]).await.unwrap();
    let answer = &heads[0];
    assert_eq!(answer.version, first_roll.version.0);
    assert_eq!(answer.scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch, hot.version.0);
    assert_eq!(answer.cut, Some(proto::Cut { database_id: query.database_id, position: 1, time_micros: Some(9) }));
    assert_eq!(answer.frame_digest, Some(Bytes::copy_from_slice(&rtdb_log::segment_log::commitment::frame_digest(&evidence_record(writer.segment().id, &first).bytes).unwrap())));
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
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let cold = log.head().await.unwrap();
    let (hot, writer) = log.seal(cold.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &9i64.to_be_bytes())]).unwrap().await.unwrap();
    let seal = fixture.log.seal_holding(writer.segment(), Lsn(1)).await.unwrap();
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    let raised = log.raise_restorable_floor(log.observe_head().await.unwrap(),
        RestorableFloor { position: 1, time_micros: Some(9) }, logkeeper_contract::Lsn(1)).await.unwrap();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put_if(&key, old, Condition::Matches(tag)).await.unwrap();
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
    use rtdb_adapter_protocol::seal_evidence::verify_fork_birth;
    use proto::restorable_floor::Evidence;
    use rtdb_log::restorable_floor::RestorableFloor;
    use rtdb_history::lineage::{Birth, ForkOrigin, ForkPoint, ForkedBirth};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};
    use rtdb_log::sealed_frame::SealedBirth;

    let fixture = Fixture::new();
    let parent = fixture.create("parent", 1).await;
    let child = fixture.bind("child", 2).await;
    let pool = fixture.logs.of(&Pool::new("pool")).await.unwrap();
    let parent_log = pool.database(parent.0);
    let child_log = pool.database(child.0);
    let cold = parent_log.head().await.unwrap();
    let (_, writer) = parent_log.seal(cold.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &5i64.to_be_bytes())]).unwrap().await.unwrap();
    let root = Bytes::from_static(b"parent catalog");
    let checkpoint = writer.checkpoint(Lsn(1), root_digest(&root), Lsn(0)).unwrap();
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

    let (hot, writer) = child_log.seal(cold.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let at = Lsn(hot.value.recorded().0 + 1);
    let fork = ForkedBirth::new(child.0.into(), ForkOrigin::Branch {
        from: ForkPoint {
            cut: TimedCut { basis: Cut::new(parent.0.into_bytes(), 1), system_time: Timestamp(5) },
            filter: None,
        },
    }).unwrap();
    writer.send(at, vec![evidence_record_with_birth(writer.segment().id, b"birth", Some(Birth::Forked(fork)))]).unwrap().await.unwrap();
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
    writer.send(at, vec![evidence_record(writer.segment().id, &9i64.to_be_bytes())]).unwrap().await.unwrap();
    let raised = child_log.raise_restorable_floor(child_log.observe_head().await.unwrap(),
        RestorableFloor { position: at.0, time_micros: Some(9) }, logkeeper_contract::Lsn(at.0)).await.unwrap();
    let own = fixture.read(principal, &[query(child)]).await.pop().unwrap();
    assert!(matches!(own.head, Some(Kind::Awake(_))));
    assert_eq!(own.version, raised.version.0);
    assert_eq!(own.restorable_floor.unwrap().cut.unwrap().position, at.0);
    assert_eq!(own.birth, Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(proof)) }));
}

#[tokio::test]
async fn heads_reports_created_birth_before_and_after_restorable_floor_advances() {
    use rtdb_adapter_protocol::seal_evidence::verify_created_birth;
    use proto::restorable_floor::Evidence;
    use rtdb_log::restorable_floor::RestorableFloor;
    use rtdb_history::lineage::Birth;
    use rtdb_log::sealed_frame::SealedBirth;
    use rtdb_value::coord::WriterEpoch;

    let fixture = Fixture::new();
    let db = fixture.create("created", 1).await;
    let pool = fixture.logs.of(&Pool::new("pool")).await.unwrap();
    let log = pool.database(db.0);
    let cold = log.head().await.unwrap();
    let (hot, writer) = log.seal(cold.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let created = Birth::Created { database: db.0.into(), writer_epoch: WriterEpoch(hot.version.0) };
    writer.send(Lsn(1), vec![evidence_record_with_birth(writer.segment().id, b"birth", Some(created))]).unwrap().await.unwrap();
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

    writer.send(Lsn(2), vec![evidence_record(writer.segment().id, &15i64.to_be_bytes())]).unwrap().await.unwrap();
    log.raise_restorable_floor(log.observe_head().await.unwrap(),
        RestorableFloor { position: 2, time_micros: Some(15) }, logkeeper_contract::Lsn(2)).await.unwrap();
    let after = fixture.read(principal, &[query(db)]).await.pop().unwrap();
    let floor = after.restorable_floor.unwrap();
    assert_eq!(floor.cut.unwrap().position, 2);
    assert!(matches!(floor.evidence, Some(Evidence::Exact(_))));
    assert_eq!(after.birth, Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(proof)) }));
}

#[test]
fn heads_reports_the_declared_loss_successors_surviving_basis() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    det.block_on(async move {
    use rtdb_adapter_protocol::seal_evidence::verify_fork_birth;
    use logkeeper_contract::LossEvidence;
    use proto::restorable_floor::Evidence;
    use rtdb_history::lineage::{Birth, ForkOrigin, ForkPoint, ForkedBirth, LossStart};
    use rtdb_log::{sealed_frame::SealedBirth, seat::Seat};
    use rtdb_cell::records::{LossRecord, LossStage, SurvivingCut};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

    let fixture = Fixture::new();
    let cell = Cell::new("cell");
    let pool = Pool::new("pool");
    let lost = fixture.create("orders", 1).await;
    let successor = Db(Uuid::from_u128(2));
    let log = fixture.logs.of(&pool).await.unwrap().database(lost.0);
    let (hot, writer) = log.seal(log.head().await.unwrap().version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &5i64.to_be_bytes())]).unwrap().await.unwrap();
    let root = Bytes::from_static(b"surviving catalog");
    let checkpoint = writer.checkpoint(Lsn(1), root_digest(&root), Lsn(0)).unwrap();
    fixture.roots.0.lock().unwrap().push(FetchedRoot {
        bytes: root, db: address(lost), through: checkpoint.through, chain: checkpoint.chain,
        basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
    });
    let successor_log = log.sibling(successor.0);
    let cold = successor_log.adopt_fork(Bytes::from_static(b"successor catalog"),
        RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap: Lsn(1) }).await.unwrap();

    let names = fixture.registers.control_records();
    let observed = names.named(&cell, lost).await.unwrap().unwrap();
    let birth_access = observed.value.birth_access.clone();
    let surviving = SurvivingCut { position: 1, time_micros: Some(5) };
    let record = NamedRecord { loss: Some(LossRecord { successor, surviving, stage: LossStage::Pending }), ..observed.value };
    names.replace_named(&cell, lost, &observed.tag, &record).await.unwrap().applied().unwrap();
    names.create_named(&cell, successor, &NamedRecord { succeeds: Some(lost), birth_access, ..NamedRecord::new("orders") })
        .await.unwrap().applied().unwrap();
    let keepers: Vec<_> = writer.segment().genesis.members[..2].iter().map(|member| member.keeper).collect();
    for keeper in &keepers { fixture.memory.stop(*keeper); }
    log.seal_terminal_at(hot.version, Next::End(Ending::Lost {
        evidence: LossEvidence { keepers: keepers.clone(), statement: Bytes::from_static(b"terminated") },
        durable: Some((checkpoint.clone(), logkeeper_contract::Stamps::empty(checkpoint.genesis().id()))),
        successor: Some((pool_id(), address(successor).db)),
    }), Bytes::from(serde_json::json!({"predecessor": hot.version.0}).to_string())).await.unwrap();
    for keeper in keepers { fixture.memory.restart_without_wal(keeper); }
    names.succeed_name(&cell, &pool, "orders", lost, successor).await.unwrap();
    assert_eq!(names.read_named_route(&cell, "orders").await.unwrap().unwrap().value.database, successor);

    let loss_birth = ForkedBirth::new(successor.0.into(), ForkOrigin::SucceedsLoss {
        lost: lost.0.into(),
        start: LossStart::At(ForkPoint {
            cut: TimedCut { basis: Cut::new(lost.0.into_bytes(), 1), system_time: Timestamp(5) },
            filter: None,
        }),
    }).unwrap();
    let (succ_hot, succ_writer) = Seat::seal_hot(&successor_log, cold.version, Some(lost.0.into())).await.unwrap().unwrap().into_parts();
    let succ_writer = succ_writer.unwrap();
    let at = Lsn(succ_hot.value.recorded().0 + 1);
    succ_writer.send(at, vec![evidence_record_with_birth(succ_writer.segment().id, b"loss-birth", Some(Birth::Forked(loss_birth)))]).unwrap().await.unwrap();
    let birth = SealedBirth::from_batch(successor_log.frame_batch(succ_writer.segment(), at).await.unwrap()).unwrap();
    successor_log.scoped_heads.as_ref().unwrap().publish_fork_birth(&birth).await.unwrap();

    let answered = fixture.read(reader(&["orders"]).await, &[query(successor)]).await.pop().unwrap();
    assert!(matches!(answered.head, Some(Kind::Awake(_))), "{:?}", answered.head);
    let floor = answered.restorable_floor.unwrap();
    assert_eq!(floor.cut, Some(proto::Cut { database_id: query(successor).database_id, position: 1, time_micros: Some(5) }));
    let Some(Evidence::ForkBirth(evidence)) = floor.evidence else { panic!("expected signed loss birth evidence") };
    assert_eq!(verify_fork_birth(&evidence).unwrap(), loss_birth);
    });
}

#[tokio::test]
async fn heads_reads_the_retained_exact_parked_seal_after_segment_drop() {
    use rtdb_cell::seal_history::SealHistory;
    use rtdb_unit_store::seal_archive::{Archive, SegmentRange};
    use rtdb_log::restorable_floor::RestorableFloor;

    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let segment = writer.segment().clone();
    let bytes = 9i64.to_be_bytes();
    let end = writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &bytes)]).unwrap().await.unwrap();
    let seal = writer.committed_seal(Lsn(1)).unwrap();
    let root = Bytes::from_static(b"root at 1");
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let digest = rtdb_log::segment_log::commitment::frame_digest(&evidence_record(writer.segment().id, &bytes).bytes).unwrap();
    let parked = log.seal_parked(hot.version, Next::Park { root: root.clone(), through: Lsn(1), chain: end.chain, last_masking: Lsn(0) },
        RecordedCut::parked(Some(9), digest)).await.unwrap();
    let checkpoint = parked.value.checkpoint().unwrap();
    let basis = RootBasis::Checkpoint(Box::new(checkpoint.clone()));
    fixture.roots.0.lock().unwrap().push(FetchedRoot { bytes: root.clone(), db: address.clone(), through: Lsn(1), chain: end.chain, basis: basis.clone() });
    let kept = WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) };
    fixture.registers.control_records().keep_parked_seal(&Cell::new("cell"), db,
        &rtdb_cell::records::ParkedSeal::Exact {
            writer_epoch: parked.version.0, sealed: kept.bytes().unwrap(),
        }).await.unwrap();
    fixture.log.drop_segment(&segment, checkpoint).await.unwrap();
    let store = rtdb_unit_store::memory::writer_for(db.0);
    fixture.heads.attach_seal_history(SealHistory::new(store.clone(), "domain".into()));
    let record = evidence_record(writer.segment().id, &bytes);
    let opening = rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes).unwrap().opening;
    let pack = rtdb_log::seal_pack::encode(&segment.genesis, &[seal], &[opening]).unwrap();
    let archive = Archive::new(store.as_ref(), "domain", db.0);
    let pack = archive.keep(store.as_ref(), SegmentRange { first: Lsn(1), last: Lsn(1), segment: segment.id.0 }, pack).await.unwrap();
    archive.publish(pack).await.unwrap();
    let observed = log.observe_head().await.unwrap();
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    log.raise_restorable_floor(observed, RestorableFloor { position: 1, time_micros: Some(9) }, logkeeper_contract::Lsn(1)).await.unwrap();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put_if(&key, old, Condition::Matches(tag)).await.unwrap();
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
    use rtdb_adapter_protocol::seal_evidence::{verify_parked_exact, verify_parked_fence};

    let fixture = Fixture::new();
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let at = writer.as_ref().unwrap().send(Lsn(1), vec![evidence_record(writer.as_ref().unwrap().segment().id, &9i64.to_be_bytes())]).unwrap().await.unwrap().end;
    let continuation = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, hot.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_head();
    let segment = continuation.value.segment().unwrap();
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let cut = log.observe_head().await.unwrap().cut;
    let parked = log.seal_parked(continuation.version, Next::Park {
        root: Bytes::from_static(b"empty checkpoint"), through: at, chain: chain_base(segment.id), last_masking: Lsn(0),
    }, cut).await.unwrap();
    fixture.take();

    let heads = fixture.read(reader(&["parked"]).await, &[query(db)]).await;
    let Some(Kind::Parked(head)) = &heads[0].head else { panic!("expected a parked head: {heads:?}") };
    assert!(matches!(&head.evidence, Some(proto::parked_head::Evidence::FenceBacked(_))));
    assert_eq!(head.through, at.0);
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let checkpoint = verify_parked_fence(&heads[0], log.verifier.as_ref()).unwrap();
    assert_eq!(Some(&checkpoint), parked.value.checkpoint());
    assert!(verify_parked_exact(&heads[0]).is_err());
    assert_eq!(fixture.take().1, BTreeMap::from([("get", 1)]));

    use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};
    let route = fixture.heads.clone();
    let answer = route.bind(footprint_reader(&["parked"]).await, None).retained_footprint(vec![footprint_query(db)]).await.unwrap();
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
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::{ColdImage, put_birth_root}};
    use rtdb_cell::records::{QuarantineRecord, QuarantineStatus};

    let fixture = Fixture::new();
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(1)));
    fixture.heads.attach_footprint_inventory(FootprintInventory::new(cell.storage().clone()));
    let blank = fixture.bind("blank", 1).await;
    let birth = ColdImage::empty(DEFAULT_HISTORY_WINDOW).unwrap();
    put_birth_root(cell.storage().store().as_ref(), blank.0, &birth, None).await.unwrap();
    fixture.log.birth(&address(blank), logkeeper_contract::Birth::empty(address(blank).db, birth.root.clone())).await.unwrap();
    let quarantined = fixture.create("incident", 2).await;
    let incident = QuarantineRecord { genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending };
    fixture.registers.control_records().record_quarantine(&Cell::new("cell"), quarantined, &incident).await.unwrap();
    let denied = fixture.create("private", 3).await;
    fixture.take();

    let route = fixture.heads.clone();
    let answer = route.bind(footprint_reader(&["blank", "incident"]).await, None)
        .retained_footprint(vec![footprint_query(quarantined), footprint_query(denied), footprint_query(blank)]).await.unwrap();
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
    use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, RootRef, root_object};
    use rtdb_log::restorable_floor::RestorableFloor;

    let fixture = Fixture::new();
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(1)));
    fixture.heads.attach_footprint_inventory(FootprintInventory::new(cell.storage().clone()));
    let db = fixture.create("parked", 1).await;
    let address = address(db);
    let cold = fixture.log.head(&address).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let end = writer.as_ref().unwrap().send(Lsn(1), vec![evidence_record(writer.as_ref().unwrap().segment().id, &9i64.to_be_bytes())]).unwrap().await.unwrap();
    let root = ColdRoot::Root(RootRef {
        through: end.end, last_masking: Lsn(0), depth: 0,
        root_publish: rtdb_fold_persisted::catalog::publish::RootPublish {
            frontier: rtdb_value::coord::Version(1), through: rtdb_value::coord::Lsn(1),
            root: [7; 32], codec: 1, chain: end.chain, fold: [8; 32],
            t_through: rtdb_value::timestamp::Timestamp(9), reader_lease_floor: rtdb_value::timestamp::Timestamp(0),
            writer_history_floor: 0,
        },
    }).encode().unwrap();
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let frame = evidence_record(writer.as_ref().unwrap().segment().id, &9i64.to_be_bytes());
    let digest = rtdb_log::segment_log::commitment::frame_digest(&frame.bytes).unwrap();
    let parked = log.seal_parked(hot.version, Next::Park { root, through: end.end, chain: end.chain, last_masking: Lsn(0) },
        RecordedCut::parked(Some(9), digest)).await.unwrap();
    let image = ColdImage::of_cold_head(&parked.value).unwrap();
    let stored = image.object().encode().unwrap();
    root_object(db.0, image.through).unwrap().write(cell.storage().store().as_ref(), stored.clone()).await.unwrap();
    fixture.take();

    let route = fixture.heads.clone();
    let backend = route.bind(footprint_reader(&["parked"]).await, None);
    let answer = backend.retained_footprint(vec![footprint_query(db)]).await.unwrap();
    let Some(Outcome::Footprint(footprint)) = &answer[0].outcome else { panic!("{answer:?}") };
    assert_eq!(footprint.head_version, parked.version.0);
    assert_eq!(footprint.cut.as_ref().unwrap().position, 1);
    assert_eq!(footprint.retained_bytes.as_ref().unwrap().bound, Some(Bound::LowerBound(stored.len() as u64)));
    assert!(fixture.take().0.is_empty());

    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let key = head_key(&address);
    let (old, _) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 1, time_micros: Some(9) }, logkeeper_contract::Lsn(1))
        .await.unwrap();
    let (new, tag) = fixture.changing.inner.get(&key).await.unwrap().unwrap();
    fixture.changing.inner.put_if(&key, old, Condition::Matches(tag)).await.unwrap();
    *fixture.changing.after_get.lock().unwrap() = Some(new);

    let answer = backend.retained_footprint(vec![footprint_query(db)]).await.unwrap();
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
    let (hot, _) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address(db), cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let epoch = hot.version.0;
    let principal = reader(&["awake"]).await;
    let route = Arc::clone(&fixture.heads);
    let refused = route.bind(Arc::clone(&principal), Some(epoch + 1)).heads(vec![DatabaseId(db.0.into_bytes()).into()]).await.unwrap();
    assert_eq!(refused[0].head, Some(refused_scope(db, epoch)));
    let matching = route.bind(principal, Some(epoch)).heads(vec![DatabaseId(db.0.into_bytes()).into()]).await.unwrap();
    assert!(matches!(matching[0].head, Some(Kind::Awake(_))));
}

#[tokio::test]
async fn serving_scope_survives_an_in_place_roll_and_changes_at_the_next_installation() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 1).await;
    let database = address(db);
    let query = query(db);
    let cold = fixture.log.head(&database).await.unwrap().unwrap();
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&database, cold.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_parts();
    let writer = Seat::new(writer.unwrap(), Vec::new(), std::time::Instant::now);
    writer.append(Lsn(1), vec![evidence_record(writer.segment().id, b"before roll")], AppendKind::Other).await.unwrap();
    let principal = reader(&["orders"]).await;
    let route = Arc::clone(&fixture.heads);
    let before = route.bind(Arc::clone(&principal), None).serving_scope(DatabaseId::from_slice(&query.database_id).unwrap()).await.unwrap();

    let from = writer.segment().id;
    writer.roll(from, None).await.unwrap();
    let rolled = fixture.log.head(&database).await.unwrap().unwrap();
    assert!(rolled.version > hot.version);
    assert_ne!(writer.segment().id, from);
    fixture.take();

    let after = route.bind(Arc::clone(&principal), None).serving_scope(DatabaseId::from_slice(&query.database_id).unwrap()).await.unwrap();
    assert_eq!(after, before);
    assert_eq!(fixture.take(), (BTreeMap::new(), BTreeMap::from([("get", 1)])));

    let current = route.bind(Arc::clone(&principal), Some(before.r#ref.as_ref().unwrap().writer_epoch)).heads(vec![DatabaseId::from_slice(&query.database_id).unwrap().into()]).await.unwrap();
    assert!(matches!(current[0].head, Some(Kind::Awake(_))));

    let successor = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&database, rolled.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap().into_head();
    let new_scope = route.bind(Arc::clone(&principal), None).serving_scope(DatabaseId::from_slice(&query.database_id).unwrap()).await.unwrap();
    assert_eq!(new_scope.r#ref.as_ref().unwrap().writer_epoch, successor.version.0);
    assert!(new_scope.r#ref.as_ref().unwrap().writer_epoch > before.r#ref.as_ref().unwrap().writer_epoch);
    let stale = route.bind(principal, Some(before.r#ref.as_ref().unwrap().writer_epoch)).heads(vec![DatabaseId::from_slice(&query.database_id).unwrap().into()]).await.unwrap();
    assert_eq!(stale[0].head, Some(refused_scope(db, new_scope.r#ref.as_ref().unwrap().writer_epoch)));
}

fn refused_scope(db: Db, epoch: u64) -> Kind {
    refused(Reason::WriterEpochStale(proto::refusal::WriterEpochStale {
        current_scope: Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: Bytes::copy_from_slice(db.0.as_bytes()), writer_epoch: epoch }, "pool", "cell",
        )),
    }))
}

#[tokio::test]
async fn sealed_changes_refuses_writer_epoch_unauthorized_and_unattached_reader() {
    let fixture = Fixture::new();
    let db = fixture.create("sealed", 9).await;
    let request = proto::SealedChangesRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        after: 0,
        through: None,
        limit_groups: 10,
        interests: vec![proto::Interest {
            id: 1,
            target: Some(proto::interest::Target::Selection(proto::Selection {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                places: vec![Bytes::from_static(b"home")],
                ..Default::default()
            })),
        }],
        ..Default::default()
    };

    let bound_epoch = BoundHeads { heads: fixture.heads.clone(), principal: reader(&["sealed"]).await, writer_epoch: Some(1) };
    assert_eq!(bound_epoch.sealed_changes(request.clone().try_into().unwrap()).await.err(), Some(Reason::Forbidden(Empty {})));

    let wrong_grant = BoundHeads { heads: fixture.heads.clone(), principal: reader(&["other"]).await, writer_epoch: None };
    assert_eq!(wrong_grant.sealed_changes(request.clone().try_into().unwrap()).await.err(), Some(Reason::Unauthorized(Default::default())));

    let public = configured_reader(&["sealed"], rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read))).await;
    let authorized = BoundHeads { heads: fixture.heads.clone(), principal: public, writer_epoch: None };
    assert_eq!(authorized.sealed_changes(request.clone().try_into().unwrap()).await.err(), Some(Reason::Unavailable(Empty {})));
    let Some(proto::interest::Target::Selection(selection)) = &request.interests[0].target else { unreachable!() };
    let every_place = proto::SealedChangesRequest {
        interests: vec![proto::Interest {
            id: 1,
            target: Some(proto::interest::Target::Selection(proto::Selection { places: Vec::new(), ..selection.clone() })),
        }],
        ..request.clone()
    };
    assert_eq!(authorized.sealed_changes(every_place.clone().try_into().unwrap()).await.err(), Some(Reason::Unauthorized(Default::default())));
    let principal = reader(&["sealed"]).await;
    let unrestricted = BoundHeads { heads: fixture.heads.clone(), principal, writer_epoch: None };
    assert_eq!(unrestricted.sealed_changes(every_place.try_into().unwrap()).await.err(), Some(Reason::Unavailable(Empty {})));

    let bad_id = proto::SealedChangesRequest { database_id: Bytes::from_static(b"short"), ..request };
    let status = crate::verbs::sealed_changes(&authorized, bad_id).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn sealed_fusion_requires_unrestricted_read_for_a_later_every_place_component() {
    use proto::query::{Fuse, Shape, Text, fuse::Component, fuse::component::Rank};

    let fixture = Fixture::new();
    let db = fixture.create("sealed", 9).await;
    let public = configured_reader(&["sealed"], rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read))).await;
    let bound = fixture.heads.clone().bind(public, None);
    let component = |table: &str| Component {
        table: Some(proto::Table { schema: "app".into(), name: table.into() }),
        places: vec![Bytes::from_static(b"home")],
        weight: 1.0,
        rank: Some(Rank::Text(Text { index: "words".into(), query: "fox".into(), limit: 1, ..Default::default() })),
        ..Default::default()
    };
    let request = |components| proto::SealedReadRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        queries: vec![proto::Query {
            shape: Some(Shape::Fuse(Fuse { components, limit: 1, ..Default::default() })),
            ..Default::default()
        }],
        ..Default::default()
    };
    let explicit = request(vec![component("docs"), component("notes")]);
    assert_eq!(bound.sealed_read(explicit.try_into().unwrap()).await.err(), Some(Reason::Unavailable(Empty {})));

    let every_place = Component { places: Vec::new(), ..component("notes") };
    let wide = request(vec![component("docs"), every_place]);
    assert_eq!(bound.sealed_read(wide.try_into().unwrap()).await.err(), Some(Reason::Unauthorized(Default::default())));
}

#[tokio::test]
async fn head_evidence_exposes_last_restore_and_seals_after_refuses_undone_intervals() {
    use logkeeper_contract::chain_base;
    use rtdb_cell::seal_history::SealHistory;
    use rtdb_history::frame_header::RestoredControlFields;
    use proto::seals_after_request::Start;

    let fixture = Fixture::new();
    let db = fixture.create("orders", 41).await;
    let db_address = address(db);
    let pool = Pool::new("pool");
    let store = rtdb_unit_store::memory::writer_for(db.0);
    fixture.heads.attach_seal_history(SealHistory::new(store, "domain".into()));

    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let first_fields = RestoredControlFields {
        marker_position: Lsn(5),
        marker_version: rtdb_value::coord::Version(5),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(502),
    };
    let (first_record, first_frame, first_opening) = restored_evidence_record(writer.segment().id,
        first_fields,
        [0xa1; 32],
        b"first restore plaintext",
    );
    writer.send(Lsn(5), vec![first_record]).unwrap().await.unwrap();
    let seals = fixture.log.seals_after(&segment, Lsn(0), 5).await.unwrap();
    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    let principal = reader(&["orders"]).await;
    let route = fixture.heads.clone().bind(principal.clone(), None);
    let id = query(db).database_id;

    let named_query = proto::HeadQuery { incarnation_name: Some("orders".into()), ..query(db) };
    let request = proto::HeadsRequest { databases: vec![named_query], writer_epoch: None };
    let queries = || rtdb_adapter_protocol::decode::cell::DecodedHeadsRequest::try_from(&request).unwrap().queries;
    let generation = |head: &proto::HeadEvidence| {
        u128::from_be_bytes(head.incarnation_generation.as_ref().unwrap().as_ref().try_into().unwrap())
    };

    // Before any restore, HeadEvidence.last_restore is absent.
    let before_heads = route.heads(queries()).await.unwrap();
    assert!(before_heads[0].last_restore.is_none());
    assert_eq!(generation(&before_heads[0]), 1 << 64);
    crate::verbs::directory::head_evidence(&request, &before_heads, &rtdb_history::frame_facts::AlignedFacts).unwrap();

    // Publish first restore: marker=5, cap=2 (undone interval (2, 5)).
    let first_restore = sealed_restore_from_singleton(&segment.genesis, seals[4], first_frame, first_opening);
    log.scoped_heads.as_ref().unwrap().publish_last_restore(&log.db, &first_restore).await.unwrap();

    let after_first_heads = route.heads(queries()).await.unwrap();
    crate::verbs::directory::head_evidence(&request, &after_first_heads, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    assert_eq!(generation(&after_first_heads[0]), (1 << 64) | 5);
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
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(from_genesis.clone().try_into().unwrap()).await.unwrap().entries.len(), 2, "positions at or below cap stay readable");

    let expected_first_undone = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: Some(2) }),
        cap: Some(proto::Cut { database_id: id.clone(), position: 2, time_micros: Some(2) }),
    });
    // `through` inside (2, 5) refuses Undone.
    let through_undone = proto::SealsAfterRequest {
        through: Some(proto::Cut { database_id: id.clone(), position: 4, time_micros: None }),
        ..from_genesis.clone()
    };
    assert_eq!(route.seals_after(through_undone.try_into().unwrap()).await, Err(expected_first_undone.clone()));
    // `start` inside (2, 5) refuses Undone.
    let start_undone = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::After(seal_evidence(&segment.genesis, Some(&seals[2]), proto::SealKind::Exact))),
        through: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(start_undone.try_into().unwrap()).await, Err(expected_first_undone));

    // Nested second restore: append 6 and Restored at 7, publish marker=7, cap=1, previous_marker=5.
    writer.send(Lsn(6), vec![evidence_record(writer.segment().id, &6_u64.to_be_bytes())]).unwrap().await.unwrap();
    let second_fields = RestoredControlFields {
        marker_position: Lsn(7),
        marker_version: rtdb_value::coord::Version(7),
        cap_position: rtdb_value::coord::Version(1),
        cap_time_micros: Some(1),
        previous_marker: Some(rtdb_value::coord::Version(5)),
        restore_time_micros: Some(501),
    };
    let (second_record, second_frame, second_opening) = restored_evidence_record(writer.segment().id,
        second_fields,
        [0xa2; 32],
        b"second restore plaintext",
    );
    writer.send(Lsn(7), vec![second_record]).unwrap().await.unwrap();
    let more = fixture.log.seals_after(&segment, Lsn(5), 2).await.unwrap();
    let second_restore = sealed_restore_from_singleton(&segment.genesis, more[1], second_frame, second_opening);
    log.scoped_heads.as_ref().unwrap().publish_last_restore(&log.db, &second_restore).await.unwrap();

    let after_second_heads = route.heads(queries()).await.unwrap();
    crate::verbs::directory::head_evidence(&request, &after_second_heads, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    assert_eq!(generation(&after_second_heads[0]), (1 << 64) | 7);
    let observed_second = after_second_heads[0].last_restore.as_ref().expect("last_restore updated");
    assert_eq!(observed_second.marker, Some(proto::Cut { database_id: id.clone(), position: 7, time_micros: Some(1) }));
    assert_eq!(observed_second.cap, Some(proto::Cut { database_id: id.clone(), position: 1, time_micros: Some(1) }));

    let expected_second_undone = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: id.clone(), position: 7, time_micros: Some(1) }),
        cap: Some(proto::Cut { database_id: id.clone(), position: 1, time_micros: Some(1) }),
    });
    // Previously readable cap position 2 and old marker 5 now both refuse Undone under (1, 7).
    assert_eq!(route.seals_after(from_genesis.clone().try_into().unwrap()).await, Err(expected_second_undone.clone()));
    let at_old_marker = proto::SealsAfterRequest {
        through: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
        ..from_genesis.clone()
    };
    assert_eq!(route.seals_after(at_old_marker.try_into().unwrap()).await, Err(expected_second_undone));
    // Position 1 (at new cap) stays readable.
    let at_new_cap = proto::SealsAfterRequest {
        through: Some(proto::Cut { database_id: id, position: 1, time_micros: Some(1) }),
        ..from_genesis
    };
    assert_eq!(route.seals_after(at_new_cap.try_into().unwrap()).await.unwrap().entries.len(), 1);
}

#[tokio::test]
async fn moved_at_admission_returns_gone_moved_for_covered_credentials_and_unauthorized_for_uncovered() {
    use proto::{
        logical_census_entry::Outcome as CensusOutcome,
        refusal::{Effect, Gone, GoneCause, Rescope},
        retained_footprint_entry::Outcome as FootprintOutcome,
    };
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::{
        capability::{Chain, Coverage, DUE_TICKET_MICROS, LabelCoverage, Leaf, RootCeiling, RootRef, RootRule, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_value::{key_range::KeyRange, names::{CellName, RootId}};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let moved = fixture.bind("moved", 101).await;
    let other = fixture.bind("other", 102).await;
    let born_in_dest = Db(Uuid::from_u128(103));
    let cell = Cell::new("cell");
    let source_pool = Pool::new("pool");
    let dest_pool = Pool::new("dest");
    let dest_logs = fixture.add_destination(&dest_pool);
    let dest_born = dest_logs.database(born_in_dest.0);
    fixture.registers.control_records().create_named(&cell, born_in_dest, &NamedRecord {
        birth_access: Some(rtdb_database::attached::TenantAccess::Open), ..NamedRecord::new("born-dest")
    }).await.unwrap();
    fixture.registers.control_records().claim_route(&cell, "born-dest", &dest_pool, born_in_dest, true).await.unwrap();
    fixture.registers.control_records().put_name(&dest_pool, "born-dest", None, &NameRecord::bound(born_in_dest)).await.unwrap();
    let image = rtdb_fold_persisted::durable_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
    dest_born.heads.birth(&dest_born.db, logkeeper_contract::Birth::empty(dest_born.db.db, image.root)).await.unwrap();

    for db in [moved, other] {
        let image = rtdb_fold_persisted::durable_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        fixture.log.birth(&address(db), logkeeper_contract::Birth::empty(address(db).db, image.root)).await.unwrap();
    }
    let source = fixture.logs.of(&source_pool).await.unwrap().database(moved.0);
    let destination = dest_logs.database(moved.0);
    let cold = source.observe_head().await.unwrap();
    let expected_version = cold.head.version.0;
    let move_id = Uuid::from_u128(104);
    source.fence_parked_for_move(&cold, move_id, Bytes::from_static(b"covered route fixture move")).await.unwrap();
    destination.adopt_move_at(&source.observe_head().await.unwrap(), move_id).await.unwrap();

    // The route, not the source head, names where the database lives: rebind it to the destination pool first.
    let prior_route = fixture.registers.control_records().read_named_route(&cell, "moved").await.unwrap().unwrap();
    fixture.registers.control_records().put_name(&dest_pool, "moved", None, &NameRecord::bound(moved)).await.unwrap();
    fixture.registers.control_records().move_route(&cell, "moved", &source_pool, &dest_pool, moved).await.unwrap();
    destination.finish_move(&destination.observe_head().await.unwrap(), move_id, Bytes::new()).await.unwrap();

    let expected_moved_refusal = proto::Refusal::new(
        Reason::Moved(proto::refusal::Moved { pool: "dest".into(), route_generation: prior_route.value.generation.0 + 1 }),
        rtdb_adapter_protocol::RefusalEffect::NotApplied,
    );
    assert_eq!(expected_moved_refusal.effect(), Effect::NotApplied);
    let expected_unauth_refusal = proto::Refusal::new(
        Reason::Unauthorized(Default::default()),
        rtdb_adapter_protocol::RefusalEffect::NotApplied,
    );

    let route = fixture.heads.clone();
    let request = DatabaseId(moved.0.into_bytes());
    let configured = route.bind(reader(&["moved"]).await, None);
    let covered_heads = configured.heads(vec![request.into()]).await.unwrap();
    let observed = destination.head().await.unwrap();
    let Head::Cold(cold) = observed.value else { panic!("expected a parked destination") };
    assert!(matches!(&covered_heads[0].head, Some(Kind::Parked(parked))
        if parked.through == cold.cut.through.0 && parked.root == cold.root));
    assert_eq!(configured.database_route(request).await.unwrap(), proto::DatabaseRoute {
        pool: "dest".into(), route_generation: prior_route.value.generation.0 + 1,
    });
    let uncovered_heads = route.bind(reader(&["other"]).await, None).heads(vec![DatabaseId(moved.0.into_bytes()).into()]).await.unwrap();
    assert_eq!(uncovered_heads[0].head, Some(Kind::Refusal(expected_unauth_refusal.clone())));


    let key = NodeKey::generate().unwrap();
    let roots = GrantRoots::new(store, Cell::new("cell"));
    let root_id = RootId::try_from("billing".to_owned()).unwrap();
    let rights = RightSet::only(Right::ReadFootprint);
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { coverage: Coverage::Cell, rights },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let wall_now = watch.wall.now();
    let now = rtdb_value::timestamp::Timestamp(wall_now.as_micros());
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let cell_name = CellName::try_from("cell".to_owned()).unwrap();
    let issue = |coverage: Coverage| {
        let leaf = Leaf {
            cell: cell_name.clone(),
            root: RootRef::Operator(root_id.clone()),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key: KeyDigest::from([7; 32]),
            coverage,
            rights,
            expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
            access: None,
        };
        let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
        let chain = Chain::single_leaf(cell_name.clone(), leaf.root.clone(), 1, signed).unwrap();
        auth.admit_capability_chain(
            &chain.encode_cbor(),
            rtdb_crypto::ConnectionProof::Keyed([7; 32]),
            rtdb_auth::ChainBearer::KeyOnly,
            &watch.roots,
            wall_now,
        ).unwrap()
    };

    let moved_key = rtdb_log::feed_key::at_birth(&[], moved.0);
    let mut moved_key_end = moved_key.clone();
    moved_key_end.push(0);
    let covered_by_db = issue(Coverage::Database { id: *moved.0.as_bytes(), birth_key: moved_key.clone(), labels: LabelCoverage::All });
    let covered_by_feed = issue(Coverage::KeyRanges { ranges: vec![KeyRange::bounded(moved_key, moved_key_end).unwrap()] });
    let covered_by_cell = issue(Coverage::Cell);
    let uncovered_by_db = issue(Coverage::Database { id: *other.0.as_bytes(), birth_key: rtdb_log::feed_key::at_birth(&[], other.0), labels: LabelCoverage::All });
    let uncovered_by_feed = issue(Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![0xff; 16], vec![0xff; 17]).unwrap()] });

    let census_query = |db| CensusQuery {
        database: DatabaseId::from_slice(&query(db).database_id).unwrap(),
        expected_head_version: std::num::NonZeroU64::new(expected_version).unwrap(),
    };
    let footprint = configured.retained_footprint(vec![footprint_query(moved)]).await.unwrap();
    assert_eq!(footprint[0].outcome, Some(proto::retained_footprint_entry::Outcome::Refusal(expected_unauth_refusal.clone())));
    let census = configured.logical_census(vec![census_query(moved)]).await.unwrap();
    assert_eq!(census[0].outcome, Some(proto::logical_census_entry::Outcome::Refusal(expected_unauth_refusal.clone())));
    let moved_id = DatabaseId(moved.0.into_bytes());
    assert_eq!(configured.retained_floor(moved_id).await, Err(Reason::Unauthorized(Default::default())));
    assert_eq!(configured.restorable_floors(moved_id).await, Err(Reason::Unauthorized(Default::default())));

    for principal in [&covered_by_db, &covered_by_feed, &covered_by_cell] {
        let backend = route.bind(Arc::clone(principal), None);
        let fp = backend.retained_footprint(vec![footprint_query(moved)]).await.unwrap();
        assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(expected_moved_refusal.clone())));
        let census = backend.logical_census(vec![census_query(moved)]).await.unwrap();
        assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(expected_moved_refusal.clone())));
    }
    for principal in [&uncovered_by_db, &uncovered_by_feed] {
        let backend = route.bind(Arc::clone(principal), None);
        let fp = backend.retained_footprint(vec![footprint_query(moved)]).await.unwrap();
        assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(expected_unauth_refusal.clone())));
        let census = backend.logical_census(vec![census_query(moved)]).await.unwrap();
        assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(expected_unauth_refusal.clone())));
    }
    // A credential covering a database born in another pool is sent to the route's pool and generation; one that does
    // not cover it learns nothing.
    let born_moved_refusal = proto::Refusal::new(
        Reason::Moved(proto::refusal::Moved { pool: "dest".into(), route_generation: rtdb_cell::records::RouteGeneration::FIRST.0 }),
        rtdb_adapter_protocol::RefusalEffect::NotApplied,
    );
    let cell_backend = route.bind(covered_by_cell, None);
    let fp = cell_backend.retained_footprint(vec![footprint_query(born_in_dest)]).await.unwrap();
    assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(born_moved_refusal.clone())));
    let census = cell_backend.logical_census(vec![census_query(born_in_dest)]).await.unwrap();
    assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(born_moved_refusal)));
    let uncovered_backend = route.bind(uncovered_by_db, None);
    let fp = uncovered_backend.retained_footprint(vec![footprint_query(born_in_dest)]).await.unwrap();
    assert_eq!(fp[0].outcome, Some(FootprintOutcome::Refusal(expected_unauth_refusal.clone())));
    let census = uncovered_backend.logical_census(vec![census_query(born_in_dest)]).await.unwrap();
    assert_eq!(census[0].outcome, Some(CensusOutcome::Refusal(expected_unauth_refusal)));
}

#[tokio::test]
async fn seals_after_refuses_starts_inside_undone_or_retired_history() {
    use proto::seals_after_request::Start;
    use rtdb_cell::seal_history::SealHistory;
    use rtdb_history::frame_header::RestoredControlFields;
    use rtdb_log::{restorable_floor::RestorableFloor};

    let fixture = Fixture::new();
    let db = fixture.create("orders", 42).await;
    let db_address = address(db);
    let pool = Pool::new("pool");
    let store = rtdb_unit_store::memory::writer_for(db.0);
    fixture.heads.attach_seal_history(SealHistory::new(store, "domain".into()));

    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let fields = RestoredControlFields {
        marker_position: Lsn(5),
        marker_version: rtdb_value::coord::Version(5),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(502),
    };
    let (restore_record, restore_frame, restore_opening) = restored_evidence_record(writer.segment().id,
        fields,
        [0xb1; 32],
        b"restore payload",
    );
    writer.send(Lsn(5), vec![restore_record]).unwrap().await.unwrap();
    let seals = fixture.log.seals_after(&segment, Lsn(0), 5).await.unwrap();
    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    let route = fixture.heads.clone().bind(reader(&["orders"]).await, None);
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
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(undone_after.try_into().unwrap()).await, Err(expected_undone.clone()));
    let undone_genesis = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&segment.genesis.id().0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&chain_base(segment.genesis.id())),
            position: 3,
        })),
        through: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(undone_genesis.try_into().unwrap()).await, Err(expected_undone));

    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 5, time_micros: Some(2) }, logkeeper_contract::Lsn(5)).await.unwrap();
    let expected_retired = Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
    });
    let retired_after = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::After(seal_evidence(&segment.genesis, Some(&seals[1]), proto::SealKind::Exact))),
        through: Some(proto::Cut { database_id: id.clone(), position: 5, time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(retired_after.try_into().unwrap()).await, Err(expected_retired.clone()));
    let retired_genesis = proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&segment.genesis.id().0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&chain_base(segment.genesis.id())),
            position: 0,
        })),
        through: Some(proto::Cut { database_id: id, position: 5, time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(retired_genesis.try_into().unwrap()).await, Err(expected_retired));
}

#[tokio::test]
async fn two_restore_chain_verifies_back_to_birth_or_floor_and_rejects_tampering() {
    use proto::restore_chain_page::End;
    use rtdb_cell::seal_history::SealHistory;
    use rtdb_history::frame_header::RestoredControlFields;
    use rtdb_log::{restorable_floor::RestorableFloor};

    let fixture = Fixture::new();
    let db = fixture.create("orders", 43).await;
    let db_address = address(db);
    let pool = Pool::new("pool");
    let store = rtdb_unit_store::memory::writer_for(db.0);
    fixture.heads.attach_seal_history(SealHistory::new(store.clone(), "domain".into()));

    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();

    for at in 1_u64..=3 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let first_record_salt = [0xc1; 32];
    let first_fields = RestoredControlFields {
        marker_position: Lsn(4),
        marker_version: rtdb_value::coord::Version(4),
        cap_position: rtdb_value::coord::Version(2),
        cap_time_micros: Some(2),
        previous_marker: None,
        restore_time_micros: Some(502),
    };
    let (first_record, first_frame, first_opening) = restored_evidence_record(writer.segment().id,
        first_fields,
        first_record_salt,
        b"kept_name=secret-first-fork;row=tenant-secret-1",
    );
    writer.send(Lsn(4), vec![first_record]).unwrap().await.unwrap();

    for at in 5_u64..=6 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let second_record_salt = [0xc2; 32];
    let second_fields = RestoredControlFields {
        marker_position: Lsn(7),
        marker_version: rtdb_value::coord::Version(7),
        cap_position: rtdb_value::coord::Version(1),
        cap_time_micros: Some(1),
        previous_marker: Some(rtdb_value::coord::Version(4)),
        restore_time_micros: Some(501),
    };
    let (second_record, second_frame, second_opening) = restored_evidence_record(writer.segment().id,
        second_fields,
        second_record_salt,
        b"kept_name=secret-second-fork;row=tenant-secret-2",
    );
    writer.send(Lsn(7), vec![second_record]).unwrap().await.unwrap();

    let seals = fixture.log.seals_after(&segment, Lsn(0), 7).await.unwrap();
    let first_sealed = sealed_restore_from_singleton(&segment.genesis, seals[3], first_frame, first_opening);
    let second_sealed = sealed_restore_from_singleton(&segment.genesis, seals[6], second_frame, second_opening);
    rtdb_unit_store::receipt_seals::record_restore_opening(
        store.as_ref(), "domain", db.0, &first_sealed, &rtdb_history::frame_facts::AlignedFacts,
    ).await.unwrap();
    rtdb_unit_store::receipt_seals::record_restore_opening(
        store.as_ref(), "domain", db.0, &second_sealed, &rtdb_history::frame_facts::AlignedFacts,
    ).await.unwrap();

    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    log.scoped_heads.as_ref().unwrap().publish_last_restore(&log.db, &first_sealed).await.unwrap();
    log.scoped_heads.as_ref().unwrap().publish_last_restore(&log.db, &second_sealed).await.unwrap();

    let id = query(db).database_id;
    let route = fixture.heads.clone().bind(reader(&["orders"]).await, None);
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);

    // Authorization matches heads: unauthorized principal is refused Unauthorized.
    assert_eq!(
        denied.restore_chain(proto::RestoreChainRequest { database_id: id.clone(), from_marker: None, writer_epoch: None }.try_into().unwrap()).await,
        Err(Reason::Unauthorized(Default::default())),
    );
    let bad_marker = proto::RestoreChainRequest { database_id: id.clone(), from_marker: Some(0), writer_epoch: None };
    let status = crate::verbs::restore_chain(&route, bad_marker).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);

    // HeadEvidence.last_restore carries the authenticated opening of the newest restore and never leaks record salt or plaintext.
    let heads = route.heads(vec![DatabaseId(db.0.into_bytes()).into()]).await.unwrap();
    crate::verbs::directory::head_evidence(&proto::HeadsRequest { databases: vec![query(db)], writer_epoch: None }, &heads, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    let last_restore = heads[0].last_restore.as_ref().unwrap();
    let (verified_head_restore, _) = rtdb_adapter_protocol::seal_evidence::verify_restored_opening(
        &id, last_restore.sealed.as_ref().unwrap(), last_restore.frame.as_ref().unwrap(), last_restore.opening.as_ref().unwrap(),
        &rtdb_history::frame_facts::AlignedFacts,
    ).unwrap();
    assert_eq!(verified_head_restore, second_fields);
    let opening_bytes = last_restore.opening.as_ref().unwrap().encode_to_vec();
    assert!(!opening_bytes.windows(32).any(|w| w == second_record_salt));
    assert!(!opening_bytes.windows(b"secret-second-fork".len()).any(|w| w == b"secret-second-fork"));
    assert_ne!(last_restore.opening.as_ref().unwrap().salt.as_ref(), second_record_salt.as_slice());

    // restore_chain returns both openings back to End::Birth and verifies end to end.
    let full_req = DecodedRestoreChain::try_from(proto::RestoreChainRequest { database_id: id.clone(), from_marker: None, writer_epoch: None }).unwrap();
    let page = route.restore_chain(full_req).await.unwrap();
    crate::verbs::directory::restore_chain_reply(full_req, &page, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.end, Some(End::Birth(Empty {})));
    let (verified_chain, end) = rtdb_adapter_protocol::seal_evidence::verify_restore_chain_page(
        &id,
        rtdb_adapter_protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
        &page,
        &rtdb_history::frame_facts::AlignedFacts,
    ).unwrap();
    assert_eq!(verified_chain, vec![second_fields, first_fields]);
    assert_eq!(end, rtdb_adapter_protocol::seal_evidence::VerifiedChainEnd::Birth);

    // Starting at the earlier marker returns the remaining tail back to End::Birth.
    let tail_req = DecodedRestoreChain::try_from(proto::RestoreChainRequest { database_id: id.clone(), from_marker: Some(4), writer_epoch: None }).unwrap();
    let tail = route.restore_chain(tail_req).await.unwrap();
    crate::verbs::directory::restore_chain_reply(tail_req, &tail, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    assert_eq!(tail.entries.len(), 1);
    assert_eq!(tail.end, Some(End::Birth(Empty {})));
    assert_eq!(
        rtdb_adapter_protocol::seal_evidence::verify_restore_chain_page(
            &id,
            rtdb_adapter_protocol::seal_evidence::RestoreChainStart::FromMarker(4),
            &tail,
            &rtdb_history::frame_facts::AlignedFacts,
        ),
        Ok((vec![first_fields], rtdb_adapter_protocol::seal_evidence::VerifiedChainEnd::Birth)),
    );
    assert_eq!(
        rtdb_adapter_protocol::seal_evidence::verify_restore_chain_page(
            &id,
            rtdb_adapter_protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
            &tail,
            &rtdb_history::frame_facts::AlignedFacts,
        ),
        Err(rtdb_adapter_protocol::seal_evidence::SealRefused::Discontinuous),
    );

    let mut after_birth = page.clone();
    after_birth.entries.push(page.entries[1].clone());
    assert_eq!(
        rtdb_adapter_protocol::seal_evidence::verify_restore_chain_page(
            &id,
            rtdb_adapter_protocol::seal_evidence::RestoreChainStart::FromHead(Some(&verified_head_restore)),
            &after_birth,
            &rtdb_history::frame_facts::AlignedFacts,
        ),
        Err(rtdb_adapter_protocol::seal_evidence::SealRefused::Discontinuous),
    );
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &after_birth, &rtdb_history::frame_facts::AlignedFacts).is_err());

    // Tampering previous_marker or appending an extra byte to plaintext fails verification.
    let mut tampered_prev = page.clone();
    tampered_prev.entries[0].opening.as_mut().unwrap().previous_marker = Some(3);
    assert!(rtdb_adapter_protocol::seal_evidence::verify_sealed_restore(&id, &tampered_prev.entries[0], &rtdb_history::frame_facts::AlignedFacts).is_err());
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &tampered_prev, &rtdb_history::frame_facts::AlignedFacts).is_err());

    let mut tampered_plaintext = page.clone();
    let mut extra = tampered_plaintext.entries[0].opening.as_ref().unwrap().plaintext.to_vec();
    extra.push(0);
    tampered_plaintext.entries[0].opening.as_mut().unwrap().plaintext = Bytes::from(extra);
    assert!(rtdb_adapter_protocol::seal_evidence::verify_sealed_restore(&id, &tampered_plaintext.entries[0], &rtdb_history::frame_facts::AlignedFacts).is_err());
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &tampered_plaintext, &rtdb_history::frame_facts::AlignedFacts).is_err());

    // A chain skipping a link or omitting `end` fails verification.
    let mut skipped_link = page.clone();
    skipped_link.entries.pop();
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &skipped_link, &rtdb_history::frame_facts::AlignedFacts).is_err());
    let mut missing_end = page.clone();
    missing_end.end = None;
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &missing_end, &rtdb_history::frame_facts::AlignedFacts).is_err());

    // Raising the restorable floor above marker 4 ends the chain with typed End::Floor carrying authenticated floor evidence.
    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 6, time_micros: Some(6) }, logkeeper_contract::Lsn(6)).await.unwrap();
    let floored_page = route.restore_chain(full_req).await.unwrap();
    crate::verbs::directory::restore_chain_reply(full_req, &floored_page, &rtdb_history::frame_facts::AlignedFacts).unwrap();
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
    assert!(crate::verbs::directory::restore_chain_reply(full_req, &no_evidence_floor, &rtdb_history::frame_facts::AlignedFacts).is_err());

    let mut tampered_heads = heads.clone();
    tampered_heads[0].last_restore.as_mut().unwrap().opening.as_mut().unwrap().previous_marker = None;
    assert!(crate::verbs::directory::head_evidence(&proto::HeadsRequest { databases: vec![query(db)], writer_epoch: None }, &tampered_heads, &rtdb_history::frame_facts::AlignedFacts).is_err());
}

#[tokio::test]
async fn retained_floor_answers_the_live_floor_and_pending_collection() {
    let fixture = Fixture::new();
    let db = fixture.create("orders", 45).await;
    let address = address(db);
    let (_, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    writer.as_ref().unwrap().send(Lsn(1), vec![evidence_record(writer.as_ref().unwrap().segment().id, b"at floor")]).unwrap().await.unwrap();
    let log = fixture.logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let floor = rtdb_log::restorable_floor::RestorableFloor { position: 1, time_micros: Some(5) };
    log.raise_restorable_floor(log.observe_head().await.unwrap(), floor, logkeeper_contract::Lsn(floor.position)).await.unwrap();

    let id = query(db).database_id;
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);
    assert_eq!(denied.retained_floor(DatabaseId::from_slice(&id).unwrap()).await, Err(Reason::Unauthorized(Default::default())));
    let route = fixture.heads.clone().bind(footprint_reader(&["orders"]).await, None);
    let reply = crate::verbs::retained_floor(&route, proto::RetainedFloorRequest { database_id: id.clone() }).await.unwrap();
    assert_eq!(reply.database_id, id);
    let Some(proto::retained_floor_reply::Outcome::Retained(retained)) = reply.outcome else { panic!("expected retained floor") };
    assert_eq!(retained.floor, Some(proto::Cut { database_id: id, position: 1, time_micros: Some(5) }));
    assert_eq!(retained.collected_before, 0);
    assert!(retained.seal.is_empty());
}

#[tokio::test]
async fn restorable_floors_key_every_incarnation_of_the_restore_chain_and_are_lowered_by_a_promotable_fork() {
    use proto::incarnation::Opened;
    use rtdb_cell::seal_history::SealHistory;
    use rtdb_history::frame_header::{FrameCoordinates, RestoredControlFields};
    use rtdb_log::{restorable_floor::RestorableFloor};

    let fixture = Fixture::new();
    let db = fixture.create("orders", 43).await;
    let db_address = address(db);
    let pool = Pool::new("pool");
    let store = rtdb_unit_store::memory::writer_for(db.0);
    fixture.heads.attach_seal_history(SealHistory::new(store.clone(), "domain".into()));

    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=3 {
        let frame = evidence_record_at(writer.segment().id, &(at + 1).to_be_bytes(), None, FrameCoordinates::aligned(1));
        writer.send(Lsn(at), vec![frame]).unwrap().await.unwrap();
    }
    let first_fields = RestoredControlFields {
        marker_position: Lsn(4),
        marker_version: rtdb_value::coord::Version(5),
        cap_position: rtdb_value::coord::Version(4),
        cap_time_micros: Some(4),
        previous_marker: None,
        restore_time_micros: Some(504),
    };
    let (first_record, first_frame, first_opening) = restored_evidence_record(writer.segment().id, first_fields, [0xd1; 32], b"first");
    writer.send(Lsn(4), vec![first_record]).unwrap().await.unwrap();
    for at in 5_u64..=6 {
        let frame = evidence_record_at(writer.segment().id, &(at + 1).to_be_bytes(), None, FrameCoordinates::aligned(1));
        writer.send(Lsn(at), vec![frame]).unwrap().await.unwrap();
    }
    let second_fields = RestoredControlFields {
        marker_position: Lsn(7),
        marker_version: rtdb_value::coord::Version(8),
        cap_position: rtdb_value::coord::Version(1),
        cap_time_micros: Some(1),
        previous_marker: Some(rtdb_value::coord::Version(5)),
        restore_time_micros: Some(501),
    };
    let (second_record, second_frame, second_opening) = restored_evidence_record(writer.segment().id, second_fields, [0xd2; 32], b"second");
    writer.send(Lsn(7), vec![second_record]).unwrap().await.unwrap();
    let seals = fixture.log.seals_after(&segment, Lsn(0), 7).await.unwrap();
    let log = fixture.logs.of(&pool).await.unwrap().database(db.0);
    for sealed in [
        sealed_restore_from_singleton(&segment.genesis, seals[3], first_frame, first_opening),
        sealed_restore_from_singleton(&segment.genesis, seals[6], second_frame, second_opening),
    ] {
        rtdb_unit_store::receipt_seals::record_restore_opening(
            store.as_ref(), "domain", db.0, &sealed, &rtdb_history::frame_facts::AlignedFacts,
        ).await.unwrap();
        log.scoped_heads.as_ref().unwrap().publish_last_restore(&log.db, &sealed).await.unwrap();
    }

    let id = query(db).database_id;
    let route = fixture.heads.clone().bind(footprint_reader(&["orders"]).await, None);
    let denied = fixture.heads.clone().bind(reader(&["other"]).await, None);
    assert_eq!(denied.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await, Err(Reason::Unauthorized(Default::default())));
    let request = proto::HeadsRequest {
        databases: vec![proto::HeadQuery { incarnation_name: Some("orders".into()), ..query(db) }],
        writer_epoch: None,
    };
    let heads = route.heads(rtdb_adapter_protocol::decode::cell::DecodedHeadsRequest::try_from(&request).unwrap().queries).await.unwrap();
    crate::verbs::directory::head_evidence(&request, &heads, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    let head = &heads[0];
    let generation = u128::from_be_bytes(head.incarnation_generation.as_ref().unwrap().as_ref().try_into().unwrap());
    assert_eq!(generation as u64, 7);
    let marker = head.last_restore.as_ref().unwrap();
    assert_eq!(marker.marker.as_ref().unwrap().position, 7);
    assert_eq!(marker.opening.as_ref().unwrap().marker_version, Some(8));

    let chain_request = rtdb_adapter_protocol::decode::cell::DecodedRestoreChain::try_from(
        proto::RestoreChainRequest { database_id: id.clone(), from_marker: None, writer_epoch: None },
    ).unwrap();
    let chain = route.restore_chain(chain_request).await.unwrap();
    crate::verbs::directory::restore_chain_reply(chain_request, &chain, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    let chain_markers = |page: &proto::RestoreChainPage| page.entries.iter().map(|entry| {
        let opening = entry.opening.as_ref().unwrap();
        (opening.marker_position, opening.marker_version.unwrap())
    }).collect::<Vec<_>>();
    assert_eq!(chain_markers(&chain), vec![(7, 8), (4, 5)]);
    let seals_request = |through| proto::SealsAfterRequest {
        database_id: id.clone(),
        start: Some(proto::seals_after_request::Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::copy_from_slice(&segment.id.0.to_be_bytes()),
            chain_base: Bytes::copy_from_slice(&logkeeper_contract::chain_base(segment.id)),
            position: 0,
        })),
        through: Some(proto::Cut { database_id: id.clone(), position: through, time_micros: None }),
        writer_epoch: None,
    };
    assert_eq!(route.seals_after(seals_request(7).try_into().unwrap()).await.unwrap().entries.len(), 7);
    let Err(Reason::Undone(undone)) = route.seals_after(seals_request(6).try_into().unwrap()).await else {
        panic!("LSN 6 has version 7 inside the undone interval");
    };
    assert_eq!(undone.restored_marker.unwrap().position, 8);
    assert_eq!(undone.cap.unwrap().position, 1);

    let cut = |position: u64| Some(proto::Cut { database_id: id.clone(), position, time_micros: Some(position as i64) });
    let restored_at = |marker| Some(proto::Incarnation { opened: Some(Opened::RestoredAt(marker)) });
    let birth = Some(proto::Incarnation { opened: Some(Opened::Birth(Empty {})) });
    let retired = |marker, marker_version, cap: u64| Some(proto::Retirement { marker, marker_version: Some(marker_version), cap: cut(cap) });
    let keyed = |floors: &proto::RestorableFloors| floors.incarnations.iter()
        .map(|entry| (entry.incarnation.clone(), entry.retired.clone(), entry.floor.as_ref().map(|floor| floor.position)))
        .collect::<Vec<_>>();

    // The floor 0 lies at or below both caps: every incarnation, live and retired, takes it.
    let floors = route.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    crate::verbs::directory::restorable_floors_reply(&id, &floors).unwrap();
    assert_eq!(keyed(&floors), vec![
        (restored_at(7), None, Some(0)),
        (restored_at(4), retired(7, 8, 1), Some(0)),
        (birth.clone(), retired(4, 5, 4), Some(0)),
    ]);
    assert!(floors.seal.is_empty(), "a call under a configured principal is answered unsealed");

    // Raised to 6, above both caps: the live incarnation takes the floor, the incarnation the restore at 7 retired
    // takes that restore's cap, and birth, retired at 4, lies wholly below the floor and is not listed.
    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor { position: 6, time_micros: Some(6) }, logkeeper_contract::Lsn(6)).await.unwrap();
    let floors = route.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    crate::verbs::directory::restorable_floors_reply(&id, &floors).unwrap();
    assert_eq!(floors.database_floor, cut(6));
    assert_eq!(keyed(&floors), vec![(restored_at(7), None, Some(6)), (restored_at(4), retired(7, 8, 1), Some(1))]);
    let chain = route.restore_chain(chain_request).await.unwrap();
    crate::verbs::directory::restore_chain_reply(chain_request, &chain, &rtdb_history::frame_facts::AlignedFacts).unwrap();
    assert_eq!(chain_markers(&chain), vec![(7, 8)]);
    let Some(proto::restore_chain_page::End::Floor(floor)) = chain.end else { panic!("the older restore is below the floor") };
    let Some(proto::restorable_floor::Evidence::Exact(sealed)) = &floor.evidence else { panic!("expected an Exact floor") };
    let floor_address = rtdb_adapter_protocol::seal_evidence::exact_floor_frame(
        &id, 6, sealed, floor.exact_frame.as_ref().unwrap(), &rtdb_history::frame_facts::AlignedFacts,
    ).unwrap();
    assert_eq!(floor_address, Lsn(5));
    let mut against_wrong_version = floor.clone();
    against_wrong_version.cut.as_mut().unwrap().position = 5;
    assert!(rtdb_adapter_protocol::seal_evidence::verify_restorable_floor(&id, &against_wrong_version, &rtdb_history::frame_facts::AlignedFacts).is_err());
    assert!(floors.targets.is_empty());

    // A promotable fork born at 5 lowers every floor above its birth cut to it.
    let child = uuid::Uuid::from_u128(0xf0);
    rtdb_unit_store::crypt::lineage::record_child(
        store.as_ref(), db.0, child, rtdb_unit_store::crypt::lineage::Birth::Fork { at: 5, as_of: Some(5) }, None,
    ).await.unwrap();
    let floors = route.restorable_floors(DatabaseId::from_slice(&id).unwrap()).await.unwrap();
    crate::verbs::directory::restorable_floors_reply(&id, &floors).unwrap();
    assert_eq!(floors.database_floor, cut(6));
    assert_eq!(keyed(&floors), vec![(restored_at(7), None, Some(5)), (restored_at(4), retired(7, 8, 1), Some(1))]);
    assert_eq!(floors.targets, vec![Bytes::copy_from_slice(child.as_bytes())]);

    let mut forged = floors.clone();
    forged.incarnations.swap(0, 1);
    assert!(crate::verbs::directory::restorable_floors_reply(&id, &forged).is_err());
}

/// Two keeper ranges over the reader's interval `[a, b)`: `expiring` (`[a, a\x80)`) whose live
/// reads below `floor` expire, and `steady` (`[a\x80, b)`) that never has an advance.
struct ScriptedRanges {
    expiring: rtdb_cell::pool_feed::RangeId,
    steady: rtdb_cell::pool_feed::RangeId,
    floor: u64,
    sampled_tail: std::sync::atomic::AtomicU64,
    live: std::sync::Mutex<BTreeMap<u64, rtdb_cell::pool_feed::KeeperAdvance>>,
    replayed: std::sync::Mutex<Option<Vec<rtdb_cell::pool_feed::KeeperAdvance>>>,
    replays: std::sync::Mutex<Vec<rtdb_cell::pool_feed::RangeCursor>>,
}

impl ScriptedRanges {
    fn new(floor: u64) -> Self {
        let range = |start: &[u8], end: &[u8]| rtdb_cell::pool_feed::RangeId {
            interval: rtdb_log::feed_key::FeedInterval { start: start.to_vec(), end: Some(end.to_vec()) },
            birth_view: 3,
        };
        Self {
            expiring: range(b"a", b"a\x80"),
            steady: range(b"a\x80", b"b"),
            floor,
            sampled_tail: std::sync::atomic::AtomicU64::new(1),
            live: Default::default(),
            replayed: Default::default(),
            replays: Default::default(),
        }
    }

    fn at(range_id: &rtdb_cell::pool_feed::RangeId, seq: u64) -> rtdb_cell::pool_feed::RangeCursor {
        rtdb_cell::pool_feed::RangeCursor { range_id: range_id.clone(), at: seq.to_be_bytes().to_vec() }
    }
}

#[async_trait::async_trait]
impl rtdb_cell::pool_feed::KeeperAdvanceSource for ScriptedRanges {
    fn admits_replay_bounds(&self, after: &rtdb_cell::pool_feed::RangeCursor, through: &rtdb_cell::pool_feed::RangeCursor) -> bool {
        after.range_id == through.range_id && after.at <= through.at
    }

    async fn lookup(
        &self,
        _selection: &[rtdb_log::feed_key::FeedInterval],
    ) -> std::result::Result<Vec<rtdb_cell::pool_feed::RangeRef>, Refusal> {
        Ok([&self.expiring, &self.steady]
            .into_iter()
            .map(|range_id| {
                let seq = if *range_id == self.expiring { self.sampled_tail.load(Ordering::Relaxed) } else { 1 };
                rtdb_cell::pool_feed::RangeRef { range_id: range_id.clone(), start_cursor: Self::at(range_id, seq) }
            })
            .collect())
    }

    async fn read(
        &self,
        cursor: &rtdb_cell::pool_feed::RangeCursor,
        _limit: usize,
    ) -> std::result::Result<rtdb_cell::pool_feed::RangePage, rtdb_cell::pool_feed::ReadRangeError> {
        use rtdb_cell::pool_feed::{RangePage, RangePageEnd, ReadRangeError};
        let idle = || RangePage { complete_through_us: None, entries: Vec::new(), end: RangePageEnd::More { next_cursor: cursor.clone() } };
        if cursor.range_id == self.steady {
            return Ok(idle());
        }
        assert_eq!(cursor.range_id, self.expiring);
        let seq = u64::from_be_bytes(cursor.at.as_slice().try_into().unwrap());
        if let Some(advance) = self.live.lock().unwrap().get(&seq).cloned() {
            return Ok(RangePage {
                complete_through_us: None,
                entries: vec![advance],
                end: RangePageEnd::More { next_cursor: Self::at(&self.expiring, seq + 1) },
            });
        }
        if seq < self.floor {
            return Err(ReadRangeError::CursorExpired { keeper_floor: self.floor.to_be_bytes().to_vec() });
        }
        Ok(idle())
    }

    async fn replay(
        &self,
        cursor: &rtdb_cell::pool_feed::RangeCursor,
        span: &rtdb_cell::pool_feed::ReplaySpan<'_>,
    ) -> std::result::Result<rtdb_cell::pool_feed::ReplayOutcome, rtdb_cell::pool_feed::ReadRangeError> {
        use rtdb_cell::pool_feed::{RangePage, RangePageEnd, ReplayGap, ReplayOutcome};
        assert_eq!(cursor.range_id, self.expiring, "only the expired range is replayed");
        self.replays.lock().unwrap().push(cursor.clone());
        let seq = u64::from_be_bytes(cursor.at.as_slice().try_into().unwrap());
        let ceiling = u64::from_be_bytes(span.to.as_deref().unwrap().try_into().unwrap());
        assert!(seq < ceiling);
        if let Some(advance) = self.live.lock().unwrap().get(&seq).cloned() {
            return Ok(ReplayOutcome::Page {
                examined: 1,
                page: RangePage {
                    entries: vec![advance], complete_through_us: None,
                    end: RangePageEnd::More { next_cursor: Self::at(&self.expiring, seq + 1) },
                },
            });
        }
        Ok(match self.replayed.lock().unwrap().clone() {
            Some(entries) => ReplayOutcome::Page {
                examined: entries.len(),
                page: RangePage {
                    complete_through_us: None,
                    entries,
                    end: RangePageEnd::More { next_cursor: Self::at(&self.expiring, ceiling) },
                },
            },
            None => ReplayOutcome::ReplayRefused {
                gap: ReplayGap { range: cursor.range_id.clone(), from: cursor.at.clone(), to: ceiling.to_be_bytes().to_vec() },
            },
        })
    }

    async fn await_advance(
        &self,
        _cursor: &rtdb_cell::pool_feed::RangeCursor,
        bound: std::time::Duration,
    ) -> std::result::Result<rtdb_cell::pool_feed::AdvanceWait, rtdb_cell::pool_feed::ReadRangeError> {
        tokio::time::sleep(bound).await;
        Ok(rtdb_cell::pool_feed::AdvanceWait::Elapsed)
    }
}

/// A capability-chain reader of the feed interval `[a, b)` in `pool`.
async fn feed_range_reader(fixture: &Fixture, store: rtdb_blob::RegisterSpace) -> Arc<Principal> {
    use rtdb_cell::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::capability::{Chain, Coverage, DUE_TICKET_MICROS, Leaf, RootCeiling, RootRef, RootRule, RootTransition};
    use rtdb_value::{key_range::KeyRange, names::{CellName, RootId}};

    let roots = GrantRoots::new(store, Cell::new("cell"));
    let key = NodeKey::generate().unwrap();
    let coverage = Coverage::KeyRanges { ranges: vec![KeyRange::bounded(b"a".to_vec(), b"b".to_vec()).unwrap()] };
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let root_id = RootId::try_from("range-reader".to_owned()).unwrap();
    roots.apply(1, RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { coverage: coverage.clone(), rights },
        rule: RootRule::Single { key: PublicKey::from_spki(key.spki()).unwrap() },
    }).await.unwrap();
    let watch = fixture.heads.pool_watch.get().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let now = rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros());
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = Leaf {
        cell: cell.clone(),
        root: RootRef::Operator(root_id),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: KeyDigest::from([7; 32]),
        coverage,
        rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
        access: None,
    };
    let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
    let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, signed).unwrap();
    let auth = Authenticator::open(
        AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    auth.admit_capability_chain(
        &chain.encode_cbor(),
        rtdb_crypto::ConnectionProof::Keyed([7; 32]),
        rtdb_auth::ChainBearer::KeyOnly,
        &watch.roots,
        watch.wall.now(),
    ).unwrap()
}

#[tokio::test]
async fn fired_deadline_prefix_pages_skip_unreadable_tables_before_counting_or_resuming() {
    use rtdb_cell::head_access::SealedChangesReader;
    use rtdb_unit_store::crypt::lineage_secrets::write_birth;
    use proto::fired_deadlines_page::Remainder;
    use rtdb_cell::{fired_dues::FiredDue, grant_roots::GrantRoots};
use rtdb_row_deadlines::{DueTarget, RowDeadlineIndex, RowDeadlineTimer};
    use rtdb_history::row_deadline::RowAddress;
    use rtdb_trust::capability::RootVersions;
    use rtdb_history::row_deadline::{Edit, Slots};
    use rtdb_value::id::TableRef;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let fixture = Fixture::with_registers(Registers::new(store.clone()));
    let pool = Pool::new("pool");
    let purpose = "owner";
    let memory = MemoryBudget::new(1 << 20);
    let objects = fixture.registers.shared().objects();
    let log = fixture.logs.of(&pool).await.unwrap();
    let storage = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(0)));
    let founder = Uuid::from_u128(101);
    write_birth(storage.storage().store(), founder, founder).await.unwrap();
    fixture.heads.attach_sealed_changes_reader(SealedChangesReader::new(pool.clone(), storage.storage().clone()));
    for (name, feed, ordinal) in [
        ("leases_a", b'b', 1_u128),
        ("leases_b", b'a', 2),
        ("leases_c", b'b', 3),
        ("leases_d", b'a', 4),
    ] {
        let db = fixture.create(name, (u128::from(feed) << 120) | ordinal).await;
        write_birth(storage.storage().store(), db.0, founder).await.unwrap();
        let table = TableRef::new("app", name);
        let row_key = b"lease".to_vec();
        let row = RowAddress { table: table.clone(), row_key: row_key.clone() };
        let event_id = Uuid::from_u128(ordinal);
        let mut slots = Slots::default();
        slots.edit(purpose, Edit::Set { at_micros: 10 }, || event_id).unwrap();
        let index = RowDeadlineIndex::new(objects, &memory, &pool, db);
        let armed = index.stage_rows(Default::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let (fired, _) = index.stage_fire(armed, row, purpose, event_id, 10).await.unwrap().unwrap();
        fixture.registers.fired_dues().record(&pool, &FiredDue {
            db, timer: RowDeadlineTimer {
                table, row_key, role: purpose.into(), at_micros: 10, event_id, target: DueTarget::Unsharded,
            },
        }).await.unwrap();
        let db_log = log.database(db.0);
        db_log.publish_row_deadline_fire(db_log.head().await.unwrap(), fired).await.unwrap();
    }

    GrantRoots::new(store.clone(), Cell::new("cell")).activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
    let principal = feed_range_reader(&fixture, store).await;
    let roots = &fixture.heads.pool_watch.get().unwrap().roots;
    roots.for_version(RootVersions { cell: 1, signer: 1 }).await.unwrap();
    tokio::time::timeout(Q, async {
        while roots.signer().is_none() {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();

    let backend = Arc::clone(&fixture.heads).bind(principal, None);
    let request = proto::FiredDeadlinesRequest {
        pool: pool.to_string(), table: None, table_prefix: Some(proto::Table { schema: "app".into(), name: "leases_".into() }),
        purpose: purpose.into(), row_key_prefix: Bytes::new(), continuation: None, limit: 1, writer_epoch: None,
    };
    let first = backend.fired_deadlines(request.clone().try_into().unwrap()).await.unwrap();
    let [due] = first.dues.as_slice() else { panic!("expected one readable due on the first page"); };
    assert_eq!(due.address.as_ref().unwrap().table.as_ref().unwrap().name, "leases_b");
    assert_eq!(due.owner, Some(0));
    assert_eq!(due.lineage_id.as_deref(), Some(founder.as_bytes().as_slice()));
    let Some(Remainder::Continuation(continuation)) = first.remainder else { panic!("expected a continuation"); };
    let cursor = proto::FiredDeadlinesCursor::decode(continuation.clone()).unwrap();
    assert!(cursor.after.ends_with(&Uuid::from_u128(2).simple().to_string()));

    let last = backend.fired_deadlines(proto::FiredDeadlinesRequest {
        continuation: Some(continuation), limit: 2, ..request
    }.try_into().unwrap()).await.unwrap();
    let [due] = last.dues.as_slice() else { panic!("expected one readable due on the last page"); };
    assert_eq!(due.address.as_ref().unwrap().table.as_ref().unwrap().name, "leases_d");
    assert_eq!(due.owner, Some(0));
    assert_eq!(due.lineage_id.as_deref(), Some(founder.as_bytes().as_slice()));
    assert_eq!(last.remainder, Some(Remainder::Complete(Empty {})));
}

/// The hot advance of `db` whose seal covers `at`.
async fn hot_advance(
    fixture: &Fixture,
    db_address: &DbRef,
    writer: &dyn logkeeper_contract::Writer,
    at: u64,
) -> (rtdb_cell::pool_feed::KeeperAdvance, logkeeper_contract::BatchSeal) {
    let segment = writer.segment();
    let seal = writer.committed_seal_holding(Lsn(at)).unwrap();
    let verifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    let observed = verifier.current_head(db_address).await.unwrap();
    let advance = rtdb_cell::pool_feed::KeeperAdvance {
        db: db_address.clone(),
        feed_key: segment.genesis.feed_key.clone().into(),
        head_version: observed.head.version.0,
        head: observed.head.value.clone(),
        annex_bytes: observed.head.annex.clone(),
        standing_bytes: Bytes::new(),
        previous_fired_root: None,
        source_id: 29,
        source_seq: at,
        seal: Some((Arc::new(segment.genesis.clone()), seal)),
        birth: None,
    };
    (advance, seal)
}

#[tokio::test]
async fn pool_head_replay_repairs_only_through_the_sample_then_the_watch_resumes() {
    use proto::pool_head_replay_page::Remainder;
    use rtdb_cell::pool_feed::{FeedPosition, PoolFeedVerifier, SealStep};

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(ScriptedRanges::new(5));
    let fixture = Fixture::with_advance_source(Registers::new(store.clone()), None, source.clone());
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let db_address = address(db);
    let (hot, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let segment = hot.value.segment().unwrap();
    let writer = writer.unwrap();
    for at in 1_u64..=4 {
        writer.send(Lsn(at), vec![evidence_record(writer.segment().id, &at.to_be_bytes())]).unwrap().await.unwrap();
    }
    let (repaired, repaired_seal) = hot_advance(&fixture, &db_address, writer.as_ref(), 4).await;
    assert_eq!(repaired_seal.previous_last, Lsn(3));
    *source.replayed.lock().unwrap() = Some(vec![repaired]);

    let verifier: PoolFeedVerifier = fixture.heads.access.feed_verifier("pool").await.unwrap().unwrap();
    let observed = verifier.current_head(&db_address).await.unwrap();
    let database_id = query(db).database_id;
    let held_seal = writer.committed_seal_holding(Lsn(1)).unwrap();
    let held = proto::PoolWatchDatabaseCursor {
        database_id: database_id.clone(),
        head: Some(super::pool_watch::wire_head(&observed, &db_address, &database_id).unwrap()),
        committed: Some(proto::Cut { database_id: database_id.clone(), position: 1, time_micros: Some(1) }),
        last: Some(seal_evidence(&segment.genesis, Some(&held_seal), proto::SealKind::Covering)),
    };
    let genesis = Arc::new(segment.genesis.clone());
    let feed_key: Bytes = segment.genesis.feed_key.clone().into();
    assert_eq!(
        super::pool_watch::seal_step(&verifier, &held, &feed_key, &genesis, &repaired_seal).await,
        Ok(SealStep::Advance),
        "the hot writer's seal chain verifies from the held seal through the retained segment after keeper replay",
    );

    let backend = Arc::clone(&fixture.heads).bind(feed_range_reader(&fixture, store).await, None);
    let interval = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
    let after = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap();
    source.sampled_tail.store(5, Ordering::Relaxed);
    let through = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap();
    writer.send(Lsn(5), vec![evidence_record(writer.segment().id, &5u64.to_be_bytes())]).unwrap().await.unwrap();
    let (next, next_seal) = hot_advance(&fixture, &db_address, writer.as_ref(), 5).await;
    source.live.lock().unwrap().insert(5, next);
    let request = proto::PoolHeadReplayRequest {
        pool: "pool".into(), interval: Some(interval.clone()), after: Some(after.clone()), through: Some(through.clone()),
        continuation: None,
        writer_epoch: None,
    };

    let equal = backend.pool_head_replay(proto::PoolHeadReplayRequest {
        after: Some(through.clone()), ..request.clone()
    }.try_into().unwrap()).await.unwrap();
    assert!(equal.changes.is_empty());
    assert_eq!(equal.remainder, Some(Remainder::Complete(Empty {})));
    let inverted = backend.pool_head_replay(proto::PoolHeadReplayRequest {
        after: Some(through), through: Some(after.clone()), ..request.clone()
    }.try_into().unwrap()).await;
    assert_eq!(inverted, Err(Reason::InvalidRequest(Empty {})));
    assert!(source.replays.lock().unwrap().is_empty());

    let page = backend.pool_head_replay(request.clone().try_into().unwrap()).await.unwrap();
    assert_eq!(page.from, request.after);
    assert_eq!(page.remainder, Some(Remainder::Complete(Empty {})));
    assert_eq!(*source.replays.lock().unwrap(), vec![ScriptedRanges::at(&source.expiring, 1)]);
    let [change] = page.changes.as_slice() else { panic!("expected the repaired advance: {:?}", page.changes) };
    assert_eq!(change.database_id, database_id);
    assert_eq!(change.committed.as_ref().unwrap().position, 4);
    let replayed_cursor = change.cursor.clone().unwrap();
    assert!(decode(replayed_cursor.last.as_ref().unwrap(), None).unwrap().1.unwrap().reseals(&repaired_seal));

    let position = page.position.clone().expect("a replay page carries the repaired position");
    assert_ne!(position.feed_position, after.feed_position);
    assert_eq!(position.intervals, vec![interval.clone()]);
    let repaired_position = FeedPosition::decode(&position.feed_position).unwrap();
    assert_eq!(
        repaired_position.cursors,
        vec![ScriptedRanges::at(&source.expiring, 5), ScriptedRanges::at(&source.steady, 1)],
        "only the expired range moves; the steady range keeps its cursor",
    );

    let resumed = backend.pool_watch(proto::PoolWatchRequest {
        owner_counters: false,
        pool: "pool".into(), intervals: vec![interval.clone()], position: Some(position),
        databases: vec![replayed_cursor], ..Default::default()
    }.try_into().unwrap()).await.unwrap();
    assert_eq!(source.replays.lock().unwrap().len(), 1, "the repaired position needs no second repair");
    let [change] = resumed.changes.as_slice() else { panic!("expected the next live advance: {:?}", resumed.changes) };
    assert_eq!(change.committed.as_ref().unwrap().position, 5);
    let live = change.cursor.as_ref().unwrap().last.as_ref().unwrap();
    assert!(decode(live, None).unwrap().1.unwrap().reseals(&next_seal));
    assert_eq!(
        FeedPosition::decode(&resumed.position.unwrap().feed_position).unwrap().cursors,
        vec![ScriptedRanges::at(&source.expiring, 6), ScriptedRanges::at(&source.steady, 1)],
    );
}

#[tokio::test]
async fn pool_head_replay_delivers_the_changes_before_a_gap_as_more_then_refuses_only_the_lost_range() {
    use proto::pool_head_replay_page::Remainder;
    use rtdb_cell::pool_feed::FeedPosition;

    let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let source = Arc::new(ScriptedRanges::new(5));
    let fixture = Fixture::with_advance_source(Registers::new(store.clone()), None, source.clone());
    let db = fixture.create("orders", u128::from(b'a') << 120).await;
    let db_address = address(db);
    let (_, writer) = fixture.log.seal(logkeeper_contract::SealEnvelope::new(&db_address, logkeeper_contract::HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None }))
        .await.unwrap().into_parts();
    let writer = writer.unwrap();
    writer.send(Lsn(1), vec![evidence_record(writer.segment().id, &1u64.to_be_bytes())]).unwrap().await.unwrap();
    let (first, first_seal) = hot_advance(&fixture, &db_address, writer.as_ref(), 1).await;
    source.live.lock().unwrap().insert(1, first);

    let backend = Arc::clone(&fixture.heads).bind(feed_range_reader(&fixture, store).await, None);
    let interval = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
    let after = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap();
    source.sampled_tail.store(5, Ordering::Relaxed);
    let through = backend.feed_position(proto::FeedPositionRequest {
        pool: "pool".into(), intervals: vec![interval.clone()], ..Default::default()
    }.try_into().unwrap()).await.unwrap();
    let request = proto::PoolHeadReplayRequest {
        pool: "pool".into(), interval: Some(interval.clone()), after: Some(after), through: Some(through),
        continuation: None,
        writer_epoch: None,
    };

    let page = backend.pool_head_replay(request.clone().try_into().unwrap()).await.unwrap();
    let [change] = page.changes.as_slice() else { panic!("expected the change before the gap: {:?}", page.changes) };
    assert_eq!(change.committed.as_ref().unwrap().position, 1);
    assert!(decode(change.cursor.as_ref().unwrap().last.as_ref().unwrap(), None).unwrap().1.unwrap().reseals(&first_seal));
    let Some(Remainder::Continuation(continuation)) = page.remainder.clone() else {
        panic!("a page stopped by a gap is never complete: {:?}", page.remainder)
    };
    assert_eq!(Some(&continuation), page.position.as_ref().map(|position| &position.feed_position));
    assert_eq!(
        FeedPosition::decode(&continuation).unwrap().cursors,
        vec![ScriptedRanges::at(&source.expiring, 2), ScriptedRanges::at(&source.steady, 1)],
    );

    let lost = backend.pool_head_replay(proto::PoolHeadReplayRequest { continuation: Some(continuation), ..request }.try_into().unwrap()).await;
    assert_eq!(
        *source.replays.lock().unwrap(),
        vec![ScriptedRanges::at(&source.expiring, 1), ScriptedRanges::at(&source.expiring, 2), ScriptedRanges::at(&source.expiring, 2)],
        "each replay starts at the exact held cursor and never past the gap",
    );
    assert_eq!(lost, Err(Reason::PoolHeadReplayHistoryLoss(proto::refusal::PoolHeadReplayHistoryLoss {
        interval: Some(proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"a\x80")) }),
    })));
}
