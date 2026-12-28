use std::{collections::BTreeMap, sync::Arc, time::Duration};

use bytes::Bytes;
use {bijection_object_store::{Condition, Objects, RegisterError, Tag}, logkeeper::{KeeperSet, Log, LogConfig}, logkeeper_testkit::MemoryRegisters};
use {logkeeper_proto::{Birth, BoxFuture, Head, Versioned, WriteResult}, logkeeper_contract::{EvidenceVerifier, NodeId, Record, root_digest}};
use logkeeper_testkit::{CountingPort, CountingRegisters, MemoryKeepers, MemorySegmentKeys};
use crate::protocol::{decode::data::FootprintQuery, proto};
use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PasswordHash, Principal};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_registers::pool_logs::PoolLogs;
use rtdb_cell::head_access::HeadAccess;
use rtdb_cell_registers::records::{NameRecord, NamedRecord};
use rtdb_cell::maintenance::due_store::DueStore;
use rtdb_domain::placement::{DbRef, PoolId, Scope};
use rtdb_fold_persisted::durable_roots::{ColdImage, put_birth_root};
use rtdb_log::{PoolLog, database_scope::CellWriteFence, log_address, scoped_head::ScopedHeadRegisters, writer_seal::WriterSeal};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_trust::{capability::{PoolSigner as TestPoolSigner, SignerCustody}, rights::{Right, RightSet}};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{CellHeadsCollaborators, NodeHeads, PoolWatch};

pub fn footprint_query(database: Db) -> FootprintQuery {
    FootprintQuery::Database(DatabaseId(database.0.into_bytes()))
}

pub(super) const Q: Duration = Duration::from_millis(1000);

fn placed_in(pool: &str) -> Scope {
    Scope {
        cell: "cell".to_owned().try_into().unwrap(),
        pool: PoolId::new("domain".to_owned().try_into().unwrap(), pool.to_owned().try_into().unwrap()),
    }
}

/// The pool of every database that a [`Fixture`] creates.
pub(super) fn placed() -> Scope { placed_in("pool") }

pub fn address(db: Db) -> DbRef { placed().db(db.0) }

struct RouteLogs {
    log: Arc<Log>,
    scoped_heads: Arc<ScopedHeadRegisters>,
    verifier: Arc<dyn EvidenceVerifier>,
    destination: Arc<std::sync::OnceLock<PoolLog>>,
    cell_fence: Arc<std::sync::OnceLock<Arc<dyn CellWriteFence>>>,
}

#[async_trait::async_trait]
impl PoolLogs for RouteLogs {
    async fn of(&self, pool: &Pool) -> Result<PoolLog> {
        if let Some(destination) = self.destination.get()
            && pool.as_str() == destination.scope.pool.name.as_str()
        {
            return Ok(destination.clone());
        }
        let log = PoolLog::new(Arc::clone(&self.log), Arc::clone(&self.verifier), rtdb_log::CellLimits::TEST_DEFAULT, placed())
            .with_scoped_heads(Arc::clone(&self.scoped_heads));
        Ok(match self.cell_fence.get() {
            Some(fence) => log.with_cell_write_fence(Arc::clone(fence)),
            None => log,
        })
    }
}

pub(super) struct ChangingRegisters {
    pub(super) inner: MemoryRegisters,
    pub(super) after_get: std::sync::Mutex<Option<Bytes>>,
    pub(super) reads: std::sync::atomic::AtomicUsize,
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

/// The write-ahead log of the pool's one keeper as the feed pulls it: the commits that a test names, numbered from 1. What a
/// database holds comes from its own log.
#[derive(Default)]
pub(super) struct NamedCommits {
    commits: std::sync::Mutex<Vec<logkeeper_proto::CommittedSeal>>,
    /// The commits up to this one are gone.
    trimmed: std::sync::atomic::AtomicU64,
    pub(super) reads: std::sync::atomic::AtomicUsize,
    pool: std::sync::OnceLock<(Arc<dyn PoolLogs>, rtdb_cell_registers::records::ControlRecords)>,
}

impl NamedCommits {
    pub(super) fn name(&self, db: Db, segment: logkeeper_contract::SegmentId, end: u64) {
        self.commits.lock().unwrap().push(logkeeper_proto::CommittedSeal {
            log: log_address::log_id(db.0), segment, end_lsn: logkeeper_contract::Lsn(end), seal_digest: [0; 32],
        });
    }

    /// Forgets every commit named so far.
    pub(super) fn trim(&self) {
        self.trimmed.store(self.commits.lock().unwrap().len() as u64, std::sync::atomic::Ordering::Relaxed);
    }

    fn pool(&self) -> &(Arc<dyn PoolLogs>, rtdb_cell_registers::records::ControlRecords) { self.pool.get().unwrap() }
}

#[async_trait::async_trait]
impl rtdb_pool_feed::CommitSource for NamedCommits {
    async fn keepers(&self) -> Result<rtdb_pool_feed::KeeperRoster> {
        Ok(rtdb_pool_feed::KeeperRoster { keepers: vec![logkeeper_contract::KeeperId(1)], complete: true })
    }

    async fn read_commits(
        &self, _keeper: logkeeper_contract::KeeperId, since: u64, max: u32,
    ) -> logkeeper_proto::ReadResult<logkeeper_proto::CommitPage> {
        use std::sync::atomic::Ordering;

        self.reads.fetch_add(1, Ordering::Relaxed);
        let commits = self.commits.lock().unwrap();
        let trimmed = self.trimmed.load(Ordering::Relaxed);
        let from = if since < trimmed || since > commits.len() as u64 { trimmed } else { since };
        let told: Vec<_> = commits.iter().skip(from as usize).take(max as usize).cloned().collect();
        Ok(logkeeper_proto::CommitPage {
            store: logkeeper_contract::StoreIncarnation(1), from_wal_seq: from, next_wal_seq: from + told.len() as u64, commits: told,
        })
    }

    async fn feed_key(&self, db: Uuid) -> Result<Option<Bytes>> {
        let named = self.pool().1.named(&Cell::new("cell"), Db(db)).await?;
        Ok(named.map(|record| rtdb_log::feed_key::at_birth(&record.value.feed_key, db).into()))
    }

    async fn databases(&self, after: Option<Uuid>, limit: usize) -> Result<rtdb_pool_feed::DatabasePage> {
        let (databases, more) = self.pool().1.pool_databases_after(&Cell::new("cell"), &Pool::new("pool"), after.map(Db), limit).await?;
        Ok(rtdb_pool_feed::DatabasePage { databases: databases.into_iter().map(|db| db.0).collect(), more })
    }

    async fn observe(
        &self, db: Uuid, feed_key: Bytes, _claim: Option<(logkeeper_contract::SegmentId, logkeeper_contract::Lsn)>,
    ) -> Result<Option<rtdb_pool_feed::FeedChange>> {
        rtdb_cell::head_access::read_feed_change(&self.pool().0.of(&Pool::new("pool")).await?.database(db), feed_key).await
    }
}

/// The root of a database born empty.
pub(super) fn empty_birth() -> ColdImage {
    use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement};
    ColdImage::empty(
        rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32])),
    ).unwrap()
}

/// The bytes of [`empty_birth`] that a head register names by digest.
pub(super) fn empty_root() -> Bytes { empty_birth().root }

pub fn evidence_record(segment: logkeeper_contract::SegmentId, bytes: &[u8]) -> Record {
    evidence_record_with_birth(segment, bytes, None)
}

pub(super) fn evidence_record_with_birth(segment: logkeeper_contract::SegmentId, bytes: &[u8], birth: Option<rtdb_history::lineage::Birth>) -> Record {
    evidence_record_at(segment, bytes, birth, Default::default())
}

pub fn evidence_record_at(
    segment: logkeeper_contract::SegmentId,
    bytes: &[u8], birth: Option<rtdb_history::lineage::Birth>, coordinates: rtdb_frame_evidence::frame_header::FrameCoordinates,
) -> Record {
    use rtdb_frame_evidence::frame_header::{ContinuingHeader, FrameHeader, ContinuingTime, FrameOpening, hiding_digest, record_leaf};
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
    Record::new(bytes, commit)
}

pub fn restored_evidence_record(
    segment: logkeeper_contract::SegmentId,
    fields: rtdb_frame_evidence::frame_header::RestoredControlFields,
    record_salt: [u8; 32],
    plaintext: &[u8],
) -> (Record, rtdb_frame_evidence::frame_header::FrameOpening, rtdb_frame_evidence::frame_header::RestoredRecordOpening) {
    use rtdb_frame_evidence::frame_header::{ContinuingHeader, FrameHeader, ContinuingTime, FrameOpening, RestoredRecordOpening, hiding_digest, record_leaf, restore_open_salt};
    let restore_opening = RestoredRecordOpening {
        fields,
        salt: restore_open_salt(&record_salt),
    };
    let header = FrameHeader::Continuing(ContinuingHeader { segment, idle_rounds: Vec::new(),
        time: ContinuingTime::Untimed,
        coordinates: rtdb_frame_evidence::frame_header::FrameCoordinates::aligned_at(fields.marker_position, fields.marker_version).unwrap(),
        digest: hiding_digest(&record_salt, plaintext),
        commitment: Some(rtdb_frame_evidence::frame_header::HeaderCommitment::Restore(restore_opening.digest().unwrap())),
    });
    let frame_opening = FrameOpening { header, record_leaf: record_leaf(&record_salt, plaintext) };
    let commit = frame_opening.commitment().unwrap();
    let bytes = rtdb_log::segment_log::commitment::StoredFrame {
        opening: frame_opening.clone(),
        ciphertext: b"fixture restored ciphertext",
    }.encode().unwrap();
    (Record::new(bytes, commit), frame_opening, restore_opening)
}

pub fn sealed_restore_from_singleton(
    genesis: &logkeeper_proto::SegmentGenesis,
    seal: logkeeper_contract::BatchSeal,
    frame_opening: rtdb_frame_evidence::frame_header::FrameOpening,
    opening: rtdb_frame_evidence::frame_header::RestoredRecordOpening,
) -> rtdb_log::sealed_frame::SealedRestore {
    let witness = WriterSeal { genesis: genesis.clone(), seal: Some(seal) };
    let batch = rtdb_log::sealed_frame::SealedFrames::open(witness.clone(), vec![frame_opening], logkeeper_contract::Replication::Standard).unwrap();
    let [frame] = <[rtdb_log::sealed_frame::FrameProof; 1]>::try_from(batch.into_parts().1).unwrap();
    rtdb_log::sealed_frame::SealedRestore { sealed: witness, frame, opening }
}

/// A principal that may read the databases named in `grants` and no others.
pub async fn reader(grants: &[&str]) -> Arc<Principal> {
    configured_reader(grants, rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadProtected))).await
}

pub async fn footprint_reader(grants: &[&str]) -> Arc<Principal> {
    configured_reader(grants, rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadFootprint).with(Right::ReadProtected))).await
}

pub async fn configured_reader(grants: &[&str], grant: rtdb_auth::PolicyGrant) -> Arc<Principal> {
    let auth = Authenticator::open(AuthConfig::UserList {
        users: [("reader".into(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret", rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("reader".into(), grants.iter().map(|name| (name.to_string(), grant.clone())).collect())].into(),
    }, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
    auth.verify_password("reader", "secret").await.unwrap()
}

/// A pool's log over counting keepers and a counting head register, and the directory's registers beside it.
pub struct Fixture {
    pub(super) memory: MemoryKeepers,
    keepers: Arc<CountingPort>,
    head_registers: Arc<CountingRegisters>,
    pub logs: Arc<dyn PoolLogs>,
    destination: Arc<std::sync::OnceLock<PoolLog>>,
    pub(super) cell_fence: Arc<std::sync::OnceLock<Arc<dyn CellWriteFence>>>,
    pub log: Arc<Log>,
    scoped_heads: Arc<ScopedHeadRegisters>,
    pub(super) changing: Arc<ChangingRegisters>,
    feed: Arc<rtdb_pool_feed::PoolFeed>,
    pub registers: DueStore,
    pub heads: Arc<NodeHeads>,
}

impl Fixture {
    pub fn watch_authority(&self) -> (&Arc<rtdb_trust::trust_roots::TrustRootFreshness>, &dyn bijection_effects::WallClock) {
        let watch = self.heads.pool_watch.as_ref().unwrap();
        (&watch.roots, watch.wall.as_ref())
    }

    pub fn new() -> Self {
        Self::with_registers(DueStore::in_memory())
    }

    pub fn with_registers(registers: DueStore) -> Self {
        Self::with_parts(registers, CellHeadsCollaborators::default())
    }

    pub fn with_collaborators(collaborators: CellHeadsCollaborators) -> Self {
        Self::with_parts(DueStore::in_memory(), collaborators)
    }

    pub fn with_parts(registers: DueStore, collaborators: CellHeadsCollaborators) -> Self {
        Self::with_source(registers, Arc::default(), collaborators, None)
    }

    pub(super) fn with_pool_envelope(source: rtdb_cell_membership::pool_envelope::PoolEnvelopeSource) -> Self {
        Self::with_access(
            DueStore::in_memory(), Arc::default(), CellHeadsCollaborators::default(), None,
            |access| access.with_pool_envelope(source),
        )
    }

    /// A fixture whose retained-history reads open through a cut-view opener over the fixture's own pool log.
    pub fn with_sealed_changes(registers: DueStore, opener: rtdb_writer::DatabaseOpener) -> Self {
        Self::with_source(registers, Arc::default(), CellHeadsCollaborators::default(), Some(opener))
    }

    pub(super) fn with_commits(registers: DueStore, source: Arc<NamedCommits>) -> Self {
        Self::with_source(registers, source, CellHeadsCollaborators::default(), None)
    }

    /// A fixture whose store holds the empty birth root of database `n`, which [`Self::create`] then names in its head.
    pub(super) async fn with_birth_root(registers: DueStore, source: Arc<NamedCommits>, n: u128) -> Self {
        let database = Uuid::from_u128(n);
        let store = rtdb_unit_store::memory::writer_for(database);
        put_birth_root(store.as_ref(), database, &empty_birth(), None).await.unwrap();
        Self::with_source(registers, source, CellHeadsCollaborators {
            seal_history: Some(rtdb_cell::seal_history::StoredSealHistory::new(store, "domain".into())), ..Default::default()
        }, None)
    }

    fn with_source(
        registers: DueStore,
        source: Arc<NamedCommits>,
        collaborators: CellHeadsCollaborators,
        sealed_opener: Option<rtdb_writer::DatabaseOpener>,
    ) -> Self {
        Self::with_access(registers, source, collaborators, sealed_opener, |access| access)
    }

    fn with_access(
        registers: DueStore,
        source: Arc<NamedCommits>,
        collaborators: CellHeadsCollaborators,
        sealed_opener: Option<rtdb_writer::DatabaseOpener>,
        completed: impl FnOnce(HeadAccess) -> HeadAccess,
    ) -> Self {
        let mut collaborators = collaborators;
        let memory = MemoryKeepers::new(3, 3, u64::try_from(Q.as_millis()).unwrap()).in_cluster(log_address::cluster(&placed().cell)).unwrap();
        let group = log_address::group_ref(&placed());
        let keepers = CountingPort::new(memory.port([1; 32], NodeId(1), group.cluster.clone(), group.owner.clone()));
        let changing = Arc::new(ChangingRegisters { inner: MemoryRegisters::new(), after_get: Default::default(), reads: Default::default() });
        let head_registers = CountingRegisters::new(changing.clone());
        let scoped_heads = Arc::new(ScopedHeadRegisters::new(head_registers.clone()));
        let segment_keys = Arc::new(MemorySegmentKeys::new());
        memory.read_keys(segment_keys.copies());
        let log = Arc::new(Log::new(
            keepers.clone(), scoped_heads.clone(), segment_keys.clone(), KeeperSet::new(memory.members()),
            group.cluster, group.owner, LogConfig::new(Q), memory.identities(),
            rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap());
        scoped_heads.bind_log(&log, placed(), rtdb_log::scoped_head::LogRecords::Frames).unwrap();
        let feed = Arc::new(rtdb_pool_feed::PoolFeed::new(rtdb_effects::system::monotonic(), source.clone()));
        let destination = Arc::new(std::sync::OnceLock::new());
        let cell_fence = Arc::new(std::sync::OnceLock::new());
        let logs: Arc<dyn PoolLogs> = Arc::new(RouteLogs {
            log: Arc::clone(&log), scoped_heads: Arc::clone(&scoped_heads), verifier: memory.identities(),
            destination: Arc::clone(&destination), cell_fence: Arc::clone(&cell_fence),
        });
        assert!(source.pool.set((Arc::clone(&logs), registers.control_records())).is_ok(), "a source serves one fixture");
        if let Some(opener) = sealed_opener {
            let pool_log = PoolLog::new(Arc::clone(&log), memory.identities(), rtdb_log::CellLimits::TEST_DEFAULT, placed())
                .with_scoped_heads(Arc::clone(&scoped_heads));
            collaborators.sealed_changes_reader = Some(rtdb_cell::head_access::SealedChangesReader::new(rtdb_cell::cut_views::CutViews::new(
                Pool::new("pool"), pool_log, opener, rtdb_budget::memory::MemoryBudget::new(64 << 20), 1 << 20, 64,
            )));
        }
        let source = rtdb_cell_registers::grant_roots::GrantSource::new(registers.directory().shared().clone(), Cell::new("cell"), Pool::new("pool"));
        let effects = rtdb_effects::system::effects();
        let follower = rtdb_trust::trust_roots::signer_watch::SignerWatch::new(Arc::clone(effects.monotonic()), source, SeedCustody(1));
        let watch = PoolWatch::new("pool".into(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), follower.freshness());
        let heads = NodeHeads::new(completed(HeadAccess::new(
            registers.clone(), Arc::clone(&logs), Some((Pool::new("pool"), Arc::clone(&feed))), Cell::new("cell"),
        )), &rtdb_frame_evidence::frame_facts::AlignedFacts, CellHeadsCollaborators {
            pool_watch: Some(watch), ..collaborators
        });
        drop(tokio::spawn(follower.follow(CancellationToken::new())));
        Self { memory, keepers, head_registers, logs, destination, cell_fence, log, scoped_heads, changing, feed, registers, heads }
    }

    pub(super) fn add_destination(&self, pool: &Pool) -> PoolLog {
        use rtdb_log::keeper::{LogTier, Placement};
        let scope = placed_in(pool.as_str());
        let group = log_address::group_ref(&scope);
        let port = self.memory.port([2; 32], NodeId(2), group.cluster, group.owner);
        let tier = LogTier::new(
            rtdb_log::keeper::KeeperBoundary::standard(port, Placement::Static(self.memory.members())),
            self.head_registers.clone(),
            scope.cell.clone(), scope.pool.clone(), Q.as_millis() as u64, LogConfig::new(Q), self.memory.identities(),
            Arc::new(MemorySegmentKeys::new()), rtdb_log::keeper::node_ports(&rtdb_effects::system::effects())).unwrap();
        let log = PoolLog::new(tier.log().unwrap(), self.memory.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope)
            .with_scoped_heads(tier.scoped_heads());
        assert!(self.destination.set(log.clone()).is_ok());
        log
    }

    pub async fn bind(&self, name: &str, n: u128) -> Db {
        self.bind_with_birth_access(name, n, Some(rtdb_history::attachment::tenant_access::TenantAccess::Open)).await
    }

    pub(super) async fn bind_with_birth_access(&self, name: &str, n: u128, birth_access: Option<rtdb_history::attachment::tenant_access::TenantAccess>) -> Db {
        let (cell, pool, db) = (Cell::new("cell"), Pool::new("pool"), Db(Uuid::from_u128(n)));
        self.registers.control_records().create_named(&cell, db, &NamedRecord { birth_access, ..NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()) }).await.unwrap();
        self.registers.control_records().claim_route(&cell, name, &pool, db, true).await.unwrap();
        self.registers.control_records().put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
        db
    }

    /// A database bound to `name` in the pool, born parked.
    pub async fn create(&self, name: &str, n: u128) -> Db {
        let db = self.bind(name, n).await;
        self.born(db, &empty_root()).await.unwrap();
        db
    }

    /// Writes the first head of `db` over the birth root that `root` refers to.
    pub async fn born(&self, db: Db, root: &[u8]) -> WriteResult<Versioned<Head>> {
        self.log.birth(&log_address::log_ref(&address(db)), Birth::empty(log_address::log_id(db.0), root_digest(root))).await
    }

    /// The keeper calls and head register calls since the last take, by kind.
    pub fn take(&self) -> (BTreeMap<&'static str, usize>, BTreeMap<&'static str, usize>) {
        (self.keepers.counts.take(), self.head_registers.counts.take())
    }

    pub(super) async fn read(&self, principal: Arc<Principal>, queries: &[proto::HeadQuery]) -> Vec<proto::HeadEvidence> {
        Arc::clone(&self.heads).bind(principal, None).heads(crate::protocol::decode::cell::DecodedHeadsRequest::unchallenged(queries.iter().map(|query| DatabaseId::from_slice(&query.database_id).unwrap().into()).collect())).await.into_parts().0
    }

}

pub(super) struct SeedCustody(pub(super) u8);

impl SignerCustody for SeedCustody {
    async fn stage(&self, version: u64) -> Result<TestPoolSigner> {
        Ok(TestPoolSigner::new(version, &[self.0; 32]))
    }

    async fn open(&self, version: u64) -> Result<TestPoolSigner> {
        self.stage(version).await
    }
}

pub fn query(db: Db) -> proto::HeadQuery {
    proto::HeadQuery { database_id: Bytes::copy_from_slice(db.0.as_bytes()), incarnation_name: None }
}

/// Capability chains under a whole-cell root with Read, ReadProtected and ReadFootprint.
pub async fn route_feed_chains(fixture: &Fixture, store: rtdb_blob::RegisterSpace) -> impl Fn(rtdb_trust::capability::Coverage, RightSet) -> Arc<Principal> {
    chains_within(fixture, store, RightSet::only(Right::Read).with(Right::ReadFootprint).with(Right::ReadProtected)).await
}

/// Chains under a root of the whole cell whose rights are `ceiling`.
pub(super) async fn chains_within(
    fixture: &Fixture, store: rtdb_blob::RegisterSpace, ceiling: RightSet,
) -> impl Fn(rtdb_trust::capability::Coverage, RightSet) -> Arc<Principal> {
    use rtdb_cell_registers::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_trust::capability::{DatabaseToken, Coverage, DUE_TICKET_MICROS, DatabaseClaims, RootCeiling, RootRef};
    use rtdb_domain::names::{CellName, RootId};

    let key = NodeKey::generate(rtdb_effects::system::entropy().as_ref()).unwrap();
    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.install_test_epoch().await.unwrap();
    let root_id = RootId::try_from("assignment".to_owned()).unwrap();
    roots.genesis(&rtdb_trust::access::AssignmentRoot::new(PublicKey::from_spki(key.spki()).unwrap())).await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    watch.roots.for_version(rtdb_trust::capability::RootVersions { cell: 1, signer: 0 }).await.unwrap();
    let wall_now = watch.wall.now();
    let now = rtdb_value::timestamp::Timestamp(wall_now.as_micros());
    let auth = Authenticator::open(AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None)
        .await.unwrap();
    let roots = Arc::clone(&watch.roots);
    move |coverage, rights| {
        let cell_name = CellName::try_from("cell".to_owned()).unwrap();
        let leaf = DatabaseClaims {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            cell: cell_name.clone(),
            root: RootRef::Operator(root_id.clone()),
            root_version: 1,
            issued_at: rtdb_value::timestamp::Timestamp(now.0),
            subject_key: KeyDigest::from([7; 32]),
            coverage,
            rights,
            expires_at: rtdb_value::timestamp::Timestamp(now.0 + DUE_TICKET_MICROS),
            access: None,
        };
        let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
        let chain = DatabaseToken::from_signed(signed).unwrap();
        auth.admit_test_token(
            &chain.encode_cbor(), rtdb_crypto::ConnectionProof::Keyed([7; 32]), rtdb_auth::TokenSubject::KeyOnly, &roots, wall_now,
        ).unwrap()
    }
}
