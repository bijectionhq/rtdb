use std::{sync::{Arc, OnceLock, atomic::{AtomicU8, AtomicUsize, Ordering}}};

use bytes::Bytes;
use crate::protocol::{proto, seal_evidence::test_log::PacketWriter};
pub(super) use crate::protocol::seal_evidence::test_log::terms;
use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PasswordHash, Principal};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::head_access::HeadAccess;
use rtdb_cell::maintenance::due_store::DueStore;
use rtdb_cell::seal_history::StoredSealHistory;
use rtdb_cell::test_support::hosted_cell::HostedCell;
use rtdb_cell_records::records::ControlFamily;
use rtdb_cell_registers::pool_logs::{PoolLogs, ScopedLog};
use rtdb_cell_registers::records::{
    CommittedRestore, ControlRecords, EndingOrder, NameRecord, NamedRecord, Opening, ParkedEnd, ParkedSeal, Recorded, RecordedFloor,
    RetentionEdit, SeatedWriter, StandingRecord,
};
use rtdb_cell_registers::standing::{KeptSeal, Standing, TerminalDecision};
use rtdb_frame_evidence::frame_header::{FrameCoordinates, RestoredControlFields};
use rtdb_history::lineage::Birth;
use rtdb_log::CommittedPacket;
use rtdb_reclaim_ledger::receipt_seals::{self, KeptRestore};
use rtdb_store::register::{CasOutcome, Cell, Db, Expected, NodeId, Pool, RegisterStore, Tagged};
use rtdb_crypto::evidence::{PoolSigner as TestPoolSigner, SignerCustody};
use rtdb_trust::rights::{Right, RightSet};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, TerminalCut, WriterEpoch};
use rtdb_unit_store::{memory::WRITER_LINEAGE, publication::UploadTag, unit_store::UnitStore};
use rtdb_value::{error::Result, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{CellHeadsCollaborators, NodeHeads, PoolWatch};

/// The logs of the cell as the heads read them, with a count of the reads. One log answers for every pool.
struct CountedLogs {
    log: ScopedLog,
    reads: AtomicUsize,
}

#[async_trait::async_trait]
impl PoolLogs for CountedLogs {
    async fn of(&self, _pool: &Pool) -> Result<ScopedLog> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        Ok(self.log.clone())
    }
}

/// The write-ahead log of the pool's one keeper as the feed pulls it: the commits that a test names, numbered from 1. What a
/// database holds comes from its own log.
#[derive(Default)]
pub(super) struct NamedCommits {
    commits: std::sync::Mutex<Vec<rtdb_log::CommitHint>>,
    /// The commits up to this one are gone.
    trimmed: std::sync::atomic::AtomicU64,
    pub(super) reads: AtomicUsize,
    pool: OnceLock<(ScopedLog, ControlRecords)>,
}

impl NamedCommits {
    pub(super) fn name(&self, db: Db, end: u64) {
        self.commits.lock().unwrap().push(rtdb_log::CommitHint {
            database: db.0.into(), through: Lsn(end),
        });
    }

    /// Forgets every commit named so far.
    pub(super) fn trim(&self) {
        self.trimmed.store(self.commits.lock().unwrap().len() as u64, Ordering::Relaxed);
    }

    fn pool(&self) -> &(ScopedLog, ControlRecords) { self.pool.get().unwrap() }
}

#[async_trait::async_trait]
impl rtdb_pool_feed::CommitSource for NamedCommits {
    async fn keepers(&self) -> Result<rtdb_pool_feed::KeeperRoster> {
        Ok(rtdb_pool_feed::KeeperRoster { keepers: vec![rtdb_log::SourceId(1)], complete: true })
    }

    async fn read_commits(
        &self, source: rtdb_log::SourceId, since: u64, max: u32,
    ) -> std::result::Result<rtdb_log::CommitPage, rtdb_log::StorageRefusal> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let commits = self.commits.lock().unwrap();
        let trimmed = self.trimmed.load(Ordering::Relaxed);
        let from = if since < trimmed || since > commits.len() as u64 { trimmed } else { since };
        let told: Vec<_> = commits.iter().skip(from as usize).take(max as usize).cloned().collect();
        let cursor = |sequence| rtdb_log::FeedCursor { source, store: rtdb_log::StoreId(1), sequence };
        Ok(rtdb_log::CommitPage {
            from: cursor(from), next: cursor(from + told.len() as u64), hints: told,
        })
    }

    async fn feed_key(&self, db: Uuid) -> Result<Option<Bytes>> {
        let named = self.pool().1.named(&Cell::new("cell"), Db(db)).await?;
        Ok(named.map(|record| rtdb_domain::feed_key::at_birth(&record.value.feed_key, db).into()))
    }

    async fn databases(&self, after: Option<Uuid>, limit: usize) -> Result<rtdb_pool_feed::DatabasePage> {
        let (databases, more) = self.pool().1.pool_databases_after(&Cell::new("cell"), &Pool::new("pool"), after.map(Db), limit).await?;
        Ok(rtdb_pool_feed::DatabasePage { databases: databases.into_iter().map(|db| db.0).collect(), more })
    }

    async fn observe(&self, db: Uuid, feed_key: Bytes, hint: Option<Lsn>) -> Result<Option<rtdb_pool_feed::FeedChange>> {
        let (scoped, records) = self.pool();
        rtdb_cell_registers::feed_standing::read_feed_change(records, scoped.log.as_ref(), scoped.scope.db(db), feed_key, hint).await
    }
}

/// A principal that may read the databases named in `grants` and no others.
pub async fn reader(grants: &[&str]) -> Arc<Principal> {
    configured_reader(grants, rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read))).await
}

pub async fn footprint_reader(grants: &[&str]) -> Arc<Principal> {
    configured_reader(grants, rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadFootprint))).await
}

pub async fn configured_reader(grants: &[&str], grant: rtdb_auth::PolicyGrant) -> Arc<Principal> {
    let auth = Authenticator::open(AuthConfig::UserList {
        users: [("reader".into(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret", rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("reader".into(), grants.iter().map(|name| (name.to_string(), grant.clone())).collect())].into(),
    }, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
    auth.verify_password("reader", "secret").await.unwrap()
}

/// One cell, and the heads route of a node that writes none of its databases. The evidence of its logs is kept in the store of
/// the cell.
pub struct Fixture {
    pub cell: HostedCell,
    logs: Arc<CountedLogs>,
    /// The number of the last node that opened a writer.
    node: AtomicU8,
    pub registers: DueStore,
    pub heads: Arc<NodeHeads>,
}

fn history_of(cell: &HostedCell) -> StoredSealHistory {
    StoredSealHistory::new(Arc::clone(cell.store()), cell.storage().domain_name().to_owned())
}

/// A cell whose records lie beside the directory's in `registers`.
fn cell_over(registers: &DueStore) -> HostedCell {
    HostedCell::reclaiming_in(Arc::new(|| Timestamp(1)), registers.directory().shared().clone())
}

impl Fixture {
    pub fn watch_authority(&self) -> (&Arc<rtdb_auth::policy_cache::PolicyCache>, &dyn bijection_effects::WallClock) {
        let watch = self.heads.pool_watch.as_ref().unwrap();
        (&watch.roots, watch.wall.as_ref())
    }

    pub fn new() -> Self {
        Self::with_registers(DueStore::in_memory())
    }

    pub fn with_registers(registers: DueStore) -> Self {
        Self::with_parts(registers, CellHeadsCollaborators::default())
    }

    pub fn with_parts(registers: DueStore, collaborators: CellHeadsCollaborators) -> Self {
        Self::with_history(registers, Arc::default(), collaborators, |access| access)
    }

    pub(super) fn with_pool_envelope(source: rtdb_cell_membership::pool_envelope::PoolEnvelopeSource) -> Self {
        Self::with_history(
            DueStore::in_memory(), Arc::default(), CellHeadsCollaborators::default(), |access| access.with_pool_envelope(source),
        )
    }

    pub(super) fn with_commits(registers: DueStore, source: Arc<NamedCommits>) -> Self {
        Self::with_history(registers, source, CellHeadsCollaborators::default(), |access| access)
    }

    /// A fixture whose heads were built before the storage of the cell opened.
    pub(super) fn before_storage() -> Self {
        let registers = DueStore::in_memory();
        let cell = cell_over(&registers);
        Self::over(cell, registers, Arc::default(), CellHeadsCollaborators::default(), |access| access)
    }

    fn with_history(
        registers: DueStore, source: Arc<NamedCommits>, collaborators: CellHeadsCollaborators,
        completed: impl FnOnce(HeadAccess) -> HeadAccess,
    ) -> Self {
        let cell = cell_over(&registers);
        let collaborators = CellHeadsCollaborators { seal_history: Some(history_of(&cell)), ..collaborators };
        Self::over(cell, registers, source, collaborators, completed)
    }

    fn over(
        cell: HostedCell, registers: DueStore, source: Arc<NamedCommits>, collaborators: CellHeadsCollaborators,
        completed: impl FnOnce(HeadAccess) -> HeadAccess,
    ) -> Self {
        let scoped = cell.logs().observer_pool();
        assert!(source.pool.set((scoped.clone(), registers.control_records())).is_ok(), "a source serves one fixture");
        let feed = Arc::new(rtdb_pool_feed::PoolFeed::new(rtdb_effects::system::monotonic(), source));
        let logs = Arc::new(CountedLogs { log: scoped.clone(), reads: AtomicUsize::new(0) });
        let grants = rtdb_cell_registers::grant_roots::GrantSource::new(registers.directory().shared().clone(), Cell::new("cell"), Pool::new("pool"));
        let effects = rtdb_effects::system::effects();
        let follower = rtdb_auth::policy_cache::signer_watch::SignerWatch::new(Arc::clone(effects.monotonic()), grants, SeedCustody(1));
        let watch = PoolWatch::new(
            "pool".into(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), scoped.log, follower.freshness(),
        );
        let heads = NodeHeads::new(completed(HeadAccess::new(
            registers.clone(), Arc::clone(&logs) as Arc<dyn PoolLogs>, Some((Pool::new("pool"), feed)), Cell::new("cell"),
        )), &rtdb_frame_evidence::frame_facts::AlignedFacts, CellHeadsCollaborators {
            pool_watch: Some(watch), ..collaborators
        });
        drop(tokio::spawn(follower.follow(CancellationToken::new())));
        Self { cell, logs, node: AtomicU8::new(0), registers, heads }
    }

    /// Opens the history that heads built by [`Self::before_storage`] lack.
    pub(super) fn open_storage(&self) { self.heads.bind_seal_history(history_of(&self.cell)); }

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
        self.born(db).await;
        db
    }

    /// Gives the bound `db` its log and its standing, parked on the empty root.
    pub async fn born(&self, db: Db) { self.cell.create(db.0).await; }

    /// How often the heads read a log since the last call.
    pub fn log_reads(&self) -> usize { self.logs.reads.swap(0, Ordering::Relaxed) }

    pub async fn standing(&self, db: Db) -> Tagged<StandingRecord> { self.cell.logs().standing(db.0).await.unwrap() }

    /// The first writer of `db`, which signed that it was created empty.
    pub async fn write(&self, db: Db) -> FrameWriter<'_> {
        self.write_born(db, FrameCoordinates::default(), |writer_epoch| Birth::Created { database: db.0.into(), writer_epoch, terms: terms() }).await
    }

    /// The first writer of `db`. It appends `birth` at the first position, whose version `line` tells, and has the seat then.
    pub async fn write_born(&self, db: Db, line: FrameCoordinates, birth: impl FnOnce(WriterEpoch) -> Birth) -> FrameWriter<'_> {
        let (prior, mut writer) = self.opened(db, line).await;
        assert_eq!(writer.log.last, Lsn(0), "a log has one birth");
        let packet = writer.log.birth(birth(writer.log.epoch)).await;
        let packet = writer.keep(packet);
        writer.take_seat(&prior, Some(packet)).await;
        writer
    }

    /// The next writer of `db`, which takes the log over at its last record.
    pub async fn rewrite(&self, db: Db) -> FrameWriter<'_> {
        let (prior, writer) = self.opened(db, FrameCoordinates::default()).await;
        writer.take_seat(&prior, None).await;
        writer
    }

    async fn opened(&self, db: Db, line: FrameCoordinates) -> (Tagged<StandingRecord>, FrameWriter<'_>) {
        let node = self.node.fetch_add(1, Ordering::Relaxed) + 1;
        let log = self.cell.logs().pool_log(node).log;
        let prior = self.standing(db).await;
        let log = PacketWriter::open(log.as_ref(), db.0.into(), line).await;
        (prior, FrameWriter { fixture: self, db, node, log, unarchived: Vec::new(), receipt: None })
    }

    async fn retain(&self, db: Db, edit: RetentionEdit) {
        let prior = self.standing(db).await;
        written(self.records().retain(&Cell::new("cell"), &prior, edit).await.unwrap());
    }

    pub fn records(&self) -> ControlRecords { self.registers.control_records() }

    /// Ends `db` at `through` by `order`, and answers the revision of the standing that says so.
    pub async fn end(&self, db: Db, through: u64, order: EndingOrder) -> u64 {
        let prior = self.standing(db).await;
        self.records().end_at(&Cell::new("cell"), &prior, through, order).await.unwrap().applied().unwrap();
        self.standing(db).await.value.revision()
    }

    /// Ends `db` as lost to `successor`, and answers the revision of the standing that says so. The keepers here declare no loss,
    /// so the proof on record is none. Only a reader that asks the log about it can tell.
    pub(super) async fn lose(&self, db: Db, successor: Uuid, through: u64) -> u64 {
        let standings = |records: &ControlRecords| records.store().family::<serde_json::Value>(ControlFamily::DatabaseStanding.declaration());
        let (cell, records) = (Cell::new("cell"), self.records());
        let ended = ControlRecords::on(RegisterStore::in_memory());
        let end = Standing::Ended(TerminalDecision::Lost { successor, end_position: through });
        ended.create_standing(&cell, db, &end).await.unwrap().applied().unwrap();
        let (register, id) = (standings(&records), db.to_string());
        let key = register.key(cell.as_str(), &[&id]).unwrap();
        let body = standings(&ended).read(&key).await.unwrap().unwrap().value["body"].clone();
        let Tagged { value: mut record, tag } = register.read(&key).await.unwrap().unwrap();
        let revision = record["revision"].as_u64().unwrap() + 1;
        for (field, value) in [("body", body), ("loss_proof", "AQ".into()), ("revision", revision.into()), ("seat", serde_json::Value::Null)] {
            record[field] = value;
        }
        register.cas(Expected::at(&key, Some(&tag)).unwrap(), &record).await.unwrap().applied().unwrap();
        self.standing(db).await.value.revision()
    }

    pub(super) async fn read(&self, principal: Arc<Principal>, queries: &[proto::HeadQuery]) -> Vec<proto::HeadEvidence> {
        Arc::clone(&self.heads).bind(principal, None).heads(crate::protocol::decode::cell::DecodedHeadsRequest::unchallenged(queries.iter().map(|query| DatabaseId::from_slice(&query.database_id).unwrap().into()).collect())).await.into_parts().0
    }

}

fn written(edit: Recorded) {
    assert!(matches!(edit, Recorded::Written(CasOutcome::Applied(_))), "the record changes: {edit:?}");
}

/// A writer that has the seat of a database of a [`Fixture`].
pub struct FrameWriter<'a> {
    fixture: &'a Fixture,
    db: Db,
    node: u8,
    pub log: PacketWriter,
    unarchived: Vec<CommittedPacket>,
    receipt: Option<KeptSeal>,
}

impl FrameWriter<'_> {
    async fn take_seat(&self, prior: &Tagged<StandingRecord>, birth: Option<CommittedPacket>) {
        let opened_at = if birth.is_some() { Lsn(0) } else { self.log.last };
        let seat = SeatedWriter::new(NodeId::new(format!("n{}", self.node)), [self.node; 32], self.log.epoch, opened_at);
        written(self.fixture.records().seat_writer(&Cell::new("cell"), prior, &Opening { seat, birth }).await.unwrap());
    }

    /// Remembers `packet` for the archive and as the receipt of a park.
    fn keep(&mut self, packet: CommittedPacket) -> CommittedPacket {
        self.receipt = Some(KeptSeal::of_packet(&packet));
        self.unarchived.push(packet.clone());
        packet
    }

    /// Commits a transaction at `micros`.
    pub async fn commit(&mut self, micros: i64) -> CommittedPacket {
        let packet = self.log.commit(micros).await;
        self.keep(packet)
    }

    /// Commits transactions up to the position `through`, one to a packet and each at the time that its version numbers.
    pub async fn commit_through(&mut self, through: u64) {
        while self.log.last < Lsn(through) {
            let packet = self.log.commit_group(self.log.last.0 + 1, None).await;
            self.keep(packet);
        }
    }

    /// Commits the frame of a restore at the marker of `fields`.
    pub async fn restore(&mut self, fields: RestoredControlFields, salt: [u8; 32], plaintext: &[u8]) -> KeptRestore {
        let (packet, opening) = self.log.restore(fields, salt, plaintext).await;
        KeptRestore { packet: self.keep(packet), opening }
    }

    /// Keeps the evidence of `restore`, and then names it on the standing.
    pub async fn record_restore(&self, restore: KeptRestore) {
        let (cell, fields) = (&self.fixture.cell, restore.opening.fields);
        let (keys, store) = self.sealing();
        receipt_seals::keep_restore_opening(
            &store, cell.storage().domain_name(), self.db.0, restore, cell.observer_log().as_ref(),
        ).await.unwrap();
        keys.publish().await.unwrap();
        let frame = fields.marker_position.0;
        self.fixture.retain(self.db, RetentionEdit::Restore(CommittedRestore {
            retry: [u8::try_from(frame).unwrap(); 32],
            target: TerminalCut { position: fields.cap_position.0, time_micros: fields.cap_time_micros },
            source_through: frame - 1, frame,
        })).await;
    }

    /// Archives in one pack every packet that is not archived yet.
    pub async fn archive(&mut self) {
        let cell = &self.fixture.cell;
        let (history, scoped) = (history_of(cell), cell.logs().observer_pool());
        let archive = history.archive(&scoped, self.db);
        let (keys, store) = self.sealing();
        let pack = archive.keep(&store, &self.unarchived).await.unwrap();
        keys.publish().await.unwrap();
        archive.publish(pack).await.unwrap();
        self.unarchived.clear();
    }

    /// The store that seals what a writer of this database keeps, and the keys that it seals under.
    fn sealing(&self) -> (Arc<rtdb_keys::keyrings::PublicationKeys>, Arc<UnitStore>) {
        let units = self.fixture.cell.store();
        let tag = UploadTag::writer(Arc::clone(units), self.db.0, WriterEpoch::GENESIS);
        UnitStore::clone(units).confined_to(WRITER_LINEAGE).publication(tag)
    }

    /// Raises the restorable floor to the version of the record at `at`, which has to be archived for a reader to see why.
    pub async fn raise_floor(&self, at: Lsn, time_micros: i64) {
        let position = self.log.line.version(at).unwrap().0;
        let floor = RecordedFloor { position, time_micros: Some(time_micros), frame: Some(at.0) };
        self.fixture.retain(self.db, RetentionEdit::Raise { floor, image_through: None }).await;
    }

    /// Parks the log on the root that `root` digests, keeps the receipt of the last packet, and leaves the seat. The parked cut
    /// has the time `time_micros`.
    pub async fn park(self, root: [u8; 32], time_micros: Option<i64>) {
        let (cell, records) = (Cell::new("cell"), self.fixture.records());
        self.log.writer.park(self.log.last, root).await.unwrap();
        if let Some(sealed) = self.receipt {
            records.keep_parked_seal(&cell, self.db, &ParkedSeal { writer_epoch: self.log.epoch.0, sealed }).await.unwrap().applied().unwrap();
        }
        let end = ParkedEnd {
            through: self.log.last.0, version: self.log.line.version(self.log.last).unwrap(), time_micros, last_masking: 0,
        };
        let prior = self.fixture.standing(self.db).await;
        written(records.vacate_writer(&cell, &prior, self.log.epoch, end).await.unwrap());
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

/// Issue a direct role for a feed or route read.
pub async fn route_feed_roles(
    fixture: &Fixture, store: rtdb_blob::RegisterSpace,
) -> impl Fn(rtdb_trust::acl::Coverage, RightSet) -> Arc<Principal> {
    use rtdb_cell_registers::grant_roots::GrantRoots;
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use rtdb_identity::NodeKey;
    use rtdb_auth::token::{DatabaseToken, DatabaseClaims};
    use rtdb_trust::acl::Coverage;
    use rtdb_domain::names::{CellName};

    let key = NodeKey::generate(rtdb_effects::system::entropy().as_ref()).unwrap();
    let roots = GrantRoots::new(store, Cell::new("cell"));
    roots.install_test_epoch().await.unwrap();
    roots.genesis(&rtdb_trust::access::AssignmentRoot::new(PublicKey::from_spki(key.spki()).unwrap())).await.unwrap();
    let watch = fixture.heads.pool_watch.as_ref().unwrap();
    watch.roots.for_version(rtdb_trust::policy::PolicyVersions { cell: 1, signer: 0 }).await.unwrap();
    let wall_now = watch.wall.now();
    let now = rtdb_value::timestamp::Timestamp(wall_now.as_micros());
    let auth = Authenticator::open(AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None)
        .await.unwrap();
    let roots = Arc::clone(&watch.roots);
    move |coverage, rights| {
        let cell_name = CellName::try_from("cell".to_owned()).unwrap();
        let leaf = DatabaseClaims {
            pool_ceiling: rtdb_trust::acl::PoolCeiling::CellWide,
            cell: cell_name.clone(),
            issued_at: rtdb_value::timestamp::Timestamp(now.0),
            subject_key: KeyDigest::from([7; 32]),
            coverage,
            rights,
            expires_at: rtdb_value::timestamp::Timestamp(now.0 + 30_000_000),
            access: None,
        };
        let signed = Signed::sign(&leaf, key.signer().as_ref()).unwrap();
        let chain = DatabaseToken::from_signed(signed).unwrap();
        auth.admit_test_token(
            &chain.encode_cbor(), rtdb_crypto::ConnectionProof::Keyed([7; 32]), rtdb_auth::TokenSubject::KeyOnly, &roots, wall_now,
        ).unwrap()
    }
}
