use rtdb_erasure::{ByReachability, Collected, ErasureOptions, ErasureStorage, ParkedFloorReader, Reclamation};
use rtdb_fold_persisted::catalog::roots::FollowedSuccessors;
use rtdb_catalog::Successors;
use rtdb_unit_store::unit_store::UnitStore;

use rtdb_fold_contract::domain_reclaim::DisposalProgress;
use rtdb_fold_persisted::domain_reclaim::{DomainFloor, DomainReclaim};

use std::{sync::{Arc, atomic::{AtomicI64, Ordering}}, time::Duration};

use rtdb_storage_encoding::coord::Lsn;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_catalog::Limits;
use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_keys::memory::{LocalKeyService, ManualLeaseClock};
use rtdb_blob::{BlobStore as _, memory::MemoryBlobStore, probe::Probe};
use rtdb_unit_contract::StorageRoot;
use rtdb_unit_store::{retirement::ObjectRetirement, unit_store::PlaintextTier};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use uuid::Uuid;

use rtdb_fold_contract::durable_roots::ForkCut;
use crate::{DatabaseOpener, DatabaseSettings, OpenerParts, PoolPorts, pipeline::WriterCore};

use rtdb_fold_persisted::domain_reclaim::EndedDatabase;
use rtdb_log::{DurableRoot, RtdbLog};
use rtdb_writer_retention::standing::{Standings, memory::MemoryStandings};

use crate::cell_logs::{CellLogs, cell_keepers, cell_keepers_with_lease};

pub const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
pub const CHILD: Uuid = Uuid::from_u128(0x223456789abcdef0123456789abcdef0);
pub const SIBLING: Uuid = Uuid::from_u128(0x623456789abcdef0123456789abcdef0);
pub const OTHER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);

/// The directory's conditional store as a decorator of its provider leaf: its writes fail while `failing` is set, and it
/// counts the reads of masking marks.
pub struct Marks {
    inner: Arc<dyn rtdb_blob::BlobStore>,
    pub failing: std::sync::atomic::AtomicBool,
    pub reads: std::sync::atomic::AtomicU64,
    pub suspension_reads: std::sync::atomic::AtomicU64,
}

impl Marks {
    /// The marks over a memory leaf of their own, and the register space that reaches the leaf through them.
    fn opened() -> (Arc<Self>, rtdb_blob::RegisterSpace) {
        let leaf = MemoryBlobStore::new("marks");
        let marks = Arc::new(Self {
            inner: leaf.clone(), failing: Default::default(), reads: Default::default(), suspension_reads: Default::default(),
        });
        let (opened, _) = leaf.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |_| Arc::clone(&marks) as Arc<dyn rtdb_blob::BlobStore>)
            .expect("a memory leaf opens at its root");
        (marks, opened.registers)
    }

    fn write(&self, key: &rtdb_unit_contract::key::ObjectKey) -> rtdb_unit_contract::error::Result<()> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(rtdb_unit_contract::error::Error::Remote { key: key.to_string(), message: "The directory is unavailable".into() });
        }
        Ok(())
    }

    fn observe(&self, key: &rtdb_unit_contract::key::ObjectKey) {
        let register = key.as_str().strip_prefix(rtdb_unit_contract::FamilySpace::Register.prefix()).and_then(|key| key.strip_prefix('/')).unwrap_or(key.as_str());
        if register.contains("/rtdb-erase-ledger/masking-mark/") {
            self.reads.fetch_add(1, Ordering::SeqCst);
        }
        if register.starts_with("suspension/") {
            self.suspension_reads.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[async_trait::async_trait]
impl rtdb_blob::BlobStore for Marks {
    fn namespace(&self) -> &rtdb_blob::NamespaceId { self.inner.namespace() }
    async fn create(&self, key: &rtdb_unit_contract::key::ObjectKey, bytes: bytes::Bytes) -> rtdb_unit_contract::error::Result<rtdb_blob::CreateOutcome> {
        self.write(key)?;
        self.inner.create(key, bytes).await
    }
    async fn replace(&self, key: &rtdb_unit_contract::key::ObjectKey, tag: &rtdb_blob::Tag, bytes: bytes::Bytes) -> rtdb_unit_contract::error::Result<rtdb_blob::ReplaceOutcome> {
        self.write(key)?;
        self.inner.replace(key, tag, bytes).await
    }
    async fn delete_tagged(&self, key: &rtdb_unit_contract::key::ObjectKey, tag: &rtdb_blob::Tag) -> rtdb_unit_contract::error::Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
    async fn read(&self, key: &rtdb_unit_contract::key::ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &rtdb_blob::ReadContext) -> rtdb_unit_contract::error::Result<bytes::Bytes> {
        self.inner.read(key, range, ctx).await
    }
    async fn head(&self, key: &rtdb_unit_contract::key::ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_unit_contract::error::Result<rtdb_blob::BlobMeta> { self.inner.head(key, ctx).await }
    async fn get_tagged(&self, key: &rtdb_unit_contract::key::ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_unit_contract::error::Result<Option<(bytes::Bytes, rtdb_blob::Tag)>> {
        self.observe(key);
        self.inner.get_tagged(key, ctx).await
    }
    async fn list_page(
        &self, prefix: Option<&rtdb_unit_contract::key::ObjectKey>, continuation: Option<&rtdb_blob::ListContinuation>, limit: usize, ctx: &rtdb_blob::ReadContext,
    ) -> rtdb_unit_contract::error::Result<rtdb_blob::ListPage> {
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }
    async fn stage(&self, key: &rtdb_unit_contract::key::ObjectKey, payload: rtdb_blob::StagePayload) -> rtdb_unit_contract::error::Result<rtdb_blob::UploadToken> {
        self.write(key)?;
        self.inner.stage(key, payload).await
    }
    async fn complete(&self, token: &rtdb_blob::UploadToken) -> rtdb_unit_contract::error::Result<rtdb_blob::CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &rtdb_blob::UploadToken) -> rtdb_unit_contract::error::Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
    async fn completed(&self, token: &rtdb_blob::UploadToken) -> rtdb_unit_contract::error::Result<Option<rtdb_blob::BlobMeta>> { self.inner.completed(token).await }
    fn certifies_tagged_absence(&self) -> bool { true }
}

/// One cell: a head register, a domain store and key service, and a clock the test moves.
pub struct Cell {
    pub logs: CellLogs,
    /// The domain's objects as the cell's node reads and writes them, past no fault: [`Self::domain`].
    pub store: Arc<UnitStore>,
    /// The domain's units, opened at [`Self::leaf`] past no fault.
    pub domain: UnitStore,
    /// The provider leaf every space of the domain is stored in.
    pub leaf: Arc<MemoryBlobStore>,
    /// The fault the writers' storage reaches the leaf through ([`Probe::fail_next_write`]).
    pub faults: Arc<Probe>,
    /// What every path reaches the leaf with: the reads and listings the cell's node has issued.
    reads: Arc<Probe>,
    pub time: Arc<AtomicI64>,
    pub keyrings: Arc<UnitKeyrings>,
    pub storage: DatabaseOpener,
    pub incidents: Arc<rtdb_observe::recording::IncidentRecorder>,
    /// The domain's job planning and building, over the storage's units.
    pub jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    pub marks: Arc<Marks>,
    /// The directory registers [`Self::marks`] decorates.
    marks_space: rtdb_blob::RegisterSpace,
    pub passes: ErasureStorage,
    /// The same passes behind [`Self::faults`]: a stop of the store ends a pass at that write or deletion.
    pub faulted_passes: ErasureStorage,
    /// The clock the cell's keyrings and masking marks are leased on.
    lease: Arc<ManualLeaseClock>,
    /// What destroys the key series of a disposed database.
    pub key_retirement: rtdb_keys::KeyRetirement,
    /// The keys that [`Self::key_retirement`] destroys.
    pub keys: Arc<LocalKeyService>,
}

/// The recovery region's copies of the domain's objects, each at the key where the leaf of the domain stores it.
#[derive(Clone)]
pub struct RegionCopies(pub Arc<MemoryBlobStore>);

#[async_trait::async_trait]
impl rtdb_unit_store::unit_store::RecoveryCopies for RegionCopies {
    fn bucket_name(&self) -> &str { "recovery" }

    async fn ship(&self, key: &rtdb_unit_contract::key::ObjectKey, sealed: bytes::Bytes) -> rtdb_unit_contract::error::Result<()> {
        let stored = rtdb_unit_contract::unit_name::stored_key(key)?;
        if let rtdb_blob::CreateOutcome::Occupied = self.0.create(&stored, sealed.clone()).await?
            && self.read(key).await?.is_some_and(|copy| copy != sealed)
        {
            return Err(rtdb_unit_contract::error::Error::ConflictingObject(key.to_string()));
        }
        Ok(())
    }

    async fn read(&self, key: &rtdb_unit_contract::key::ObjectKey) -> rtdb_unit_contract::error::Result<Option<bytes::Bytes>> {
        let stored = rtdb_unit_contract::unit_name::stored_key(key)?;
        Ok(self.0.get_tagged(&stored, &rtdb_blob::ReadContext::foreground()).await?.map(|(copy, _)| copy))
    }

    async fn retire(&self, key: &rtdb_unit_contract::key::ObjectKey) -> rtdb_unit_contract::error::Result<()> {
        let stored = rtdb_unit_contract::unit_name::stored_key(key)?;
        if let Some((_, tag)) = self.0.get_tagged(&stored, &rtdb_blob::ReadContext::foreground()).await? {
            self.0.delete_tagged(&stored, &tag).await?;
        }
        Ok(())
    }
}

/// The units a provider `leaf` holds, opened under `keyrings` and `tier` as another node would open them.
pub fn open_leaf(leaf: &Arc<MemoryBlobStore>, keyrings: Arc<UnitKeyrings>, tier: PlaintextTier) -> UnitStore {
    let (opened, _) = leaf.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).expect("a memory leaf opens at its root");
    UnitStore::open_provider(&std::env::temp_dir(), opened, keyrings, tier).expect("a unit store opens over the leaf").0
}

/// Keyrings in memory, leased on `clock`.
fn leased_keyrings(clock: &Arc<ManualLeaseClock>) -> Arc<UnitKeyrings> {
    rtdb_keys::memory::memory_keyrings(clock.clone()).expect("a key home in memory opens")
}

impl Cell {
    /// How many reads of row units (`~objects/…`) have reached the cell's leaf.
    pub fn row_reads(&self) -> u64 {
        let rows = format!("{}/~objects", rtdb_unit_contract::FamilySpace::Unit.prefix());
        self.reads.reads_under(&rtdb_unit_contract::key::ObjectKey::new(rows).expect("the row-unit family is a valid key"))
    }

    pub fn ledger_lists(&self) -> u64 {
        [DATABASE, CHILD].into_iter().map(|issuer| {
            let [entries, revocations, ..] = rtdb_erase_ledger::erase_ledger::prefixes(self.storage.domain_name(), issuer).unwrap();
            let directory = |prefix: &rtdb_unit_contract::scoped_path::ScopedObjectPath| rtdb_unit_contract::unit_name::stored_key(prefix.key())
                .expect("an erase-ledger prefix is a unit key");
            self.reads.lists_of(&directory(&entries)) + self.reads.lists_of(&directory(&revocations))
        }).sum()
    }

    /// The directory registers' space, reached through [`Self::marks`].
    pub fn marks_space(&self) -> rtdb_blob::RegisterSpace { self.marks_space.clone() }

    /// The cell's store as a node reads it: its units opened under their keyrings.
    pub fn units(&self) -> Arc<UnitStore> {
        Arc::clone(&self.store)
    }

    /// `key`'s bytes as the leaf holds them, a unit's sealed: read past every unit store, as a backup would copy them.
    pub async fn raw(&self, key: &rtdb_unit_contract::key::ObjectKey) -> rtdb_unit_contract::error::Result<bytes::Bytes> {
        let stored = rtdb_unit_contract::unit_name::stored_key(key)?;
        self.leaf.read(&stored, None, &rtdb_blob::ReadContext::foreground()).await
    }

    /// Whether the leaf holds `key`, whatever its keyring entry says.
    pub async fn stored(&self, key: &rtdb_unit_contract::key::ObjectKey) -> bool {
        self.raw(key).await.is_ok()
    }

    /// Writes `bytes` at `key` in the leaf, replacing what is there, past every unit store: a unit's bytes as given.
    pub async fn plant(&self, key: &rtdb_unit_contract::key::ObjectKey, bytes: bytes::Bytes) {
        let stored = rtdb_unit_contract::unit_name::stored_key(key).unwrap();
        if let rtdb_blob::CreateOutcome::Occupied = self.leaf.create(&stored, bytes.clone()).await.unwrap() {
            let current = self.leaf.head(&stored, &rtdb_blob::ReadContext::foreground()).await.unwrap();
            assert!(matches!(self.leaf.replace(&stored, &current.tag, bytes).await.unwrap(), rtdb_blob::ReplaceOutcome::Replaced(_)));
        }
    }

    /// Deletes `key` from the leaf past the domain's retirement, if it is there: an object lost under the cell's readers.
    pub async fn lose(&self, key: &rtdb_unit_contract::key::ObjectKey) {
        let stored = rtdb_unit_contract::unit_name::stored_key(key).unwrap();
        if let Ok(current) = self.leaf.head(&stored, &rtdb_blob::ReadContext::foreground()).await {
            assert!(self.leaf.delete_tagged(&stored, &current.tag).await.unwrap().is_deleted(), "{key} is lost");
        }
    }

    /// A leaf of its own holding `keys` as this cell's leaf holds them now: what a backup taken now would serve.
    pub async fn copy_of(&self, keys: &[rtdb_unit_contract::key::ObjectKey]) -> Arc<MemoryBlobStore> {
        let copy = MemoryBlobStore::new("copy");
        for key in keys {
            let stored = rtdb_unit_contract::unit_name::stored_key(key).unwrap();
            copy.create(&stored, self.raw(key).await.unwrap()).await.unwrap();
        }
        copy
    }

    pub fn new() -> Self {
        Self::with_limits(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 })
    }

    pub fn with_limits(limits: Limits) -> Self {
        Self::with_fold_meta_limits(limits, rtdb_fold_persisted::meta::HeadLimits::default())
    }

    pub fn with_lease(quiet: Duration) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::HeadLimits::default(), Arc::new(rtdb_keys::memory::FixedLineageSecret),
            leased_keyrings(&lease), lease, None, cell_keepers_with_lease(quiet))
    }

    pub fn with_fold_meta_limits(limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets(limits, fold_meta_limits, Arc::new(rtdb_keys::memory::FixedLineageSecret), leased_keyrings(&lease), lease, None, cell_keepers())
    }

    /// A cell whose databases read their lineage secrets from `secrets`.
    pub fn with_lineage_secrets(secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::HeadLimits::default(), secrets, leased_keyrings(&lease), lease, None, cell_keepers())
    }

    /// A cell whose units are sealed under `keyrings`, leased on a clock of their own that [`Self::past_lease`] does not
    /// move.
    pub fn with_keyrings(keyrings: Arc<UnitKeyrings>) -> Self {
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::HeadLimits::default(), Arc::new(rtdb_keys::memory::FixedLineageSecret), keyrings, Arc::default(), None, cell_keepers())
    }

    /// A cell whose units are sealed under `keyrings`, leased on `lease`, and which ships its history to `copies`.
    pub fn with_recovery_region(keyrings: Arc<UnitKeyrings>, lease: Arc<ManualLeaseClock>, copies: RegionCopies) -> Self {
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::HeadLimits::default(), Arc::new(rtdb_keys::memory::FixedLineageSecret), keyrings, lease, Some(copies), cell_keepers())
    }

    /// Moves the lease clock past `L_KEY`, past every masking mark, keyring, and closed-unit answer the cell's node holds.
    pub fn past_lease(&self) {
        self.lease.advance(rtdb_keys::keyrings::L_KEY + Duration::from_millis(1));
    }

    fn with_secrets(
        limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits,
        lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>, keyrings: Arc<UnitKeyrings>, lease: Arc<ManualLeaseClock>,
        copies: Option<RegionCopies>, keepers: rtdb_log::test_support::timed::TimedCluster,
    ) -> Self {
        let shipping = |units: UnitStore| match &copies {
            Some(copies) => units.with_recovery_history(copies.clone()),
            None => units,
        };
        let leaf = MemoryBlobStore::new("test");
        let (reads, faults) = (Probe::new(), Probe::new());
        let (opened, retirement) = leaf.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |blob| reads.decorate(blob))
            .expect("a memory leaf opens at its root");
        let objects = ObjectRetirement::new(Arc::new(retirement));
        let (domain_units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(&keyrings), PlaintextTier::Off)
            .expect("a unit store opens over the leaf");
        let (faulted, _) = leaf.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |blob| faults.decorate(reads.decorate(blob)))
            .expect("a memory leaf opens at its root");
        let faulted_objects = ObjectRetirement::new(Arc::new(
            rtdb_blob::RetirementHandle::new(faults.decorate_retirement(leaf.clone()), &StorageRoot::root()).expect("a memory leaf retires at its root"),
        ));
        let (faulty_units, faulted_spaces) = UnitStore::open_provider(&std::env::temp_dir(), faulted, Arc::clone(&keyrings), PlaintextTier::Off)
            .expect("a unit store opens over the leaf");
        let (domain_units, faulty_units) = (shipping(domain_units), shipping(faulty_units));
        let store: Arc<UnitStore> = Arc::new(domain_units.clone());
        let time = Arc::new(AtomicI64::new(10));
        // The keepers witness the cell's time, so timed and funded writes are decided where the test puts the clock.
        keepers.set_interval(time.load(Ordering::SeqCst), time.load(Ordering::SeqCst));
        let standings = Arc::new(MemoryStandings::default());
        let place = || crate::opener::PoolPlace {
            cell: rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap(),
            pool: rtdb_domain::placement::PoolId::new("test".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
        };
        let memory = rtdb_budget::memory::MemoryBudget::new((64 << 20).max(limits.unpublished_bytes as usize));
        let settings = DatabaseSettings {
            log_quota_bytes: None,
            staging_stock_bytes: 64 << 20,
            monotonic: rtdb_effects::system::monotonic(),
            wall: rtdb_effects::manual::SharedWall::over(Arc::clone(&time)),
            limits,
            fold_meta_limits,
            flush_max_age: Duration::ZERO,
            cache_bytes: 1 << 20,
            memory,
            buffer_bytes: 1 << 20,
            lineage_secrets,
            erase_ledger_bytes: crate::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: crate::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: crate::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_unit_store::lineage::fork_fence::FENCE_LEASE,
        };
        let (marks, marks_space) = Marks::opened();
        let keys = Arc::new(LocalKeyService::new(rtdb_effects::system::entropy()));
        // Each is another handle on the same keys.
        let key_retirement = || LocalKeyService::clone(&keys).with_retirement().1;
        let domain = StorageDomain::new("test").unwrap();
        let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let masking_marks = || rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            rtdb_store::register::RegisterStore::new(marks_space.clone()), domain.as_str().to_owned(), Arc::clone(keyrings.clock()),
        );
        let registers = rtdb_store::register::RegisterStore::new(spaces.registers);
        let passes_opener = DatabaseOpener::new(OpenerParts {
            log: keepers.log(0),
            place: place(),
            standings: Arc::clone(&standings) as Arc<dyn Standings>,
            interpreters: crate::OpenerInterpreters::aligned(),
            domain: domain.clone(),
            units: domain_units.clone(),
            keys: keys.clone(),
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::default()),
            incidents: incidents.clone(),
            reclaim: Arc::new(rtdb_erasure::DomainCollection::new(ByReachability::new(key_retirement()), rtdb_erasure::CollectionParts {
                cell: rtdb_store::register::Cell::new("cell"),
                domain: domain.clone(),
                units: domain_units.clone(),
                keys: keys.clone(),
                options: ErasureOptions::new(settings.pass_resources(), Duration::from_secs(60), crate::DEFAULT_ERASE_AUDIT_PAGES),
                registers: registers.clone(),
                incidents: incidents.clone(),
                terminals: None,
                objects: objects.clone(),
                standings: Arc::clone(&standings) as Arc<dyn Standings>,
            }).unwrap()),
            ports: PoolPorts { masking_marks: Some(masking_marks()), ..PoolPorts::isolated() },
        }).expect("fresh root cache");
        let passes = erasure_storage(&passes_opener.parked_floor(), registers, objects.clone(), standings.clone());
        let storage = DatabaseOpener::new(OpenerParts {
            log: keepers.log(0),
            place: place(),
            standings: Arc::clone(&standings) as Arc<dyn Standings>,
            interpreters: crate::OpenerInterpreters::aligned(),
            domain: domain.clone(),
            units: faulty_units,
            keys: keys.clone(),
            settings,
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::default()),
            incidents: incidents.clone(),
            reclaim: Arc::new(FixtureCollection { passes: passes.clone(), reach: ByReachability::new(key_retirement()) }),
            ports: PoolPorts {
                masking_marks: Some(masking_marks()),
                ..PoolPorts::isolated()
            },
        }).expect("fresh root cache");
        let faulted_passes = erasure_storage(
            &storage.parked_floor(), rtdb_store::register::RegisterStore::new(faulted_spaces.registers), faulted_objects, standings.clone(),
        );
        let jobs = Arc::new(rtdb_maintenance::jobs::DomainJobs::new(
            rtdb_maintenance::MergeConfig::new(std::env::temp_dir()),
            domain, storage.units().clone(), Arc::clone(storage.page_cache()), Arc::clone(&storage.settings().lineage_secrets),
            Arc::new(FixtureCollection { passes: passes.clone(), reach: ByReachability::new(key_retirement()) }),
            rtdb_maintenance::derived_kinds::DerivedKinds::typed(),
            Arc::clone(&storage.settings().memory),
            Arc::clone(&storage.settings().monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
            rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::DEFAULT), storage.masking_marks().cloned(),
        ).with_cold_tier_policy(Some(rtdb_maintenance::ColdTierPolicy::default())));
        let logs = CellLogs::new(keepers, storage.clone(), Arc::clone(&jobs), store.clone(), standings);
        Self { logs, store, domain: domain_units, leaf, faults, reads, time, keyrings, storage, incidents, jobs, marks, marks_space, lease, key_retirement: key_retirement(), passes, faulted_passes, keys }
    }

    /// Ends `db_id`'s log as a drop does: the witness its disposal takes.
    pub async fn end(&self, db_id: Uuid) -> EndedDatabase {
        self.logs.end(db_id).await.unwrap()
    }

    /// Creates `db_id` born parked on the empty root.
    pub async fn create(&self, db_id: Uuid) {
        self.logs.create(db_id).await.unwrap();
    }

    /// Creates `CHILD` parked on a fork of `parent`'s root published through `at` with top-page digest `root`.
    pub async fn child(&self, parent: Uuid, at: u64, root: [u8; 32]) {
        self.child_for(CHILD, parent, at, root).await;
    }

    /// Creates `CHILD` as `parent`'s declared-loss successor, on its root published through `at`.
    pub async fn loss_successor(&self, parent: Uuid, at: u64, root: [u8; 32]) {
        self.logs.bear_fork(CHILD, parent, at, root, ForkCut::DeclaredLoss { lost: parent, inherited: None }, rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW).await.unwrap();
    }

    pub async fn child_for(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32]) {
        self.logs.bear_fork(child, parent, at, root, ForkCut::Head, rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW).await.unwrap();
    }

    /// Node `node`'s writer of `db_id`: it wakes `db_id`, or fails it over from the writer that holds it.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> WriterCore {
        self.logs.writer(db_id, node).await.unwrap()
    }

    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: crate::SeatGrant) -> WriterCore {
        self.logs.writer_with_grant(db_id, node, grant).await.unwrap()
    }

    pub async fn reader(&self, db_id: Uuid) -> WriterCore {
        self.logs.reader(db_id).await.unwrap()
    }

    /// The position `db_id`'s log has committed.
    pub async fn committed(&self, db_id: Uuid) -> Lsn {
        self.logs.committed(db_id).await.unwrap()
    }

    pub fn observer_log(&self) -> Arc<dyn RtdbLog> {
        self.logs.observer_log()
    }

    pub fn set_keeper_interval(&self, lower: i64, upper: i64) {
        self.logs.set_keeper_interval(lower, upper);
    }

    /// Lets time pass until `micros`. A write may have let more pass already ([`Self::erase`]), and time never runs back.
    pub fn at(&self, micros: i64) {
        let micros = micros.max(self.time.fetch_max(micros, Ordering::SeqCst));
        self.logs.set_keeper_interval(micros, micros);
    }

    /// Lets the keepers' time pass every write `writer` has decided, so an erase it decides next has its stamp.
    pub fn pass_writes_of(&self, writer: &WriterCore) {
        let head = writer.head();
        let latest = head.cut().system_time.0
            .max(head.meta.census_fold().moment_time().0)
            .max(self.time.load(Ordering::SeqCst));
        self.reach(latest.saturating_add(1));
    }

    /// Commits `request`, which erases, as a client does. An erase is stamped at what the keepers have witnessed, so one
    /// that follows a write in the same instant is refused until that write lies in the past: this waits as long as the
    /// refusal says and sends the same request again. A test about that wait sends its erase itself.
    pub async fn erase(&self, writer: &mut WriterCore, request: &rtdb_tx::transact::GuardedWrite) -> Result<rtdb_tx_contract::receipt::Receipt> {
        loop {
            match writer.apply_transaction(request).await {
                Err(pending) if pending.code == rtdb_tx::errors::ERASE_STAMP_PENDING => self.wait_out(&pending),
                answered => return answered,
            }
        }
    }

    /// [`Self::erase`] through the port a session writes through.
    pub async fn erase_through(&self, writer: &crate::WriterHandle, request: rtdb_tx::transact::GuardedWrite) -> Result<rtdb_tx_contract::receipt::Receipt> {
        loop {
            match writer.transact(request.clone()).await {
                Err(pending) if pending.code == rtdb_tx::errors::ERASE_STAMP_PENDING => self.wait_out(&pending),
                answered => return answered,
            }
        }
    }

    pub fn wait_out(&self, pending: &Anomaly) {
        let wait = pending.retry_after().expect("a pending stamp names how long it is pending");
        self.at(self.time.load(Ordering::SeqCst) + i64::try_from(wait.as_micros()).unwrap().max(1));
    }

    /// Moves the clock to `micros` unless it already stands past it, so a write requested then lies within no lead.
    pub fn reach(&self, micros: i64) {
        let previous = self.time.fetch_max(micros, Ordering::SeqCst);
        self.logs.set_time(micros.max(previous));
    }
}

struct WriterParkedFloor(rtdb_writer_retention::parked_floor::ParkedFloor);

#[async_trait::async_trait]
impl ParkedFloorReader for WriterParkedFloor {
    async fn retention_floor(
        &self, _: &dyn RtdbLog, database: Uuid, root: &DurableRoot, witnessed: rtdb_domain::lapse::WitnessedLower,
    ) -> Result<rtdb_fold_contract::restorable_floor::RestorableFloor> {
        self.0.retention_floor(database, root, witnessed).await
    }

    async fn retains_terminal_root(&self, _: Uuid, _: u64) -> Result<bool> {
        Ok(false)
    }
}

pub(crate) fn erasure_storage(floor: &rtdb_writer_retention::parked_floor::ParkedFloor, registers: rtdb_store::register::RegisterStore, objects: ObjectRetirement, standings: Arc<dyn Standings>) -> ErasureStorage {
    ErasureStorage::new(
        floor.domain(),
        Arc::clone(floor.store()),
        Arc::clone(floor.keys()),
        ErasureOptions {
            cache_bytes: floor.cache_bytes(),
            memory: Arc::clone(floor.memory()),
            buffer_bytes: floor.buffer_bytes(),
            monotonic: Arc::clone(floor.monotonic()),
            wall: Arc::clone(floor.wall()),
            disposal_pace: Duration::from_secs(60),
            lineage_secrets: Arc::clone(floor.lineage_secrets()),
            erase_audit_pages: crate::DEFAULT_ERASE_AUDIT_PAGES,
        },
        rtdb_unit_store::birth_records::StorageKeys::new(
            Arc::clone(floor.store()), Arc::clone(floor.units().keys().lineages().unwrap()),
        ),
        floor.units().clone(),
        registers,
        Arc::clone(floor.incidents()),
        Arc::new(WriterParkedFloor(floor.clone())),
        objects,
        standings,
    ).with_masking_marks(floor.masking_marks().cloned())
}

fn disposal_progress(step: rtdb_erasure::DisposalStep) -> DisposalProgress {
    match step {
        rtdb_erasure::DisposalStep::Gone => DisposalProgress::Gone,
        rtdb_erasure::DisposalStep::Deferred | rtdb_erasure::DisposalStep::Remaining { .. } => DisposalProgress::Pending,
    }
}

/// The cell's passes, whichever opener asks: a writer's collection and erasures run over the unfaulted store, retiring
/// objects through the leaf's retirement.
struct FixtureCollection {
    passes: ErasureStorage,
    reach: ByReachability,
}

#[async_trait::async_trait]
impl DomainReclaim for FixtureCollection {
    async fn admit_pending(&self, _: &Arc<dyn DomainFloor>, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()> {
        self.reach.admit_pending(&self.passes, db, through, digest).await
    }

    async fn collect(&self, _: &Arc<dyn DomainFloor>, log: &Arc<dyn RtdbLog>, database: Uuid) -> Result<()> {
        self.reach.collect(&self.passes, log, database).await
    }

    async fn run_erasures(&self, _: &Arc<dyn DomainFloor>, time: &Arc<dyn RtdbLog>, issuer: Uuid) -> Result<()> {
        self.reach.run_erasures(&self.passes, time, issuer).await
    }

    async fn owe_root(
        &self, _: &Arc<dyn DomainFloor>, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>,
    ) -> Result<()> {
        self.passes.owe_root(issuer, database, root, masked).await
    }

    async fn page_kept_suspension(
        &self, _: &Arc<dyn DomainFloor>, time: &Arc<dyn RtdbLog>, database: Uuid, end: u64, erase_by: Timestamp,
    ) {
        self.reach.page_kept_suspension(&self.passes, time, database, end, erase_by).await;
    }

    async fn dispose_ended(
        &self, _: &Arc<dyn DomainFloor>, log: &Arc<dyn RtdbLog>, ended: EndedDatabase,
    ) -> Result<DisposalProgress> {
        Ok(disposal_progress(self.reach.dispose(&self.passes, log, ended).await?))
    }
    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> { None }
    fn erasure_behind(&self, _: Uuid) -> Arc<rtdb_catalog::ErasureBehind> { Arc::default() }
}

impl rtdb_fold_persisted::catalog::roots::SuccessorSource for FixtureCollection {
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, db: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.reach.followed_successors(store, units, db)
    }

    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, db: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        self.reach.successors_through(store, units, db, chain)
    }
}

/// Collects each database the test fixture names.
pub async fn collect_all(cell: &Cell) -> Collected {
    let mut collected = Collected::default();
    for db in [DATABASE, CHILD, SIBLING, OTHER] {
        let pass = Reclamation::over(&cell.passes, cell.observer_log()).with_retirement(&cell.key_retirement).collect_db(db).await.unwrap();
        collected.deleted += pass.deleted;
        collected.pending += pass.pending;
    }
    collected
}
