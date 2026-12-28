//! What the database in memory is stored on: keepers of this process, buckets in memory, and the keys that seal both.

use std::{sync::Arc, time::Duration};

use bijection_effects::{Entropy, Monotonic};
use {logkeeper::LogConfig, bijection_object_store::Objects};
use {rtdb_domain::lapse::ClockBounds, logkeeper_proto::{HeadReads, Heads, SegmentReads}, logkeeper_contract::{NodeId, Replication}};
use logkeeper_segment_keys::SegmentKeys;
use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
use rtdb_budget::memory::MemoryBudget;
use rtdb_erasure::{CollectionParts, DomainCollection};
use rtdb_domain::{names::CellName, placement::{PoolId, Scope}};
use rtdb_effects::Effects;
use rtdb_erase_ledger::erase_ledger::MaskingMarks;
use rtdb_fold_core::erasure::{ERASE_REWRITE_BOUND, EraseInflight, ErasurePolicy};
use rtdb_fold_persisted::durable_roots::ParentRoots;
use rtdb_keys::{
    KeyService, keyrings::{LineageSecrets as KeyHomeSecrets, PublicationKeyHome, UnitKeyrings, key_runtime},
    lineage::LineageSecrets, memory::LocalKeyService,
};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_served::served::Revocations;
use rtdb_log::{
    CellLimits, PoolLog, keeper::{LogTier, Scale, node_ports}, memory::{KeeperPorts, KeeperSet}, served::{ClaimKeeper, LogDomain},
};
use rtdb_maintenance::{MergeConfig, jobs::{DomainJobs, JobDispatcher, JobReply, JobRequest, JobWorkers, Renewals}};
use rtdb_observe::{Incident, IncidentSink};
use rtdb_unit_store::{retirement::ObjectRetirement, unit_store::{PlaintextTier, UnitStore}};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerInterpreters, OpenerParts, PoolPorts, erasure_time::ErasureTime};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::dues::Dues;

/// The cell, the storage domain and the pool of the database. No other process reads these names.
const CELL: &str = "memory";
const DOMAIN: &str = "memory";
const POOL: &str = "local";

/// The keepers, spread over [`ZONES`] zones.
const KEEPERS: usize = 6;
const ZONES: usize = 3;
const LIMITS: CellLimits = CellLimits::from_quiet_ms(1000, 1 << 30, 1 << 20);

/// How long after an erase a read that began before it may still hold its rows.
const ERASE_INFLIGHT: Duration = Duration::from_secs(60 * 60);
const DISPOSAL_PACE: Duration = Duration::from_secs(10 * 60);

/// How often the claims whose segments are still open are settled by a look at the head, and how soon a failed look is repeated.
const CLAIMS_EVERY: Duration = Duration::from_secs(60);
const CLAIMS_AGAIN: Duration = Duration::from_secs(5);

/// How the keepers run.
#[derive(Clone, Copy)]
pub(super) enum Keepers {
    /// Logkeeper's production store over files of this process that end with it.
    OnDisk,
    /// Stores on the virtual clock of the effects.
    #[cfg(feature = "sim")]
    Simulated,
}

/// Passive: the log and the storage domain of the one database, and the jobs that keep them small.
pub(super) struct Storage {
    pub(super) database: Uuid,
    pub(super) pool: PoolLog,
    pub(super) opener: DatabaseOpener,
    pub(super) collection: Arc<DomainCollection>,
    pub(super) dispatcher: JobDispatcher,
    pub(super) entropy: Arc<dyn Entropy>,
    pub(super) monotonic: Arc<dyn Monotonic>,
    claims: Arc<Revocations<LogDomain>>,
    segments: Arc<dyn SegmentReads>,
    /// The head registers and the clocks of the pool's log.
    _tier: Arc<LogTier>,
    /// The keepers stop when it is dropped.
    _keepers: KeeperSet,
}

/// The keys of the database, which end with the process.
struct Keys {
    log_primary: Arc<dyn bijection_object_store::Bucket>,
    log_secondary: Arc<dyn bijection_object_store::Bucket>,
    kms: Arc<rtdb_keys::custody::DomainKey>,
    home: Arc<PublicationKeyHome>,
}

impl Keys {
    async fn open(effects: &Effects) -> Result<Self> {
        let primary = rtdb_keys::memory::memory_bucket("primary");
        let secondary = rtdb_keys::memory::memory_bucket("secondary");
        let kms = rtdb_keys::memory::memory_kms(&rtdb_keys::random_key(effects.entropy().as_ref())?, Arc::clone(effects.entropy()));
        let home = PublicationKeyHome::open(DOMAIN, primary, secondary, key_runtime(effects)).await.map_err(unfit)?;
        Ok(Self {
            log_primary: rtdb_keys::memory::memory_bucket("log-primary"),
            log_secondary: rtdb_keys::memory::memory_bucket("log-secondary"),
            kms, home: Arc::new(home),
        })
    }

    fn units(&self, effects: &Effects) -> Arc<UnitKeyrings> {
        let clock = rtdb_keys::keyrings::key_lease_time(&key_runtime(effects));
        let lineages = KeyHomeSecrets::with_clock(Arc::clone(&self.home), self.kms.clone(), Arc::clone(&clock));
        Arc::new(UnitKeyrings::with_clock(Arc::new(lineages), clock))
    }
}

/// The log of the pool as its one node reaches it.
struct NodeLog {
    tier: Arc<LogTier>,
    parent_roots: Arc<ParentRoots>,
    pool: PoolLog,
    claims: Arc<Revocations<LogDomain>>,
    segments: Arc<dyn SegmentReads>,
}

pub(super) fn random<const N: usize>(entropy: &dyn Entropy) -> Result<[u8; N]> {
    let mut bytes = [0; N];
    entropy.fill_bytes(&mut bytes).map_err(|_| rtdb_value::errors::entropy_failed())?;
    Ok(bytes)
}

fn unfit(what: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::INVALID_KEEPERS, format!("The log of a database in memory cannot be built: {what}"))
}

fn unopened(error: std::io::Error) -> Anomaly { Anomaly::from_code(rtdb_log::errors::KEEPER_OPEN, error.to_string()) }

fn keepers(cell: CellName, keepers: Keepers, effects: &Effects, scratch: &std::path::Path) -> Result<(KeeperSet, KeeperPorts)> {
    match keepers {
        Keepers::OnDisk => rtdb_log::memory::in_process_with_clock_bounds(
            scratch, cell, KEEPERS, ZONES, LIMITS.quiet_ms(), ClockBounds::DEFAULT, effects,
        ),
        #[cfg(feature = "sim")]
        Keepers::Simulated => rtdb_log::memory::in_process_simulated(
            cell, KEEPERS, ZONES, LIMITS.quiet_ms(), ClockBounds::DEFAULT, effects,
        ),
    }
}

impl NodeLog {
    async fn open(cell: CellName, ports: &KeeperPorts, keys: &Keys, effects: &Effects) -> Result<Self> {
        let domain = DOMAIN.to_owned().try_into().map_err(|_| unfit("the storage domain has no valid name"))?;
        let name = POOL.to_owned().try_into().map_err(|_| unfit("the pool has no valid name"))?;
        let (pool, node) = (PoolId::new(domain, name), NodeId(u128::from_be_bytes(random(effects.entropy().as_ref())?)));
        let boundary = ports.boundary(random(effects.entropy().as_ref())?, node, pool.clone());
        let verifier = boundary.verifier(ports.verifier());
        let parent_roots = Arc::new(ParentRoots::reading(Arc::clone(&verifier)));
        let heads: Arc<dyn Objects> = rtdb_keys::memory::memory_bucket("logkeeper");
        let log_home = logkeeper_segment_keys::SegmentKeyHome::open(
            DOMAIN, keys.log_primary.clone(), keys.log_secondary.clone(), rtdb_keys::custody::SERVING_LOG, key_runtime(effects),
        ).await.map_err(unfit)?;
        let segment_keys = Arc::new(SegmentKeys::new(log_home, keys.kms.clone()));
        let tier = LogTier::new(
            boundary, heads, cell.clone(), pool.clone(), LIMITS.quiet_ms(), Scale::default().log_config(LogConfig::new(LIMITS.quiet())),
            verifier, segment_keys, node_ports(effects),
        ).map_err(unfit)?.with_frame_facts(&rtdb_frame_evidence::frame_facts::AlignedFacts).with_framed_records();
        let tier = Arc::new(tier);

        let log = tier.log().map_err(unopened)?;
        let served = tier.scoped_heads().served_database(&log, node).map_err(rtdb_log::log_error)?;
        let claims = Arc::new(Revocations::<LogDomain>::over(
            Arc::clone(&log) as Arc<dyn Heads>, Arc::clone(&log) as Arc<dyn HeadReads>, served, log.shared_evidence_verifier(),
            Arc::clone(effects.monotonic()), LIMITS.clock_bounds,
        ).with_quiet_ms(LIMITS.quiet_ms()));
        claims.open().await?;
        let scope = Scope { cell, pool };
        let pool = PoolLog::for_node(&tier, LIMITS, scope, ClaimKeeper::Own(Arc::clone(&claims))).map_err(unopened)?;
        Ok(Self { tier, parent_roots, pool, claims, segments: log })
    }
}

/// Logs each incident. An embedded database has no operator to page.
struct LoggedIncidents;

impl IncidentSink for LoggedIncidents {
    fn record(&self, incident: Incident) {
        tracing::warn!(
            kind = incident.kind, code = incident.code, database = incident.database.as_deref(), detail = %incident.detail, "incident",
        );
    }
}

/// No worker serves the database, so its own process builds every job.
struct NoWorkers;

#[async_trait::async_trait]
impl JobWorkers for NoWorkers {
    async fn workers(&self, _domain: &StorageDomain) -> Result<Vec<rtdb_domain::names::NodeId>> { Ok(Vec::new()) }

    async fn request(
        &self, _worker: rtdb_domain::names::NodeId, _request: &JobRequest, _renewals: &mut Renewals<'_>, _cancellation: &CancellationToken,
    ) -> Result<JobReply> {
        Err(Anomaly::from_code(rtdb_log::errors::REFUSED_UNAVAILABLE, "A database in memory has no compaction worker"))
    }
}

impl Storage {
    pub(super) async fn open(
        effects: &Effects, memory: &Arc<MemoryBudget>, storage_bytes: usize, media: Keepers, dues: &Arc<Dues>,
        scratch: &std::path::Path,
    ) -> Result<Self> {
        let cell = CellName::try_from(CELL.to_owned()).map_err(|_| unfit("the cell has no valid name"))?;
        let keys = Keys::open(effects).await?;
        let (set, ports) = keepers(cell.clone(), media, effects, scratch)?;
        set.read_keys(rtdb_log::memory::key_copies(keys.log_primary.clone(), keys.log_secondary.clone()));
        let NodeLog { tier, parent_roots, pool, claims, segments } = NodeLog::open(cell, &ports, &keys, effects).await?;

        let domain = StorageDomain::new(DOMAIN)?;
        let incidents: Arc<dyn IncidentSink> = Arc::new(LoggedIncidents);
        let (opened, objects) = MemoryBlobStore::with_capacity(DOMAIN, storage_bytes)
            .open_with_retirement(Arc::clone(effects.monotonic()), Arc::clone(effects.entropy()), &StorageRoot::parse("data/memory")?)?;
        let keyrings = keys.units(effects);
        let (units, spaces) = UnitStore::open_provider(scratch, opened, Arc::clone(&keyrings), PlaintextTier::Off)?;
        let units = units.with_damage_told_to(Arc::clone(&incidents));
        let registers = rtdb_store::register::RegisterStore::new(spaces.registers);
        let families = rtdb_unit_store::birth_records::StorageKeys::new(Arc::new(units.clone()), Arc::clone(keyrings.lineages()?));
        let lineage_secrets: Arc<dyn LineageSecrets> = Arc::new(families);
        let inflight = EraseInflight::new(ERASE_INFLIGHT, ERASE_REWRITE_BOUND)?;
        let settings = DatabaseSettings {
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES.min(memory.limit_bytes() as u64 / 4),
            ..DatabaseSettings::placed(
                Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), memory.scope(), Arc::clone(&lineage_secrets), inflight,
                rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            )
        };
        let (service, retirement) = LocalKeyService::new(Arc::clone(effects.entropy())).with_retirement();
        let service: Arc<dyn KeyService> = service;
        let collection = Arc::new(DomainCollection::new(rtdb_erasure::ByReachability::new(retirement), CollectionParts {
            domain: domain.clone(),
            units: units.clone(),
            keys: Arc::clone(&service),
            options: rtdb_erasure::ErasureOptions::new(settings.pass_resources(), DISPOSAL_PACE, rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES),
            registers: registers.clone(),
            incidents: Arc::clone(&incidents),
            terminals: None,
            objects: ObjectRetirement::new(Arc::new(objects)),
        })?);
        let marks = MaskingMarks::new(registers, DOMAIN.to_owned(), Arc::clone(units.keys().clock()));
        let opener = DatabaseOpener::new(OpenerParts {
            replication: Replication::Standard,
            interpreters: OpenerInterpreters::aligned(),
            domain: domain.clone(),
            units: units.clone(),
            keys: service,
            settings: settings.clone(),
            parent_roots,
            incidents: Arc::clone(&incidents),
            reclaim: collection.clone(),
            ports: PoolPorts { due_reporter: Some(dues.clone()), masking_marks: Some(marks), ..PoolPorts::isolated() },
        })?;
        let jobs = DomainJobs::new(
            MergeConfig::new(scratch.to_path_buf()),
            domain, units, Arc::clone(opener.page_cache()), lineage_secrets, collection.clone(),
            rtdb_engine::node_assembly::default_derived_kinds(), Arc::clone(&settings.memory), Arc::clone(effects.monotonic()),
            Arc::new(rtdb_erasure::ProgressCoverage), ErasurePolicy::new(inflight), opener.masking_marks().cloned(),
        ).with_head_codec(opener.head_codec())
            .with_observer(Arc::new(rtdb_maintenance::incidents::CompactionIncidents::new(incidents)))
            .with_removal_standing(Arc::clone(collection.erasure_behind_registry()), Arc::new(ErasureTime(pool.log.clone())));
        Ok(Self {
            database: uuid::Builder::from_random_bytes(random(effects.entropy().as_ref())?).into_uuid(),
            pool, opener, collection,
            dispatcher: JobDispatcher::new(Arc::new(jobs), Arc::new(NoWorkers)),
            entropy: Arc::clone(effects.entropy()),
            monotonic: Arc::clone(effects.monotonic()),
            claims, segments, _tier: tier, _keepers: set,
        })
    }

    /// Settles the claims that reads of the log leave, until `stop`.
    pub(super) async fn settle_claims(&self, stop: &CancellationToken) {
        loop {
            let settled = self.claims.settle_owed(self.segments.as_ref()).await;
            if let Err(error) = &settled {
                tracing::warn!(code = %error.code.name, "The served log could not take a settlement; it is retried");
            }
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                () = self.claims.owed(), if settled.is_ok() => {}
                () = self.monotonic.sleep(if settled.is_ok() { CLAIMS_EVERY } else { CLAIMS_AGAIN }) => self.settle_open_claims().await,
            }
        }
    }

    /// A claim of a segment that nobody reads again is settled by a look at the head.
    async fn settle_open_claims(&self) {
        for database in self.claims.open_databases() {
            let log = self.pool.database(database);
            let settled = match log.head().await {
                Ok(head) => rtdb_log::checked_head(&log, &head.value),
                Err(error) => Err(rtdb_log::log_error(error)),
            };
            if let Err(error) = settled {
                tracing::warn!(%database, code = %error.code.name, "A served claim's head could not be read; the next look settles it");
            }
        }
    }
}
