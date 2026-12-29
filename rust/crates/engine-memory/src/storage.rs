//! What the database in memory is stored on: a log whose one keeper runs in this process, buckets in memory, and the keys that
//! seal both.

use std::{sync::Arc, time::Duration};

use bijection_effects::{Entropy, Monotonic};
use logkeeper::{ClusterId, GroupId, GroupRef, NodePorts, OwnerGroup, ScopeId};
use logkeeper_local::{Key32, LocalConfig, LocalLog};
use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
use rtdb_budget::memory::MemoryBudget;
use rtdb_erasure::{CollectionParts, DomainCollection};
use rtdb_effects::Effects;
use rtdb_erase_ledger::erase_ledger::MaskingMarks;
use rtdb_fold_core::erasure::{ERASE_REWRITE_BOUND, EraseInflight, ErasurePolicy};
use rtdb_fold_persisted::durable_roots::ParentRoots;
use rtdb_keys::{
    KeyService, keyrings::{LineageSecrets as KeyHomeSecrets, PublicationKeyHome, UnitKeyrings, key_runtime},
    lineage::LineageSecrets, memory::LocalKeyService,
};
use rtdb_domain::{names::{CellName, DomainName, PoolName}, placement::PoolId, storage_domain::StorageDomain};
use rtdb_log::{Adapter, RtdbLog};
use rtdb_maintenance::{MergeConfig, jobs::{DomainJobs, JobDispatcher, JobReply, JobRequest, JobWorkers, Renewals}};
use rtdb_observe::{Incident, IncidentSink};
use rtdb_store::register::{Cell, RegisterStore};
use rtdb_unit_store::{retirement::ObjectRetirement, unit_store::{PlaintextTier, UnitStore}};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerInterpreters, OpenerParts, PoolPorts, erasure_time::ErasureTime, opener::PoolPlace};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{dues::Dues, standing::MemoryStandings};

/// The cell, the storage domain and the pool of the database. No other process reads these names.
const CELL: &str = "memory";
const DOMAIN: &str = "memory";
const POOL: &str = "local";

/// How long after an erase a read that began before it may still hold its rows.
const ERASE_INFLIGHT: Duration = Duration::from_secs(60 * 60);
const DISPOSAL_PACE: Duration = Duration::from_secs(10 * 60);

/// Where the log is kept.
#[derive(Clone, Copy)]
pub(super) enum Medium {
    /// Files in the scratch directory, under a key that ends with the process.
    Scratch,
    /// A simulated disk on the virtual clock of the effects.
    #[cfg(feature = "sim")]
    Simulated,
}

/// Passive: the log and the storage domain of the one database, and the jobs that keep them small.
pub(super) struct Storage {
    pub(super) database: Uuid,
    pub(super) log: Arc<dyn RtdbLog>,
    pub(super) opener: DatabaseOpener,
    pub(super) collection: Arc<DomainCollection>,
    pub(super) dispatcher: JobDispatcher,
    pub(super) entropy: Arc<dyn Entropy>,
    pub(super) monotonic: Arc<dyn Monotonic>,
    keeper: LocalLog,
}

/// The keys of the database, which end with the process.
struct Keys {
    kms: Arc<rtdb_keys::custody::DomainKey>,
    home: Arc<PublicationKeyHome>,
}

impl Keys {
    async fn open(effects: &Effects) -> Result<Self> {
        let primary = rtdb_keys::memory::memory_bucket("primary");
        let secondary = rtdb_keys::memory::memory_bucket("secondary");
        let kms = rtdb_keys::memory::memory_kms(&rtdb_keys::random_key(effects.entropy().as_ref())?, Arc::clone(effects.entropy()));
        let home = PublicationKeyHome::open(DOMAIN, primary, secondary, key_runtime(effects)).await.map_err(unfit)?;
        Ok(Self { kms, home: Arc::new(home) })
    }

    fn units(&self, effects: &Effects) -> Arc<UnitKeyrings> {
        let clock = rtdb_keys::keyrings::key_lease_time(&key_runtime(effects));
        let lineages = KeyHomeSecrets::with_clock(Arc::clone(&self.home), self.kms.clone(), Arc::clone(&clock));
        Arc::new(UnitKeyrings::with_clock(Arc::new(lineages), clock))
    }
}

pub(super) fn random<const N: usize>(entropy: &dyn Entropy) -> Result<[u8; N]> {
    let mut bytes = [0; N];
    entropy.fill_bytes(&mut bytes).map_err(|_| rtdb_value::errors::entropy_failed())?;
    Ok(bytes)
}

fn unfit(what: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::INVALID_KEEPERS, format!("The log of a database in memory cannot be built: {what}"))
}

fn group() -> Result<GroupRef> {
    let named = || {
        Some(GroupRef { cluster: ClusterId::new(CELL)?, owner: GroupId::new(ScopeId::new(DOMAIN)?, OwnerGroup::new(POOL)?) })
    };
    named().ok_or_else(|| unfit("its names are not valid"))
}

/// Creates the log. It takes the host's clocks and randomness from `effects` alone.
async fn create(medium: Medium, effects: &Effects, scratch: &std::path::Path) -> Result<LocalLog> {
    let mut config = LocalConfig::new(Key32::new(random(effects.entropy().as_ref())?), group()?);
    config.ports = NodePorts {
        wall: Arc::clone(effects.wall()), entropy: Arc::clone(effects.entropy()), monotonic: Arc::clone(effects.monotonic()),
    };
    let created = match medium {
        Medium::Scratch => LocalLog::create(&scratch.join("log"), config).await,
        #[cfg(feature = "sim")]
        Medium::Simulated => {
            let seed = u64::from_be_bytes(random(effects.entropy().as_ref())?);
            let disk = logkeeper_local::FaultDisk::new(seed, logkeeper_local::DiskFaults::NONE);
            LocalLog::create_memory(&logkeeper_local::LocalMemory::on(Arc::new(disk)), config).await
        }
    };
    created.map_err(|error| Anomaly::from_code(rtdb_log::errors::KEEPER_OPEN, error.to_string()))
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
        effects: &Effects, memory: &Arc<MemoryBudget>, storage_bytes: usize, medium: Medium, dues: &Arc<Dues>,
        scratch: &std::path::Path,
    ) -> Result<Self> {
        let database = uuid::Builder::from_random_bytes(random(effects.entropy().as_ref())?).into_uuid();
        let keys = Keys::open(effects).await?;
        let keeper = create(medium, effects, scratch).await?;
        let log: Arc<dyn RtdbLog> = Arc::new(Adapter::bind(keeper.clone()));

        let domain = StorageDomain::new(DOMAIN)?;
        let incidents: Arc<dyn IncidentSink> = Arc::new(LoggedIncidents);
        let (opened, objects) = MemoryBlobStore::with_capacity(DOMAIN, storage_bytes)
            .open_with_retirement(Arc::clone(effects.monotonic()), Arc::clone(effects.entropy()), &StorageRoot::parse("data/memory")?)?;
        let keyrings = keys.units(effects);
        let (units, spaces) = UnitStore::open_provider(scratch, opened, Arc::clone(&keyrings), PlaintextTier::Off)?;
        let units = units.with_damage_told_to(Arc::clone(&incidents));
        let registers = RegisterStore::new(spaces.registers);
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
        let standings = Arc::new(MemoryStandings::new(database));
        let collection = Arc::new(DomainCollection::new(rtdb_erasure::ByReachability::new(retirement), CollectionParts {
            cell: Cell::new(CELL),
            domain: domain.clone(),
            units: units.clone(),
            keys: Arc::clone(&service),
            options: rtdb_erasure::ErasureOptions::new(settings.pass_resources(), DISPOSAL_PACE, rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES),
            registers: registers.clone(),
            incidents: Arc::clone(&incidents),
            terminals: None,
            objects: ObjectRetirement::new(Arc::new(objects)),
            standings: standings.clone(),
        })?);
        let marks = MaskingMarks::new(registers, DOMAIN.to_owned(), Arc::clone(units.keys().clock()));
        let opener = DatabaseOpener::new(OpenerParts {
            log: Arc::clone(&log),
            place: PoolPlace { cell: CellName::try_from(CELL.to_owned())?, pool: PoolId { domain: DomainName::try_from(DOMAIN.to_owned())?, name: PoolName::try_from(POOL.to_owned())? } },
            standings,
            interpreters: OpenerInterpreters::aligned(),
            domain: domain.clone(),
            units: units.clone(),
            keys: service,
            settings: settings.clone(),
            parent_roots: Arc::new(ParentRoots::cached()),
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
            .with_removal_standing(Arc::clone(collection.erasure_behind_registry()), Arc::new(ErasureTime(Arc::clone(&log))));
        Ok(Self {
            database, log, opener, collection,
            dispatcher: JobDispatcher::new(Arc::new(jobs), Arc::new(NoWorkers)),
            entropy: Arc::clone(effects.entropy()),
            monotonic: Arc::clone(effects.monotonic()),
            keeper,
        })
    }

    /// Closes the files of the log. No task of the database may run any more.
    pub(super) async fn close(&self) { self.keeper.yield_keeper().await; }
}
