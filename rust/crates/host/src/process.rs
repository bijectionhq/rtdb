//! Starts the `rtdb` service modes: node, worker, ingress (the edge) and control (SPEC §6.1, SPEC r4 §3.3).
//!
//! The edge holds only the public trust anchor for membership gossip and splices client traffic unchanged.
//! Other processes hold a node certificate (P6).
//! No mode keeps durable state (R2); a mode that serves needs no control service to go on (R4). The first node of a pool, and
//! one whose clock policy is wider than any before it, registers that policy with one before it serves.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::maintenance::due_store::DueStore;
use rtdb_identity::{NodeIdentity, Standing, network_caps::{self, CachePeer, JobClient, MemberContext, MemberRoute}};
use crate::driver::{Addresses, HostDriver, Supervision};
use crate::handle::{HostHandle, NodeParts};
#[cfg(feature = "servers")]
use crate::providers::IngressProviders;
use crate::providers::{DomainMedia, Keys, NodeProviders, OpenedObjects, StorageMedia};
use crate::database_runtime::{self, Installation};
#[cfg(feature = "servers")]
use crate::spec::IngressSections;
use crate::spec::NodeSections;
use crate::keeper_time::KeeperTime;
use rtdb_cell_custody::pools::{NodeClaims, PoolCustody, ServedLogWatch};
#[cfg(feature = "servers")]
use crate::read_demand::{PoolReadDemand, ReadPlace, register_pool_read_demand};
use crate::{HostedOptions, ServerDriver, config::{NodeConfiguration, PeerCacheSettings}};
use rtdb_read_tiers::DiskCache;
use rtdb_unit_store::birth_records::StorageKeys;
use rtdb_unit_store::plaintext_cache::{PlaintextCacheConfig, PlaintextTier, SpillConfig};
use rtdb_erasure::{ByReachability, CollectionParts, DomainCollection};
use rtdb_fold_core::erasure::{ERASE_REWRITE_BOUND, EraseInflight};
use rtdb_served::claims::ClaimKeeper;
use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerParts};
use rtdb_maintenance::jobs::DomainJobs;
use rtdb_unit_store::unit_store::UnitStore;
use {rtdb_value::error::{Anomaly, Result}, rtdb_keys::lineage::LineageSecrets};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "servers")]
use rtdb_cell::agent::mover::{AdapterOrigin, AdapterWriter};
#[cfg(feature = "servers")]
use rtdb_cell::agent::residency::WakeKind;
use rtdb_cell::agent::{Agent, AgentOptions, AgentParts, pool_acts::PoolActs};
#[cfg(feature = "servers")]
use rtdb_cell::lifecycle::desk::LifecycleDesk;
#[cfg(feature = "servers")]
use rtdb_adapter_services::cell::{
    heads::{collaborators::CellHeadsCollaborators, route::{NodeHeads, PoolWatch}},
    lifecycle::PoolLifecycle,
};
#[cfg(feature = "servers")]
use rtdb_cell_membership::routing::MembershipRouter;
use rtdb_cell_membership::membership::{Membership, MembershipClient};
#[cfg(feature = "servers")]
use rtdb_cell_ingress::front::{Front, GrpcIngress, PgwireIngress};
#[cfg(feature = "servers")]
use rtdb_cell_ingress::ingress::Splice;
#[cfg(feature = "servers")]
use rtdb_cell::head_access::{RemoteIdleBeacon, SealedChangesReader};
use rtdb_cell::peer::{Dialer, advertised};
#[cfg(feature = "servers")]
use rtdb_cell::peer::idle_owner::IdleOwnerProtocol;
#[cfg(feature = "servers")]
use rtdb_cell::pool_reads::HomeRoute;
#[cfg(feature = "servers")]
use rtdb_cell::peer::node::AdapterIngress;
use rtdb_cell::peer::node::NodeHandler;
use rtdb_cell::peer::pool_dues::{AskedWindows, PeerPoolDues};
#[cfg(feature = "servers")]
use rtdb_net::{NetAddress, NetStream};
use rtdb_net::Network;
use rtdb_cell::zone_peers;

#[cfg_attr(not(feature = "servers"), allow(dead_code, reason = "Only a node with client servers asks for these."))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod process_step;
use process_step as step;

/// How long a node's drain may take: inside ECS's `stopTimeout = 90` (SPEC §5.5).
pub const DRAIN_WITHIN: Duration = Duration::from_secs(80);

/// A node's place in its pool, which its storage domain's databases report to and read from: the pool's registers,
/// the pool with its log, the node, and the cell whose terminal decisions retain roots.
pub struct PoolSeat<'a> {
    pub registers: &'a DueStore,
    pub pool: &'a rtdb_store::register::Pool,
    pub node: &'a rtdb_store::register::NodeId,
    pub cell: rtdb_store::register::Cell,
    pub log: &'a rtdb_cell_registers::pool_logs::ScopedLog,
    /// Whether the node may still write and answer in its cell. `None` for a process that no cell admits.
    pub write_fence: Option<Arc<dyn rtdb_domain::write_fence::CellWriteFence>>,
}

impl PoolSeat<'_> {
    fn place(&self) -> rtdb_writer::opener::PoolPlace {
        rtdb_writer::opener::PoolPlace { cell: self.log.scope.cell.clone(), pool: self.log.scope.pool.clone() }
    }

    fn standings(&self) -> Arc<rtdb_cell::standings::CellStandings> {
        Arc::new(rtdb_cell::standings::CellStandings::new(self.cell.clone(), self.registers.control_records()))
    }

    /// Every reader of these units ends a wait for a lost region only on a statement that this Cell's Control signed.
    fn checking_statements(&self, units: UnitStore) -> UnitStore {
        units.with_statement_roots(Arc::new(
            rtdb_cell_registers::records::ControlStatementCheck::new(self.registers.control_records(), self.cell.clone()),
        ))
    }
}

/// A node's storage domain, assembled over its provider: the writer's opener of its databases, the cell's collection
/// of its objects, its job planning, and its multi-tenant QoS governor.
pub struct NodeDomain {
    pub opener: DatabaseOpener,
    pub collection: Arc<DomainCollection>,
    pub jobs: Arc<DomainJobs>,
    /// The domain's units and its fork families' key home, which the designated recovery node bears replacements in.
    pub units: Arc<UnitStore>,
    pub families: StorageKeys,
    /// Cold-tier Parquet promotion policy resolved from `domainStorage.coldTier`.
    pub cold_tier_policy: Option<rtdb_maintenance::ColdTierPolicy>,
}

pub(crate) async fn connect_pool(
    cell: &rtdb_store::register::Cell, pool: &rtdb_store::register::Pool,
    domain: &rtdb_domain::storage_domain::StorageDomain,
    directory: Arc<dyn rtdb_cell_custody::pools::Directory>,
    records: rtdb_cell_registers::records::ControlRecords, effects: &rtdb_effects::Effects,
) -> Result<Arc<PoolCustody>> {
    let scope = rtdb_domain::placement::Scope {
        cell: rtdb_domain::names::CellName::try_from(cell.as_str().to_owned())?,
        pool: records.log_pool(pool).await?,
    };
    if !step::owns_domain(scope.pool.domain.as_str(), domain.as_str()) {
        return Err(rtdb_log::StorageRefusal::Unauthorized.anomaly());
    }
    PoolCustody::connect(scope, directory, records, Arc::clone(effects.monotonic())).await.map(Arc::new)
}

/// The logs of the pools of a process, with the one resolver of parent roots that all its openers share.
pub(crate) fn lifecycle_logs(custody: &Arc<PoolCustody>) -> rtdb_cell_registers::pool_logs::LifecycleLogs<rtdb_fold_persisted::durable_roots::ParentRoots> {
    let roots = Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached());
    rtdb_cell_registers::pool_logs::LifecycleLogs { pools: custody.clone(), parent_roots: Some(roots) }
}

pub(crate) fn root_resolver(logs: &rtdb_cell_registers::pool_logs::LifecycleLogs<rtdb_fold_persisted::durable_roots::ParentRoots>) -> Result<Arc<rtdb_fold_persisted::durable_roots::ParentRoots>> {
    logs.parent_roots.clone().ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::LOG_TIER_INPUT, "The logs of the process name no resolver of roots"))
}

/// The storage domain over `media`, with `configuration`'s `domainStorage` engine settings, for a node (which disposes
/// of its databases' key series and therefore requires `Keys::Retiring`). Its databases charge their memory to a scope
/// of the process's `memory`, report to and read from the pool `seat` names, and resolve the roots that heads name through
/// `parent_roots`. With `cache`, the node's disk cache, its immutable objects are read from that cache, then from the
/// zone peer the cache consults, then from storage. Each database derives its iids from its fork family's lineage
/// secret, from the domain's key home; Logkeeper seals its log records under keys of its own.
#[expect(clippy::too_many_arguments, reason = "the domain's media, caches and pool seat are each the caller's")]
pub fn node_domain(
    configuration: &NodeConfiguration, media: StorageMedia, memory: &Arc<MemoryBudget>,
    cache: Option<&Arc<DiskCache>>, effects: &rtdb_effects::Effects,
    seat: PoolSeat<'_>,
    parent_roots: Arc<rtdb_fold_persisted::durable_roots::ParentRoots>,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
    erasure_time: Arc<dyn rtdb_maintenance::jobs::ErasureTime>,
    runtime: &Installation,
) -> Result<NodeDomain> {
    let StorageMedia { domain, objects, keys, keyrings, recovery_history, .. } = media;
    let Keys::Retiring(retirement) = keys else {
        return Err(Anomaly::from_code(crate::errors::KEY_RETIREMENT_ROLE, "A process over a storage domain disposes of its key series and needs the key retirement"));
    };
    let OpenedObjects { opened, retirement: objects_retirement } = objects;
    let Some(objects_retirement) = objects_retirement else {
        return Err(Anomaly::from_code(crate::errors::KEY_RETIREMENT_ROLE, "A node over a storage domain needs the provider's retirement handle"));
    };
    let keys = Arc::clone(retirement.service());
    let mut opened = open_domain(configuration, &domain, opened, keyrings, memory, cache, effects, Some(&incidents))?;
    if let Some(history) = recovery_history {
        opened.units = opened.units.with_recovery_history(history);
    }
    opened.units = seat.checking_statements(opened.units);
    let reach = ByReachability::new(retirement);
    let collection = Arc::new(DomainCollection::new(reach, CollectionParts {
        cell: seat.cell.clone(),
        domain: domain.clone(),
        units: opened.units.clone(),
        keys: Arc::clone(&keys),
        options: rtdb_erasure::ErasureOptions::new(
            opened.settings.pass_resources(), configuration.domain_storage.collection_interval, rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
        ),
        registers: opened.registers,
        incidents: Arc::clone(&incidents),
        terminals: Some(rtdb_cell::databases::terminal_retention(seat.registers.directory(), seat.cell.clone())),
        objects: rtdb_unit_store::retirement::ObjectRetirement::new(objects_retirement),
        standings: seat.standings(),
    })?.with_retirement_windows(configuration.domain_storage.erase_retirement.as_ref()
        .map(crate::config::EraseRetirementSettings::authorize).transpose()?));
    // Every writer of a serving node judges a write's admission against the grant roots that the node observes at its decision.
    let ports = runtime.pool_ports(seat.registers, &seat.cell, seat.pool, seat.node, &domain, Arc::clone(opened.units.keys().clock()), seat.write_fence.clone());
    let opener = DatabaseOpener::new(OpenerParts {
        log: Arc::clone(&seat.log.log),
        place: seat.place(),
        standings: seat.standings(),
        interpreters: runtime.interpreters(),
        domain: domain.clone(),
        units: opened.units.clone(),
        keys,
        settings: opened.settings.clone(),
        parent_roots,
        incidents,
        reclaim: collection.clone(),
        ports,
    })?;
    let removal = erasure_policy(&configuration.domain_storage)?;
    let cold_tier_policy = crate::maintenance::cold_tier_policy(configuration)?;
    let merge_config = crate::maintenance::merge_config(configuration)?;
    let units = Arc::new(opened.units.clone());
    let jobs = Arc::new(DomainJobs::new(
        merge_config,
        domain, opened.units, Arc::clone(opener.page_cache()), Arc::clone(&opened.settings.lineage_secrets),
        collection.clone(), rtdb_engine::node_assembly::default_derived_kinds(), Arc::clone(&opened.settings.memory),
        Arc::clone(effects.monotonic()), Arc::new(rtdb_erasure::ProgressCoverage), removal, opener.masking_marks().cloned(),
    ).with_head_codec(runtime.head_codec())
        .with_observer(Arc::new(rtdb_maintenance::incidents::CompactionIncidents::new(Arc::clone(opener.incidents()))))
        .with_removal_standing(Arc::clone(collection.erasure_behind_registry()), erasure_time));
    Ok(NodeDomain { opener, collection, jobs, units, families: opened.families, cold_tier_policy })
}

/// The erasure policy the deployment states (SHARD-v2 §5.1 K11): its legal erasure bound and the bounds of the removal job inside
/// it, whose defaults are `domainStorage`'s documented ones.
fn erasure_policy(settings: &crate::config::DomainSettings) -> Result<rtdb_fold_core::erasure::ErasurePolicy> {
    rtdb_fold_core::erasure::ErasurePolicy::new(EraseInflight::new(settings.erase_inflight, ERASE_REWRITE_BOUND)?)
        .with_bounds(settings.legal_erasure_bound, settings.erase_rewrite_bound, settings.erase_window, settings.erase_rewrite_throughput)
}

/// The job planning and building of the storage domain over `media`, for a compaction worker (which never disposes and
/// therefore requires `Keys::Shared` and no provider retirement handle; Pass O §3.1, X13-p). A worker opens no database
/// and collects nothing: it builds the jobs a writer dispatches to it.
pub(crate) fn worker_jobs(
    configuration: &NodeConfiguration, media: StorageMedia, memory: &Arc<MemoryBudget>,
    cache: Option<&Arc<DiskCache>>, effects: &rtdb_effects::Effects, incidents: Option<Arc<dyn rtdb_observe::IncidentSink>>,
) -> Result<Arc<DomainJobs>> {
    let StorageMedia { domain, objects, keys, keyrings, .. } = media;
    let Keys::Shared(_) = keys else {
        return Err(Anomaly::from_code(crate::errors::KEY_RETIREMENT_ROLE, "A worker never disposes of key series and takes only a shared key service"));
    };
    let OpenedObjects { opened, retirement } = objects;
    if retirement.is_some() {
        return Err(Anomaly::from_code(crate::errors::KEY_RETIREMENT_ROLE, "A worker never deletes objects and takes no provider retirement handle"));
    }
    let opened = open_domain(configuration, &domain, opened, keyrings, memory, cache, effects, incidents.as_ref())?;
    let page_cache = rtdb_writer::page_cache(opened.settings.cache_bytes, &opened.settings.memory, effects.monotonic());
    let merge_config = crate::maintenance::merge_config(configuration)?;
    let erasure = erasure_policy(&configuration.domain_storage)?;
    // A worker plans nothing: it builds under the ledgers its request names, so it reads no masking mark.
    let jobs = DomainJobs::new(
        merge_config,
        domain, opened.units, page_cache, Arc::clone(&opened.settings.lineage_secrets),
        Arc::new(ByReachability::without_retirement()), rtdb_engine::node_assembly::default_derived_kinds(),
        Arc::clone(&opened.settings.memory),
        Arc::clone(effects.monotonic()), Arc::new(rtdb_erasure::ProgressCoverage), erasure, None,
    ).with_head_codec(crate::database_runtime::install().head_codec());
    // Without an exporter nothing reads a counter, and the default observer logs.
    Ok(Arc::new(match incidents {
        Some(incidents) => jobs.with_observer(Arc::new(rtdb_maintenance::incidents::CompactionIncidents::new(incidents))),
        None => jobs,
    }))
}

/// The opener of the storage domain over `media` for a read follower, which reads the domain's databases and never
/// writes, collects or disposes of them: it takes `Keys::Shared` and no provider retirement handle, as a worker does,
/// and its reclaim follows successors and refuses to collect ([`crate::read_only_reclaim::ReadOnlyReclaim`]). With `cache`, the
/// follower's disk cache, its immutable objects are read from that cache before storage.
pub(crate) fn follower_opener(
    configuration: &NodeConfiguration, media: StorageMedia, memory: &Arc<MemoryBudget>,
    cache: Option<&Arc<DiskCache>>, effects: &rtdb_effects::Effects, seat: PoolSeat<'_>,
    parent_roots: Arc<rtdb_fold_persisted::durable_roots::ParentRoots>,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
    runtime: &Installation,
) -> Result<DatabaseOpener> {
    let StorageMedia { domain, objects, keys, keyrings, .. } = media;
    let Keys::Shared(keys) = keys else {
        return Err(Anomaly::from_code(crate::errors::KEY_RETIREMENT_ROLE, "A read follower never disposes of key series and takes only a shared key service"));
    };
    let OpenedObjects { opened, retirement } = objects;
    if retirement.is_some() {
        return Err(Anomaly::from_code(crate::errors::KEY_RETIREMENT_ROLE, "A read follower never deletes objects and takes no provider retirement handle"));
    }
    let mut opened = open_domain(configuration, &domain, opened, keyrings, memory, cache, effects, Some(&incidents))?;
    opened.units = seat.checking_statements(opened.units);
    let ports = runtime.pool_ports(seat.registers, &seat.cell, seat.pool, seat.node, &domain, Arc::clone(opened.units.keys().clock()), seat.write_fence.clone());
    DatabaseOpener::new(OpenerParts {
        log: Arc::clone(&seat.log.log),
        place: seat.place(),
        standings: seat.standings(),
        interpreters: runtime.interpreters(),
        domain,
        units: opened.units,
        keys,
        settings: opened.settings,
        parent_roots,
        incidents,
        reclaim: Arc::new(crate::read_only_reclaim::ReadOnlyReclaim::new()),
        ports,
    })
}

/// Read-only storage opener for a disaggregated stateless analytical reader node: drops any retirement handles,
/// uses [`crate::read_only_reclaim::ReadOnlyReclaim`], mounts the `rtdb-read-tiers` [`DiskCache`], and isolates
/// reads under `analytical_memory` with no writer tenure or compaction/reclaim loops.
#[expect(clippy::too_many_arguments, reason = "the domain's media, caches and pool seat are each the caller's")]
pub(crate) fn analytical_reader_opener(
    configuration: &NodeConfiguration,
    media: StorageMedia,
    analytical_memory: &Arc<MemoryBudget>,
    cache: Option<&Arc<DiskCache>>,
    effects: &rtdb_effects::Effects,
    seat: PoolSeat<'_>,
    parent_roots: Arc<rtdb_fold_persisted::durable_roots::ParentRoots>,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
    runtime: &Installation,
) -> Result<DatabaseOpener> {
    let StorageMedia { domain, objects, keys, keyrings, .. } = media;
    let keys = Arc::clone(keys.service());
    let OpenedObjects { opened, retirement: _ } = objects;
    let mut opened = open_domain(configuration, &domain, opened, keyrings, analytical_memory, cache, effects, Some(&incidents))?;
    opened.units = seat.checking_statements(opened.units);
    let ports = runtime.pool_ports(seat.registers, &seat.cell, seat.pool, seat.node, &domain, Arc::clone(opened.units.keys().clock()), seat.write_fence.clone());
    DatabaseOpener::new(OpenerParts {
        log: Arc::clone(&seat.log.log),
        place: seat.place(),
        standings: seat.standings(),
        interpreters: runtime.interpreters(),
        domain,
        units: opened.units,
        keys,
        settings: opened.settings,
        parent_roots,
        incidents,
        reclaim: Arc::new(crate::read_only_reclaim::ReadOnlyReclaim::new()),
        ports,
    })
}

/// Synchronizes `directory` (Monitor Object) from `membership`'s current published `PoolView` for `pool`.
pub(crate) fn sync_analytical_directory(
    directory: &rtdb_cell::analytical_pool::AnalyticalReaderDirectory,
    membership: &Membership,
    pool: &rtdb_store::register::Pool,
    now_millis: i64,
    uri_scheme: &str,
) -> Arc<rtdb_cell::analytical_pool::AnalyticalPoolSnapshot> {
    if let Some(view) = membership.pool(pool) {
        directory.sync_from_pool_view(&view, now_millis, uri_scheme)
    } else {
        directory.snapshot()
    }
}

/// The port through which a process that writes nothing asks the nodes of its pool to keep its served claims.
#[cfg(feature = "servers")]
pub(crate) fn served_by_pool(
    network: &Arc<dyn rtdb_net::Network>, identity: &rtdb_identity::NodeIdentity, effects: &rtdb_effects::Effects,
    records: rtdb_cell_registers::records::ControlRecords,
    cell: &rtdb_store::register::Cell, pool: &rtdb_store::register::Pool,
) -> Result<Arc<rtdb_cell::peer::served_claims::ServedByPool>> {
    let dialer = rtdb_cell::peer::Dialer::new(network.clone(), identity.clone(), SERVED_CLAIM_DIAL, Arc::clone(effects.wall()))?;
    Ok(rtdb_cell::peer::served_claims::ServedByPool::new(dialer, records, cell.clone(), pool.clone()))
}

#[cfg(feature = "servers")]
const SERVED_CLAIM_DIAL: Duration = Duration::from_secs(2);

/// A storage domain's units opened at its provider leaf, its reclaim registers in the provider's `RegisterSpace` (Pass L
/// §3.1), never the unit store, which refuses a key outside its families, and the settings its databases open with.
struct OpenedDomain {
    units: UnitStore,
    registers: rtdb_store::register::RegisterStore,
    settings: DatabaseSettings,
    families: StorageKeys,
}

#[expect(clippy::too_many_arguments, reason = "the domain's media, caches and incidents are each the caller's")]
fn open_domain(
    configuration: &NodeConfiguration,
    domain: &rtdb_domain::storage_domain::StorageDomain,
    opened: rtdb_blob::OpenedProvider,
    keyrings: Arc<rtdb_keys::keyrings::UnitKeyrings>,
    memory: &Arc<MemoryBudget>,
    cache: Option<&Arc<DiskCache>>,
    effects: &rtdb_effects::Effects,
    incidents: Option<&Arc<dyn rtdb_observe::IncidentSink>>,
) -> Result<OpenedDomain> {
    let settings = &configuration.domain_storage;
    if let Some(retirement) = &settings.erase_retirement { retirement.authorize()?; }
    let plaintext_tier = match &settings.plaintext_cache {
        None => PlaintextTier::Off,
        Some(cache) => PlaintextTier::enabled(
            PlaintextCacheConfig {
                hugepages: std::env::var_os("RTDB_HUGEPAGES").as_deref() == Some(std::ffi::OsStr::new("1")),
                memory_bytes: cache.memory_bytes,
                spill: cache.spill_path.clone().map(|directory| SpillConfig { directory, bytes: cache.spill_bytes }),
                swap_encrypted: cache.swap_encrypted,
            },
            memory.scope(),
        ),
    };
    let (units, spaces) = UnitStore::open_provider(&configuration.scratch_parent, opened, Arc::clone(&keyrings), plaintext_tier)?;
    let units = match cache {
        Some(cache) => {
            let namespace = rtdb_blob::key::ObjectKey::new(format!("domain/{}", domain.as_str()))?;
            units.with_disk_cache(Arc::clone(cache), namespace)
        }
        None => units,
    };
    let units = match incidents {
        Some(incidents) => units.with_damage_told_to(Arc::clone(incidents)),
        None => units,
    };
    let registers = rtdb_store::register::RegisterStore::new(spaces.registers);
    let families = rtdb_unit_store::birth_records::StorageKeys::new(Arc::new(units.clone()), Arc::clone(keyrings.lineages()?));
    let lineage_secrets: Arc<dyn LineageSecrets> = Arc::new(families.clone());
    let settings = DatabaseSettings {
        erase_ledger_bytes: settings.erase_ledger_bytes(memory.limit_bytes())?,
        ..DatabaseSettings::placed(
            Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), memory.scope(), lineage_secrets,
            EraseInflight::new(settings.erase_inflight, ERASE_REWRITE_BOUND)?, settings.legal_erasure_bound,
        )
    };
    Ok(OpenedDomain { units, registers, settings, families })
}

/// Who keeps the served claims of this process.
enum ServedClaims {
    /// The served log of this node, its watch, and what shows other nodes of the pool that the keepers take a write.
    Own(NodeClaims),
    /// A stateless reader writes nothing and asks the nodes of its pool.
    Pool(Arc<rtdb_cell::peer::served_claims::ServedByPool>),
}

impl ServedClaims {
    fn own(&self) -> Option<&NodeClaims> {
        match self {
            Self::Own(own) => Some(own),
            Self::Pool(_) => None,
        }
    }

    fn keeper(&self) -> ClaimKeeper {
        match self {
            Self::Own(own) => ClaimKeeper::Own(Arc::clone(&own.claims)),
            Self::Pool(pool) => ClaimKeeper::Pool(pool.clone()),
        }
    }
}

struct NodeSettings {
    network: Arc<dyn Network>,
    effects: rtdb_effects::Effects,
    identity: NodeIdentity,
    /// The registers (`route/`, `name/`, `member/`, `due/`), opened from the deployment.
    registers: rtdb_cell::maintenance::due_store::DueStore,
    /// The logs of the cell's pools, through Logkeeper.
    logs: rtdb_cell_registers::pool_logs::LifecycleLogs<rtdb_fold_persisted::durable_roots::ParentRoots>,
    /// Reaches the served logs of nodes of the pool that ended.
    node_logs: Arc<PoolCustody>,
    claims: ServedClaims,
    access: rtdb_cell::head_access::HeadAccess,
    own_log: rtdb_cell_registers::pool_logs::ScopedLog,
    /// Every node role keeps observing the store admission through it, which keeps its last round recent.
    keeper_time: Arc<KeeperTime>,
    /// The store admission, with the enrollment of the cell's region where it has one.
    write_fence: Arc<dyn rtdb_domain::write_fence::CellWriteFence>,
    log_identities: Arc<dyn rtdb_identity::cell_authority::EvidenceVerifier>,
    pool_keks: Arc<dyn rtdb_cell_registers::pool_kek::PoolKeks>,
    recovery_coverage: Option<Arc<dyn rtdb_recovery_proof::cell::CellCoverageRead>>,
    /// A source Cell's recovery shipping on every node: its held images, and on the Cell's one designated recovery
    /// node, the pass coordination, the bucket lifecycle and a partner Cell's import plane.
    recovery_shipping: Option<rtdb_cell::lifecycle::region_recovery::assembly::ShippingRecoveryPorts>,
    runtime: Installation,
    /// The certificate's renewal standing, from `rtdb_identity::Renewal::standing`.
    standing: watch::Receiver<Standing>,
    /// Whether the cell admits this node's build to write.
    store_admitted: watch::Receiver<bool>,
    /// Also opens the pool's storage domain (`databases::writer_databases`), once the serving node exists: its writers
    /// tell the node's erasure observer, and wake parked descendants through the cell.
    configuration: NodeConfiguration,
    /// The receipts of the pool that no node can read, told once the node has its incidents.
    damaged_receipts: Vec<rtdb_cell_registers::records::DamagedReceipt>,
    allocation_limit_bytes: usize,
    /// The node's execution memory, shared by the serving engine and the storage domain's databases.
    memory: Arc<MemoryBudget>,
    /// Where the node accepts verified peers: operator requests, the control process's acts and its pool's nodes.
    peer: SocketAddr,
    /// Where the node accepts client TLS from the edge (`front`): the peer listener's host at the cell's client port.
    client: SocketAddr,
    /// A local deployment node's developer listener.
    local: Option<crate::spec::LocalListener>,
    /// What the node presents to clients: its own identity, following renewals, under its pool's client hostname.
    client_tls: Arc<rustls::ServerConfig>,
    /// The address peers use when the listener binds on all interfaces.
    advertise_host: Option<String>,
    cache_dir: PathBuf,
    /// Whether this node's writers compact their own databases; off when the pool has workers.
    local_compaction: bool,
    drain_within: Duration,
    agent: AgentOptions,
    history_policy: rtdb_cell_registers::records::HistoryPolicy,
    pool_class: Option<rtdb_cell_registers::pool_class::PoolClass>,
    /// The pool's limits, published with its membership headroom as its envelope.
    pool_limits: rtdb_cell_membership::pool_envelope::PoolLimits,
    follower_read_target: std::num::NonZeroU32,
}

#[cfg(feature = "servers")]
struct PoolAdapter {
    pool: String,
    memory: Arc<MemoryBudget>,
    qos: Arc<rtdb_budget::qos::SharedQosGovernor>,
    agent: std::sync::OnceLock<std::sync::Weak<Agent>>,
    /// The client bounded reads this node routes: its share of its pool's read demand.
    demand: Arc<PoolReadDemand>,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    wall: Arc<dyn bijection_effects::WallClock>,
}

#[cfg(feature = "servers")]
impl std::fmt::Debug for PoolAdapter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PoolAdapter").field("pool", &self.pool).finish_non_exhaustive()
    }
}

#[cfg(feature = "servers")]
impl PoolAdapter {
    fn agent(&self) -> Result<Arc<Agent>> {
        self.agent.get().and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| Anomaly::from_code(crate::errors::ADAPTER_STARTING, "The pool node is unavailable"))
    }
}

#[cfg(feature = "servers")]
#[async_trait::async_trait]
impl rtdb_adapter_services::data::adapter::AdapterIngress for PoolAdapter {
    fn pool(&self) -> &str { &self.pool }

    fn serving_node(&self) -> Option<String> { Some(self.agent().ok()?.node_id().to_owned()) }

    fn read_indexes(&self) -> Option<&dyn rtdb_adapter_services::data::adapter::ReadIndexRouting> {
        Some(self)
    }


    async fn recheck_certified_read(
        &self, name: &str, database: rtdb_storage_encoding::coord::DatabaseId, principal: &rtdb_auth::Principal,
    ) -> Result<()> {
        let agent = self.agent()?;
        let (current, _) = agent.residency().reads().admit(name, principal.tenant_member(), principal.role_session()).await?;
        if !step::still_serves(u128::from_be_bytes(current.0), u128::from_be_bytes(database.0)) {
            return Err(Anomaly::gone("The followed database no longer serves under this name"));
        }
        Ok(())
    }

    /// A client's bounded read counts as its pool's read demand ([`PoolReadDemand::place`]), then goes to the follower
    /// the pool places its database's reads on; a relayed one, uncounted, or one whose pool has no follower that accepts
    /// it, is served here from this node's followed replica once it has applied the read's cut. A linearizable read
    /// never comes here: the data service sends it to the writer ([`rtdb_adapter_services::data::adapter::AdapterIngress::writer`]).
    async fn reader(
        &self, name: &str, principal: &rtdb_auth::Principal, origin: rtdb_grpc::origin::RequestOrigin,
        read: rtdb_history::attachment::read_bound::ReplicaRead,
    ) -> Result<rtdb_adapter_services::data::adapter::ReaderTarget> {
        if matches!(read.cut(), rtdb_history::attachment::read_bound::ReplicaCut::Certified(_)) {
            return Err(Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "Only a read follower serves a certified read"));
        }
        let agent = self.agent()?;
        let reads = agent.residency().reads();
        let (db_id, access) = reads.admit(name, principal.tenant_member(), principal.role_session()).await?;
        let qos_lease = self.qos.admit_request(db_id)?;
        if self.demand.place(&origin, db_id, self.monotonic.now()) == ReadPlace::Pool
            && let Some(follower) = agent.mover().read_follower(db_id, origin.proof, origin.remote).await
        {
            return Ok(rtdb_adapter_services::data::adapter::ReaderTarget::Peer(follower));
        }
        let attachment = followed_attachment(reads, db_id, &read, &self.pool, &self.memory, access).await?;
        Ok(rtdb_adapter_services::data::adapter::ReaderTarget::Replica {
            attachment,
            hold: Some(Box::new(qos_lease)),
        })
    }

    async fn suspended_reader(
        &self, name: &str, principal: &rtdb_auth::Principal,
    ) -> Result<Option<rtdb_adapter_services::data::adapter::SuspendedReader>> {
        let agent = self.agent()?;
        let reads = agent.residency().reads();
        let (db_id, access) = reads.admit(name, principal.tenant_member(), principal.role_session()).await?;
        let qos_lease = self.qos.admit_request(db_id)?;
        let feed_key = reads.feed_key(db_id).await?;
        let (handle, head) = reads.suspended_read(db_id).await?;
        let attachment = rtdb_database::serving::HostedDatabase::new(handle, Arc::clone(&self.memory))
            .with_attachment_access(access)
            .with_capability_scope(self.pool.clone(), feed_key);
        Ok(Some(rtdb_adapter_services::data::adapter::SuspendedReader {
            attachment: Arc::new(attachment),
            read: rtdb_history::attachment::read_bound::ReplicaRead::from_read_index(head.cut().basis),
            hold: Box::new(qos_lease),
        }))
    }

    async fn writer(
        &self, name: &str, principal: &rtdb_auth::Principal, origin: rtdb_grpc::origin::RequestOrigin,
        purpose: rtdb_adapter_services::data::adapter::WriterPurpose,
    ) -> Result<rtdb_adapter_services::data::adapter::WriterTarget> {
        let agent = self.agent()?;
        use rtdb_adapter_services::data::adapter::{WriterPurpose, WriterTarget};
        let reads = agent.residency().reads();
        let (db_id, access) = reads.admit(name, principal.tenant_member(), principal.role_session()).await?;
        let qos_lease = self.qos.admit_request(db_id)?;
        if purpose == WriterPurpose::Erasure {
            principal.revalidate(rtdb_value::timestamp::Timestamp(self.wall.now().as_micros())).await?;
            principal.require_erasure(name)?;
            if let Some(capability) = principal.role_session() {
                let birth_key = reads.feed_key(db_id).await?;
                capability.authorize_database(self.pool.as_str(), db_id.0, &birth_key, access.explicit_ceilings(),
                    rtdb_auth::RightSet::only(rtdb_auth::Right::Erase), self.wall.now())?;
            }
        }
        let origin = if origin.relayed {
            AdapterOrigin::Relay
        } else {
            AdapterOrigin::Client { proof: origin.proof, remote: origin.remote }
        };
        let wake = match purpose {
            WriterPurpose::Serving => Some(WakeKind::Demand),
            WriterPurpose::Erasure => Some(WakeKind::Erasure),
            WriterPurpose::Speculative => None,
        };
        Ok(match agent.mover().adapter_writer(db_id, origin, wake).await? {
            AdapterWriter::Local { catalog, hold } => WriterTarget::Local { catalog, hold: Box::new((hold, qos_lease)) },
            AdapterWriter::Peer(stream) => WriterTarget::Peer(stream),
        })
    }
}

#[cfg(feature = "servers")]
#[async_trait::async_trait]
impl rtdb_adapter_services::data::adapter::ReadIndexRouting for PoolAdapter {
    fn has_read_followers(&self) -> bool {
        self.agent().is_ok_and(|agent| agent.mover().has_read_followers())
    }

    fn count_certified(
        &self, database: rtdb_storage_encoding::coord::DatabaseId, now: bijection_effects::Tick,
    ) -> rtdb_adapter_services::data::adapter::FollowerFanout {
        self.demand.place_certified(database, now)
    }

    async fn certified_follower(
        &self, database: rtdb_storage_encoding::coord::DatabaseId, fanout: rtdb_adapter_services::data::adapter::FollowerFanout,
        origin: rtdb_grpc::origin::RequestOrigin,
    ) -> Result<rtdb_identity::network_caps::CellChannel> {
        self.agent()?.mover().certified_follower(database, origin.proof, origin.remote, fanout.width, fanout.ticket).await
    }
}

/// The serving attachment of `db_id`'s followed handle for the bounded read `read`, scoped to the capabilities of
/// `pool` that cover its birth feed key.
#[cfg(feature = "servers")]
pub(crate) async fn followed_attachment(
    reads: &rtdb_cell::pool_reads::PoolReads, db_id: rtdb_storage_encoding::coord::DatabaseId,
    read: &rtdb_history::attachment::read_bound::ReplicaRead, pool: &str, memory: &Arc<MemoryBudget>,
    access: rtdb_history::attachment::access::AttachmentAccess,
) -> Result<Arc<rtdb_database::serving::HostedDatabase>> {
    let feed_key = reads.feed_key(db_id).await?;
    Ok(Arc::new(
        rtdb_database::serving::HostedDatabase::new(reads.reader(db_id, read).await?, Arc::clone(memory))
            .with_attachment_access(access)
            .with_capability_scope(pool.to_owned(), feed_key),
    ))
}

#[cfg(feature = "pgwire")]
struct PoolPgwire(rtdb_pgwire::ServerHandle);
#[cfg(feature = "pgwire")]
impl PgwireIngress for PoolPgwire {
    fn client(&self, stream: NetStream) -> Result<()> {
        self.0.serve_connection(stream)
    }
}

/// The node's gRPC listener, as its client front, its peer relay and the cell ingress reach it.
#[cfg(feature = "servers")]
pub(crate) struct PoolGrpc(pub(crate) rtdb_grpc::server::ServerHandle);

#[cfg(feature = "servers")]
impl GrpcIngress for PoolGrpc {
    fn client(&self, stream: NetStream) -> Result<()> {
        let peer = stream.peer_addr().as_tcp();
        let proof = stream.connection_proof()?;
        self.0.serve_connection(stream, peer, proof)
    }
}

#[cfg(feature = "servers")]
impl AdapterIngress for PoolGrpc {
    fn peer(&self, stream: rtdb_net::NetStream, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>) -> Result<()> {
        self.0.accept_pool_relay(stream, proof, remote)
    }

    fn accept_cell_ingress(&self, stream: NetStream, pool: rtdb_domain::names::PoolName) -> Result<()> {
        self.0.accept_cell_ingress(stream, pool)
    }
}

#[cfg(not(feature = "servers"))]
struct CellTrustRoots {
    cell: String,
    roots: Arc<rtdb_auth::policy_cache::PolicyCache>,
}

#[cfg(not(feature = "servers"))]
impl std::fmt::Debug for CellTrustRoots {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("CellTrustRoots").field("cell", &self.cell).finish_non_exhaustive()
    }
}

#[cfg(not(feature = "servers"))]
#[async_trait::async_trait]
impl rtdb_auth::PolicyLookup for CellTrustRoots {
    async fn policy_for(
        &self, cell: &str, versions: rtdb_trust::policy::PolicyVersions,
    ) -> Result<Arc<rtdb_auth::policy_cache::PolicyCache>> {
        if !step::serves_policy(cell, &self.cell) {
            return Err(rtdb_trust::policy::unavailable());
        }
        self.roots.for_version(versions).await
    }

    fn require_policy(&self, cell: &str, digest: &[u8; 32]) -> Result<()> {
        if !step::serves_policy(cell, &self.cell) {
            return Err(rtdb_trust::policy::unavailable());
        }
        self.roots.observed()?.require_policy(digest)
    }


}

/// What a stateless reader asks to keep its served claims. A node that writes keeps its own, and has none.
#[cfg(feature = "servers")]
fn pool_readers(
    stateless: bool, network: &Arc<dyn Network>, identity: &NodeIdentity, effects: &rtdb_effects::Effects,
    records: &rtdb_cell_registers::records::ControlRecords,
    cell: &rtdb_store::register::Cell, pool: &rtdb_store::register::Pool,
) -> Result<Option<Arc<rtdb_cell::peer::served_claims::ServedByPool>>> {
    stateless.then(|| served_by_pool(network, identity, effects, records.clone(), cell, pool)).transpose()
}

#[cfg(not(feature = "servers"))]
fn pool_readers(
    stateless: bool, _: &Arc<dyn Network>, _: &NodeIdentity, _: &rtdb_effects::Effects,
    _: &rtdb_cell_registers::records::ControlRecords, _: &rtdb_store::register::Cell, _: &rtdb_store::register::Pool,
) -> Result<Option<Arc<rtdb_cell::peer::served_claims::ServedByPool>>> {
    if stateless { Err(serves_no_reader()) } else { Ok(None) }
}

#[cfg(not(feature = "servers"))]
fn serves_no_reader() -> Anomaly {
    Anomaly::from_code(crate::errors::NOT_SERVING, "Stateless analytical reader nodes require the rtdb-host `servers` feature")
}

/// Opens the served claims of this node: with the nodes of its pool where it has `readers`, and in its own log otherwise.
async fn open_claims(
    logs: &PoolCustody, readers: Option<Arc<rtdb_cell::peer::served_claims::ServedByPool>>, identity: &NodeIdentity,
) -> Result<ServedClaims> {
    if let Some(readers) = readers {
        readers.open().await?;
        return Ok(ServedClaims::Pool(readers));
    }
    let node = rtdb_store::register::NodeId::new(identity.node().to_string());
    logs.open_served(&node).await.map(ServedClaims::Own)
}

fn covers_unpublished(quota: u64, unpublished: u64) -> Result<()> {
    if step::covers_unpublished(quota, unpublished) { return Ok(()); }
    Err(Anomaly::from_code(rtdb_log::errors::QUOTA_BELOW_UNPUBLISHED, format!(
        "The per-database quota of {quota} bytes is below the bound of {unpublished} bytes on what a database holds unpublished",
    )))
}

/// Observes the store admission of the cell once, and refuses a node that would write with a build that it does not admit.
async fn admit_store(
    admission: &rtdb_cell::store_admission::StoreAdmission, time: &KeeperTime, stateless_analytical: bool,
) -> Result<watch::Receiver<bool>> {
    if let Err(error) = admission.observe(time).await {
        tracing::warn!(code = %error.code.name, "The store admission could not be observed at startup; the node writes nothing until it is");
    }
    let store_admitted = admission.admitted();
    // A stateless reader writes nothing, so its build needs no admission.
    if !step::may_start(stateless_analytical, *store_admitted.borrow()) {
        return Err(Anomaly::from_code(crate::errors::STORE_NOT_ADMITTED, "The cell does not admit this build to write"));
    }
    Ok(store_admitted)
}

/// The revision of this build, as the cell admits it.
fn build_revision() -> String {
    #[cfg(feature = "servers")]
    { rtdb_adapter_services::verbs::capabilities().revision }
    #[cfg(not(feature = "servers"))]
    { option_env!("RTDB_REVISION").unwrap_or_default().to_owned() }
}

/// Starts the components of the node's role.
async fn start_role(
    stateless_analytical: bool, settings: NodeSettings, domain: DomainMedia, supervision: Supervision,
) -> Result<(HostHandle, HostDriver)> {
    if !stateless_analytical { return node(settings, domain, supervision).await; }
    #[cfg(feature = "servers")]
    { stateless_analytical_node(settings, domain, supervision).await }
    #[cfg(not(feature = "servers"))]
    { Err(serves_no_reader()) }
}

/// Runs what a node of every role watches until it ends.
fn watch_node(
    driver: &mut HostDriver, admission: Arc<rtdb_cell::store_admission::StoreAdmission>,
    keeper_time: Arc<KeeperTime>,
    region: Option<Arc<rtdb_cell::lifecycle::region_recovery::CellWriterEnrollment>>, served_watch: Option<Arc<ServedLogWatch>>,
) {
    let cancellation = driver.cancellation();
    let admission_cancellation = cancellation.clone();
    driver.watch(async move { admission.run(keeper_time, admission_cancellation).await });
    // Every node role answers reads, so each one keeps asking whether another region replaced its cell.
    if let Some(region) = region {
        let cancellation = cancellation.clone();
        driver.watch(async move { region.run(cancellation).await });
    }
    if let Some(watch) = served_watch {
        driver.watch(async move { watch.run(cancellation).await });
    }
}

/// Assembles a node: its serving engine, storage domain, agent, client front and peer relay, as components of one
/// [`HostDriver`]. The node serves once its listeners are bound and its member record names its peer address.
pub(crate) async fn start_node(sections: NodeSections, providers: NodeProviders, supervision: Supervision) -> Result<(HostHandle, HostDriver)> {
    let NodeProviders {
        effects, cloudwatch, identity, certification, registers: store, logs: directory, log_identities, pool_keks,
        domain, region_recovery, network,
    } = providers;
    // The node presents its own identity to clients; the certification held below keeps it renewed.
    let client_tls = Arc::new(identity.client_listener_config()?);
    let standing = certification.standing();
    let NodeSections {
        configuration, allocation_limit_bytes, memory, limits, peer, client, local, advertise_host, cache_dir,
        local_compaction, drain_within, agent, history_policy, pool_class, max_nodes, follower_read_target,
    } = sections;
    let configuration = configuration.with_cloudwatch(cloudwatch);
    let registers = DueStore::on(
        rtdb_cell_registers::registers::Registers::new(store.clone()), effects.entropy().clone(),
    );
    let cell = rtdb_store::register::Cell::new(identity.scope().cell.to_string());
    let pool = rtdb_cell::peer::own_pool(&identity.scope())?;
    let records = registers.control_records();
    records.require_versioned_terminal_evidence(&cell).await?;
    let damaged_receipts = records.require_versioned_terminal_receipts(&pool).await?;
    let runtime = database_runtime::install();
    let region = region_recovery.as_ref().map(|recovery| Arc::clone(&recovery.writer));
    let enrollment = region.clone().map(|region| region as Arc<dyn rtdb_domain::write_fence::CellWriteFence>);
    let admission = Arc::new(rtdb_cell::store_admission::StoreAdmission::new(
        registers.control_records(), cell.clone(), build_revision(),
        Arc::clone(effects.monotonic()), enrollment,
    ));
    let stateless_analytical = configuration.is_stateless_analytical_reader();
    let readers = pool_readers(stateless_analytical, &network, &identity, &effects, &records, &cell, &pool)?;
    let logs = connect_pool(&cell, &pool, &domain.storage.domain, directory, records, &effects).await?;
    let claims = open_claims(&logs, readers, &identity).await?;
    let served_watch = claims.own().map(|own| own.watch.clone());
    let lifecycle_logs = lifecycle_logs(&logs);
    let own_log = lifecycle_logs.pools.of(&pool).await?;
    // A node may write only its own pool's queue, so it asks the others for theirs.
    let other_pools = PeerPoolDues::new(
        cell.clone(), pool.clone(), registers.control_records(),
        Dialer::new(network.clone(), identity.clone(), rtdb_cell_registers::timing::ACT_TIMEOUT, Arc::clone(effects.wall()))?,
    );
    let registers = registers.with_peers(Arc::new(other_pools));
    let keeper_time = Arc::new(KeeperTime::new(Arc::clone(&own_log.log), Arc::clone(effects.wall())));
    let store_admitted = admit_store(&admission, &keeper_time, stateless_analytical).await?;
    let access = rtdb_cell::head_access::HeadAccess::new(
        registers.clone(), logs.clone(), Some((pool, logs.pool_feed())),
        cell,
    );
    let pool_limits = rtdb_cell_membership::pool_envelope::PoolLimits {
        max_nodes,
        max_open_per_node: step::open_limit(agent.admission.max_open),
        quota_bytes: limits.quota_bytes,
        max_record_bytes: step::wide_bytes(limits.max_record_bytes),
    };
    let follower_read_target = follower_read_target.unwrap_or(DEFAULT_FOLLOWER_READ_TARGET);
    let settings = NodeSettings {
        effects, network, identity, registers, logs: lifecycle_logs, node_logs: logs.clone(), claims, access, own_log, keeper_time: Arc::clone(&keeper_time), write_fence: admission.clone(), log_identities, pool_keks, runtime, standing, store_admitted, configuration, damaged_receipts, allocation_limit_bytes, memory,
        recovery_coverage: region_recovery.as_ref().map(|recovery| Arc::clone(&recovery.coverage)),
        recovery_shipping: region_recovery.and_then(|recovery| recovery.shipping),
        peer, client, local, client_tls, advertise_host, cache_dir, local_compaction, drain_within, agent, history_policy,
        pool_limits, pool_class, follower_read_target,
    };
    let (handle, mut driver) = start_role(stateless_analytical, settings, domain, supervision).await?;
    watch_node(&mut driver, admission, keeper_time, region, served_watch);
    driver.hold(certification);
    Ok((handle, driver))
}

/// The generation of the pool's session-state key every node seals under.
const SESSION_STATE_KEY: u32 = 1;

/// The pool's session-state keyring (Pass N §3.4): its key staged in the domain's key home, so every node of the pool
/// seals and opens portable session state under the same key.
pub(crate) async fn session_state_keyring(
    keys: &rtdb_keys::session_state::SessionStateKeys,
) -> Result<rtdb_session::portable::SessionStateKeyring> {
    let key = keys.stage(SESSION_STATE_KEY).await
        .map_err(|error| rtdb_keys::keyrings::custody_error("pool session-state key", error))?;
    Ok(rtdb_session::portable::SessionStateKeyring::new(
        rtdb_session::portable::SessionStateKey::new(SESSION_STATE_KEY, *key.as_bytes()),
    ))
}

/// A read follower's session-state keyring: the key its pool's nodes staged, opened and never minted, since a
/// follower writes nothing to the key home. A follower that starts before any node of its pool fails to start and is
/// restarted.
pub(crate) async fn staged_session_state_keyring(
    keys: &rtdb_keys::session_state::SessionStateKeys,
) -> Result<rtdb_session::portable::SessionStateKeyring> {
    let key = keys.open(SESSION_STATE_KEY).await
        .map_err(|error| rtdb_keys::keyrings::custody_error("pool session-state key", error))?;
    Ok(rtdb_session::portable::SessionStateKeyring::new(
        rtdb_session::portable::SessionStateKey::new(SESSION_STATE_KEY, *key.as_bytes()),
    ))
}

async fn node(mut settings: NodeSettings, domain: DomainMedia, supervision: Supervision) -> Result<(HostHandle, HostDriver)> {
    // The storage domain is opened from the configuration as given, before the node's own adjustments below.
    let storage_configuration = settings.configuration.clone();
    if settings.configuration.disk_cache.is_none() {
        settings.configuration.disk_cache = Some(crate::config::DiskCacheSettings { path: settings.cache_dir.clone(), maximum_bytes: Some(1 << 30), maximum_ratio: 0.5 });
    }
    settings.configuration.compactor.threads = step::compaction_threads(settings.local_compaction, settings.configuration.compactor.threads);
    if step::compacts(settings.configuration.compactor.threads) { crate::maintenance::warn_of_small_merges(&settings.memory); }
    // Validates the adjusted configuration; the budget itself was sized before the databases were built.
    settings.configuration.node_options(settings.allocation_limit_bytes)?;
    let peer_cache_settings = settings.configuration.peer_cache.clone();
    let memory = Arc::clone(&settings.memory);
    let pool = rtdb_cell::peer::own_pool(&settings.identity.scope())?;
    let recovery_shipping = settings.recovery_shipping.take();
    if let Some(class) = &settings.pool_class {
        settings.registers.control_records().bind_pool_class(&pool, class).await?;
    }
    let membership = Arc::new(rtdb_cell_membership::membership::Membership::default());
    let analytical_directory = Arc::new(rtdb_cell::analytical_pool::AnalyticalReaderDirectory::new(pool.clone()));
    let effects = settings.effects;
    let _ = sync_analytical_directory(
        &analytical_directory,
        &membership,
        &pool,
        rtdb_cell_registers::timing::wall_millis(effects.wall().as_ref()),
        "grpc+tls",
    );
    #[cfg(feature = "servers")]
    let pool_envelope = rtdb_cell_membership::pool_envelope::PoolEnvelopeSource::new(
        pool.clone(), settings.pool_limits, Arc::clone(&membership), Arc::clone(effects.wall()),
    );
    let lifecycle_acts = Arc::new(PoolActs::new(settings.network.clone(), &settings.identity, Arc::clone(effects.wall()))?);
    #[cfg(feature = "servers")]
    let desk = Arc::new(LifecycleDesk::new(
        &effects,
        rtdb_store::register::Cell::new(settings.identity.scope().cell.to_string()),
        settings.registers.control_records(),
        settings.history_policy,
        60_000,
        lifecycle_acts.clone(),
        storage_configuration.domain_storage.legal_erasure_bound,
    ));
    #[cfg(feature = "servers")]
    let demand = Arc::new(PoolReadDemand::new(effects.monotonic().now(), settings.follower_read_target, settings.agent.admission.max_open));
    #[cfg(feature = "servers")]
    let qos = rtdb_budget::qos::SharedQosGovernor::for_memory(step::wide_bytes(settings.memory.limit_bytes()));
    #[cfg(feature = "servers")]
    let adapter = Arc::new(PoolAdapter {
        pool: pool.as_str().to_owned(), memory: Arc::clone(&settings.memory), qos, agent: Default::default(), demand: Arc::clone(&demand),
        monotonic: Arc::clone(effects.monotonic()), wall: Arc::clone(effects.wall()),
    });
    let control_lifecycle = Arc::new(rtdb_cell::peer::control_client::ControlLifecycleClient::new(
        settings.registers.control_records(),
        rtdb_cell::peer::Dialer::new(settings.network.clone(), settings.identity.clone(), rtdb_cell_registers::timing::ACT_TIMEOUT, Arc::clone(effects.wall()))?,
        Arc::clone(effects.wall()),
    ));
    #[cfg(feature = "servers")]
    let lifecycle = Arc::new(PoolLifecycle::new(
        desk, pool.clone(), Arc::clone(effects.wall()), control_lifecycle.clone(), settings.runtime.frame_facts(),
    ));
    #[cfg(feature = "servers")]
    {
        settings.configuration = settings.configuration.with_adapter_lifecycle(lifecycle.clone());
    }
    #[cfg(not(feature = "servers"))]
    let _ = (settings.pool_limits, settings.history_policy, settings.follower_read_target, &settings.access, &settings.client_tls, settings.client);
    let session_state = session_state_keyring(&domain.session_state).await?;
    let key_homes = vec![domain.storage.key_home.clone()];
    let opened = domain.storage.opened.clone();
    let ((server, mut server_driver), (heads, databases, roots, demand_registration, (units, families), cold_tier_policy, views)) =
        Box::pin(ServerDriver::open_hosted_application_with(
            settings.configuration, settings.allocation_limit_bytes, memory, session_state,
            effects.clone(), settings.network.clone(),
            crate::meters::process(rtdb_telemetry::metric_export::Role::Node, &settings.identity),
            |configuration, cache, metrics, reports| {
                let own_log = &settings.own_log;
                let DomainMedia { storage, due_keys, session_state: _ } = domain;
                let node_id = rtdb_store::register::NodeId::new(settings.identity.node().to_string());
                let parent_roots = root_resolver(&settings.logs)?;
                let cell = rtdb_store::register::Cell::new(own_log.scope.cell.as_str());
                let grants = rtdb_cell_registers::grant_roots::GrantSource::new(settings.registers.directory().shared().clone(), cell.clone(), pool.clone());
                let roots = rtdb_auth::policy_cache::signer_watch::SignerWatch::with_proof_clock(
                    crate::proof_clock::of(effects.monotonic(), &settings.keeper_time), grants, due_keys,
                );
                let realm = rtdb_domain::names::CellName::try_from(own_log.scope.cell.as_str().to_owned())?;
                let incidents = crate::resources::reclaim_incidents(metrics)?;
                rtdb_cell::damaged_receipts::tell(incidents.as_ref(), &settings.damaged_receipts);
                let NodeDomain { opener, collection, jobs, units, families, cold_tier_policy } = node_domain(
                    &storage_configuration, storage, &settings.memory, cache, &effects,
                    PoolSeat {
                        registers: &settings.registers, pool: &pool, node: &node_id,
                        cell: rtdb_store::register::Cell::new(own_log.scope.cell.as_str()), log: own_log,
                        write_fence: Some(settings.write_fence.clone()),
                    },
                    parent_roots,
                    Arc::clone(&incidents),
                    Arc::new(rtdb_writer::erasure_time::ErasureTime(own_log.log.clone())),
                    &settings.runtime,
                )?;
                let opener = opener.with_reports(reports);
                // The pool publishes the quota, so a database opened under a larger bound would hold more than it says.
                covers_unpublished(settings.pool_limits.quota_bytes, opener.settings().limits.unpublished_bytes)?;
                #[cfg(feature = "servers")]
                let read_demand = register_pool_read_demand(metrics, &cell, &pool, Arc::clone(&demand))?;
                #[cfg(not(feature = "servers"))]
                let read_demand = ();
                let demand_registration = (
                    read_demand,
                    settings.claims.own().map(|own| own.watch.register(metrics, Arc::clone(metrics.memory()))).transpose()?,
                    crate::meters::register_root_sizes(metrics, Arc::clone(opener.root_sizes()))?,
                    crate::meters::register_wall_gap(metrics, Arc::clone(&settings.keeper_time))?,
                );
                #[cfg(feature = "servers")]
                let seal_history = rtdb_cell::seal_history::StoredSealHistory::new(
                    opener.buffers().object_store().clone(), opener.domain_name().into(),
                );
                #[cfg(feature = "servers")]
                let database_opener = opener.clone();
                #[cfg(feature = "servers")]
                let databases = rtdb_cell::databases::writer_databases(opener, collection, jobs, Arc::clone(&membership));
                // The node's one cut-view opener: retained-history reads, family member reads and every other one-off read
                // share its floor, mask admission and `views-full` bound (`CutView` CV0, CV4).
                let views = rtdb_cell::cut_views::CutViews::new(
                    pool.clone(), own_log.clone(), settings.registers.control_records(), databases.opener().clone(),
                    settings.claims.keeper(), Arc::clone(&databases.opener().settings().memory),
                    step::view_cache_bytes(databases.opener().settings().cache_bytes),
                    settings.agent.admission.max_open,
                );
                #[cfg(feature = "servers")]
                let heads = {
                    let route = Arc::new(HomeRoute::new(cell.clone(), pool.clone(), Arc::clone(&settings.logs.pools), settings.registers.control_records(), Arc::clone(effects.wall())));
                    let dial = Dialer::new(settings.network.clone(), settings.identity.clone(), Duration::from_secs(10), Arc::clone(effects.wall()))?;
                    let beacon = Arc::new(RemoteIdleBeacon::new(route, dial, rtdb_adapter_services::idle_owner::MarkTransport::new(&settings.memory)));
                    let reader = SealedChangesReader::new(views.clone(), Arc::clone(&settings.log_identities)).with_idle_beacon(beacon);
                    let heads = NodeHeads::new(settings.access.with_pool_envelope(pool_envelope), settings.runtime.frame_facts(), CellHeadsCollaborators {
                        pool_watch: Some(PoolWatch::new(
                            pool.to_string(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), own_log.log.clone(), roots.freshness(),
                        )),
                        seal_history: Some(seal_history),
                        sealed_changes_reader: Some(reader),
                        database_opener: Some(database_opener),
                        incidents: Some(incidents),
                    });
                    configuration.adapter_heads = Some(Arc::clone(&heads));
                    configuration.cell_trust = Some(crate::config::CellTrust { realm, roots: heads.clone() });
                    heads
                };
                #[cfg(not(feature = "servers"))]
                let heads = {
                    let trust_roots = roots.freshness();
                    configuration.cell_trust = Some(crate::config::CellTrust {
                        realm: realm.clone(),
                        roots: Arc::new(CellTrustRoots { cell: realm.as_str().to_owned(), roots: Arc::clone(&trust_roots) }),
                    });
                    trust_roots
                };
                let placed = HostedOptions {
                    #[cfg(feature = "servers")]
                    pool_data: Some(rtdb_adapter_services::data::service::PoolData {
                        ingress: adapter.clone(), heads: Arc::clone(&heads),
                    }),
                    key_births: Some(Arc::new(crate::key_births::ControlKeyBirths::new(
                        Arc::clone(&control_lifecycle), settings.registers.control_records(), cell.clone(),
                        databases.opener().clone(), own_log.clone(), Arc::clone(effects.wall()),
                    ))),
                    key_homes,
                    recovery_coverage: settings.recovery_coverage,
                    analytical_directory: Some(Arc::clone(&analytical_directory)),
                    ..Default::default()
                };
                Ok((placed, (heads, databases, roots, demand_registration, (units, families), cold_tier_policy, views)))
            },
        )).await?;
    #[cfg(feature = "pgwire")]
    let pgwire = server.pgwire().map(|handle| Arc::new(PoolPgwire(handle.clone())) as Arc<dyn PgwireIngress>);
    #[cfg(all(feature = "servers", not(feature = "pgwire")))]
    let pgwire: Option<Arc<dyn PgwireIngress>> = None;
    #[cfg(feature = "servers")]
    let grpc = server.grpc().map(|handle| Arc::new(PoolGrpc(handle.clone())));
    let peer = settings.network.bind(settings.peer.into()).await?;
    let peer_address = peer.local_addr();
    #[cfg(feature = "servers")]
    let client = if step::serves_clients(pgwire.is_some(), grpc.is_some()) {
        let client_bind = match peer_address.as_memory() {
            Some(name) => NetAddress::memory(format!("{name}-client")),
            None => settings.client.into(),
        };
        Some(settings.network.bind(client_bind).await?)
    } else {
        None
    };
    #[cfg(feature = "servers")]
    let local = match &settings.local {
        Some(local) => Some(crate::local_listener::bind(local, &server, &settings.network, &storage_configuration, effects.monotonic()).await?),
        None => None,
    };
    #[cfg(not(feature = "servers"))]
    if settings.local.is_some() {
        return Err(Anomaly::from_code(
            crate::errors::NOT_SERVING,
            "Local plaintext listeners require the rtdb-host `servers` feature",
        ));
    }
    let addr = advertised(&peer_address, settings.advertise_host.as_deref())?;
    let registers = settings.registers.clone();
    let Supervision { mut driver, commands, lifecycle: host_lifecycle } = supervision;
    driver.register_probe(&server)?;
    let cancellation = driver.cancellation();
    // The pool signer of this node, as the roots that the follower keeps fresh admit it.
    let pool_signer = recovery_shipping.as_ref().map(|_| roots.freshness());
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move { roots.follow(cancellation).await; Ok(()) });
    }
    #[cfg(feature = "servers")]
    {
        let routes = heads.route_view_follower();
        let clock = Arc::clone(effects.monotonic());
        let cancellation = cancellation.clone();
        driver.spawn(async move { routes.run(clock, cancellation).await; Ok(()) });
    }
    let recovery_databases = recovery_shipping.as_ref().map(|_| Arc::clone(&databases));
    let recovery_pools = Arc::clone(&settings.logs.pools);
    // The disk cache's lifetime orders this node in `rank`, and the zone's peers read its cache over mTLS.
    let mut agent_options = settings.agent;
    let mut member_routes = Vec::new();
    #[cfg(feature = "servers")]
    {
        agent_options.client = client.as_ref()
            .map(|client| advertised(&client.local_addr(), settings.advertise_host.as_deref())).transpose()?;
    }
    if let Some(cache) = server.disk_cache().cloned() {
        let lifetime = cache.lifetime(effects.entropy().as_ref())?;
        agent_options.cache = Some(lifetime.as_uuid().hyphenated().to_string());
        let peer = PeerCache {
            network: settings.network.clone(),
            wall: Arc::clone(effects.wall()),
            identity: &settings.identity, registers: settings.registers.clone(), membership: Some(Arc::clone(&membership)),
            zone: agent_options.zone.clone(), settings: &peer_cache_settings, cache, lifetime, memory: &settings.memory,
        };
        if let Some(route) = join(peer, cancellation.clone(), &mut driver)? {
            agent_options.serves_cache = true;
            member_routes.push(route);
        }
    }
    let attachments = server.node().clone();
    #[cfg(feature = "servers")]
    let read_placement = {
        let read_clock = Arc::clone(effects.monotonic());
        Some(Arc::new(move || demand.placement(read_clock.now())) as Arc<dyn Fn() -> rtdb_cell_registers::records::ReadPlacementLoad + Send + Sync>)
    };
    #[cfg(not(feature = "servers"))]
    let read_placement = None;
    let disposal = rtdb_cell::disposal::ended_disposal(
        Arc::clone(effects.wall()), rtdb_store::register::Cell::new(settings.identity.scope().cell.to_string()), pool.clone(),
        settings.registers.clone(), settings.own_log.clone(), Arc::clone(&databases),
    );
    let agent = Agent::new(AgentParts {
        due_budget: rtdb_cell::maintenance::due_runner::DueBudget::default(),
        network: settings.network.clone(),
        job_client: network_caps::bind(JobClient, &settings.network, &MemberContext {
            identity: settings.identity.clone(), wall: Arc::clone(effects.wall()),
        })?,
        monotonic: Arc::clone(effects.monotonic()),
        wall: Arc::clone(effects.wall()),
        identity: settings.identity.clone(), registers: settings.registers.clone(),
        logs: settings.logs, databases, disposal, opened,
        attachments: Arc::new(attachments), addr: addr.clone(), standing: settings.standing,
        store_admitted: settings.store_admitted,
        options: agent_options,
        pool_acts: lifecycle_acts,
        read_placement,
        views,
    }).await?;
    #[cfg(feature = "servers")]
    let _ = adapter.agent.set(Arc::downgrade(&agent));
    #[cfg(feature = "servers")]
    {
        heads.access().install_owner_time_seats(agent.seats());
        heads.access().install_pool_reads(agent.residency().reads());
    }
    {
        let (registers, pool, node) = (registers.clone(), agent.pool().clone(), rtdb_store::register::NodeId::new(agent.node_id()));
        #[cfg(feature = "servers")]
        let addresses = Addresses {
            operator: None, peer: Some(peer_address), client: client.as_ref().map(|client| client.local_addr()),
            local_pgwire: local.as_ref().and_then(|local| local.pgwire_address()),
            local_grpc: local.as_ref().and_then(|local| local.grpc_address()),
            node: Some(agent.node_id().to_owned()), ..Addresses::default()
        };
        #[cfg(not(feature = "servers"))]
        let addresses = Addresses {
            operator: None, peer: Some(peer_address), client: None,
            local_pgwire: None, local_grpc: None,
            node: Some(agent.node_id().to_owned()), ..Addresses::default()
        };
        let monotonic = Arc::clone(effects.monotonic());
        let require_summary = settings.pool_class.is_some();
        driver.ready_with(Box::pin(async move {
            let peer = addr;
            loop {
                let record = registers.control_records().read_member(&pool, &node).await?.map(|tagged| tagged.value);
                let standing = record.is_some_and(|record| step::member_stands(record.addr() == peer, record.draining()));
                let summary_seen = standing && require_summary && matches!(
                    registers.control_records().read_membership_summary(&pool, None).await?,
                    rtdb_store::register::RegisterRead::Changed(_)
                );
                if step::membership_ready(standing, require_summary, summary_seen) {
                    return Ok(addresses);
                }
                monotonic.sleep(MEMBERSHIP_POLL).await;
            }
        }));
    }
    // The agent's exit request (drained, certificate expiry, every watchdog fired) stops the node.
    driver.exit_on(agent.exit());
    {
        let (agent, cancellation) = (Arc::clone(&agent), cancellation.clone());
        driver.enter_with(async move { agent.enter(&cancellation).await });
    }
    driver.watch(server_driver.export());
    driver.spawn(server_driver.run());
    { let agent = Arc::clone(&agent); let cancellation = cancellation.clone(); driver.watch(async move { agent.watch(cancellation).await }); }
    { let agent = Arc::clone(&agent); let cancellation = cancellation.clone(); driver.spawn(async move { agent.run(cancellation).await; Ok(()) }); }
    #[cfg(feature = "servers")]
    if let Some(client) = client {
        let front = Arc::new(Front { pool: pool.as_str().to_owned(), tls: settings.client_tls, pgwire, grpc: grpc.clone().map(|grpc| grpc as Arc<dyn GrpcIngress>) });
        let accepts = driver.count_accepts(&server, "client")?;
        driver.spawn(rtdb_cell_ingress::front::serve(client, accepts, front, effects.monotonic().clone(), cancellation.clone()));
    }
    #[cfg(feature = "servers")]
    if let Some(local) = local {
        for accept in local.serve(Arc::clone(server.node().memory()), cancellation.clone()) { driver.spawn(accept); }
    }
    // Every node of a shipping Cell ships the databases whose writer seat it holds, under that seat's writer tenure,
    // when the Cell's one designated recovery node asks. The designated node coordinates the passes and owns the
    // recovery buckets, and, in a partner Cell, serves its Control the declared-loss opening and replacement births.
    let (images, partner) = match (recovery_shipping, recovery_databases, pool_signer) {
        (Some(shipping), Some(databases), Some(pool_signer)) => {
            use rtdb_cell::lifecycle::region_recovery::{
                assembly::{ShippingRecoveryPorts, ShippingRole, SourceRecovery}, barrier::CellDatabaseLogs,
            };
            use rtdb_cell::peer::image_holders::PeerImageHolders;
            let ShippingRecoveryPorts { source, role } = shipping;
            let cell = rtdb_store::register::Cell::new(settings.identity.scope().cell.to_string());
            let images = Arc::new(source.held_images(
                effects.entropy().clone(), Arc::clone(agent.residency().table()), pool_signer, cell.clone(), settings.own_log.clone(),
                Arc::clone(&databases), registers.control_records(),
            )?);
            agent.seats().install_park_recovery(images.clone());
            let partner = match role {
                ShippingRole::Holder => None,
                ShippingRole::Designated { partner } => {
                    let period = source.shipper_period;
                    let dialer = Dialer::new(settings.network.clone(), settings.identity.clone(), period, Arc::clone(effects.wall()))?;
                    let logs = CellDatabaseLogs::new(cell.clone(), registers.control_records(), recovery_pools);
                    let holders = Arc::new(PeerImageHolders::new(
                        cell.clone(), pool.clone(), logs.clone(), registers.control_records(), effects.wall().clone(), dialer, period,
                    ));
                    let shipping = SourceRecovery::assemble(
                        source, holders, cell, logs, databases, registers.control_records(), settings.own_log.clone(),
                        Arc::clone(effects.monotonic()),
                    )?;
                    let cancellation = cancellation.clone();
                    driver.spawn(async move { shipping.run(cancellation).await; Ok(()) });
                    let realm = rtdb_domain::names::CellName::try_from(settings.identity.scope().cell.to_string())?;
                    partner.map(|partner| Arc::new(partner.assemble(
                        realm, units, families, agent.seats().replacement_root(), settings.own_log.clone(),
                    )))
                }
            };
            (Some(images), partner)
        }
        _ => (None, None),
    };
    #[cfg(feature = "servers")]
    let roots_rotated = {
        let heads = Arc::clone(&heads);
        Arc::new(move |version| heads.roots_rotated(version))
    };
    #[cfg(not(feature = "servers"))]
    let roots_rotated = {
        let _ = (&heads, cold_tier_policy);
        Arc::new(|_: u64| {})
    };
    {
        let directory = Arc::clone(&analytical_directory);
        let membership = Arc::clone(&membership);
        let pool = pool.clone();
        let wall = Arc::clone(effects.wall());
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            let mut changes = membership.changes();
            loop {
                let now = rtdb_cell_registers::timing::wall_millis(wall.as_ref());
                let _ = sync_analytical_directory(&directory, &membership, &pool, now, "grpc+tls");
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Ok(()),
                    changed = changes.changed() => {
                        if changed.is_err() {
                            return Ok(());
                        }
                    }
                }
            }
        });
    }
    {
        let ended = rtdb_cell_custody::pools::EndedNodes {
            logs: Arc::clone(&settings.node_logs),
            records: registers.control_records(), membership: Arc::clone(&membership),
            cell: agent.seats().cell().clone(), pool: pool.clone(), node: rtdb_store::register::NodeId::new(agent.node_id()),
            wall: Arc::clone(effects.wall()), clock: Arc::clone(effects.monotonic()),
        };
        let cancellation = cancellation.clone();
        driver.spawn(async move { ended.run(cancellation).await; Ok(()) });
    }
    if let Some(watch) = settings.claims.own().map(|own| own.watch.clone()) {
        use rtdb_cell::peer::keeper_probes::{ASK_WITHIN, KeeperProbes};
        let node = rtdb_store::register::NodeId::new(agent.node_id());
        let dialer = Dialer::new(settings.network.clone(), settings.identity.clone(), ASK_WITHIN, Arc::clone(effects.wall()))?;
        let stopping = Arc::clone(&agent);
        let leaving = rtdb_cell_custody::pools::Leaving {
            watch,
            probes: Box::new(KeeperProbes::new(
                dialer, registers.control_records(), agent.seats().cell().clone(), pool.clone(), node.clone(),
            )),
            records: registers.control_records(), pool: pool.clone(), node, wall: Arc::clone(effects.wall()),
            stop: Box::new(move || {
                let agent = Arc::clone(&stopping);
                Box::pin(async move { agent.mover().drain().await })
            }),
        };
        let cancellation = cancellation.clone();
        driver.spawn(async move { leaving.run(cancellation).await; Ok(()) });
    }
    let handler = Arc::new(NodeHandler {
        node: agent.clone(), records: registers.control_records(), wall: Arc::clone(effects.wall()),
        extension_protocols: vec![
            #[cfg(feature = "servers")]
            Arc::new(IdleOwnerProtocol::new(Arc::clone(&agent), rtdb_adapter_services::idle_owner::MarkTransport::new(server.node().memory()))),
            #[cfg(feature = "servers")]
            Arc::new(rtdb_adapter_services::admin::maintenance::Maintenance {
                agent: Arc::clone(&agent),
                host: Arc::new(crate::maintenance::Maintenance {
                    seats: Arc::clone(agent.seats()), server: server.clone(), commands: commands.clone(),
                    cold_tier_policy,
                }),
            }),
        ],
        member_routes,
        #[cfg(feature = "servers")]
        grpc: grpc.map(|grpc| grpc as Arc<dyn AdapterIngress>),
        #[cfg(not(feature = "servers"))]
        grpc: None,
        roots_rotated, membership, partner, images,
        served: settings.claims.own().map(|own| own.claims.clone()),
        keeper_probe: settings.claims.own().map(|own| own.probe.clone()),
        pool_keks: settings.pool_keks,
        asked: AskedWindows::new(Arc::clone(effects.monotonic())),
        controls: rtdb_cell::peer::control_entries::ControlEntries::new(
            registers.control_records(), agent.seats().cell().clone(), Arc::clone(effects.wall()), Arc::clone(effects.monotonic()),
        ),
    });
    let accepts = driver.count_accepts(&server, "peer")?;
    driver.spawn(rtdb_cell::peer::serve(peer, accepts, effects.monotonic().clone(), settings.identity, Arc::clone(effects.wall()), handler, cancellation.clone()));
    {
        let agent = Arc::clone(&agent);
        driver.drain_with(settings.drain_within, Box::pin(async move { let _ = agent.mover().drain().await; }));
    }
    {
        let server = server.clone();
        driver.stop_with(move || server.shutdown());
    }
    driver.hold((
        demand_registration,
        crate::meters::register_due_failures(server.metric_registry(), Arc::clone(agent.due_runner()))?,
        crate::meters::register_awaited_births(server.metric_registry(), Arc::clone(agent.awaited_births()))?,
        crate::meters::register_pending_retirements(server.metric_registry(), Arc::clone(agent.pending_retirements()))?,
        crate::meters::register_untaken_jobs(server.metric_registry(), Arc::clone(agent.untaken_jobs()))?,
    ));
    let handle = HostHandle::new(commands, host_lifecycle, Some(NodeParts {
        server, agent,
        #[cfg(feature = "servers")]
        lifecycle,
        registers,
    }));
    Ok((handle, driver))
}

/// Read-only pool ingress for a disaggregated stateless analytical reader node: serves reads under
/// `ServingRole::StatelessAnalytical` and refuses every writer call. `reads` only admits a read; each read is served
/// from a cut view `views` opens for that read alone, so the reader keeps no followed database and runs no replica
/// task. The view's permit is held through delivery of the reply stream, so the reader's views stay within
/// `admission.max_open`.
#[cfg(feature = "servers")]
struct StatelessAnalyticalAdapter {
    node: rtdb_store::register::NodeId,
    pool: String,
    reads: Arc<std::sync::OnceLock<rtdb_cell::pool_reads::PoolReads>>,
    views: std::sync::OnceLock<rtdb_cell::cut_views::CutViews>,
}

#[cfg(feature = "servers")]
impl StatelessAnalyticalAdapter {
    fn new(
        node: rtdb_store::register::NodeId,
        pool: String,
        reads: Arc<std::sync::OnceLock<rtdb_cell::pool_reads::PoolReads>>,
    ) -> Self {
        Self { node, pool, reads, views: std::sync::OnceLock::new() }
    }
}

/// Passive Object bridging `rtdb-session::StatelessAnalyticalPort` onto `CutViews`
/// and `PoolReads` for disaggregated `StatelessReader` Flight SQL nodes.
#[cfg(feature = "servers")]
struct PoolStatelessAnalyticalPort {
    cell: rtdb_domain::names::CellName,
    pool: rtdb_domain::names::PoolName,
    views: rtdb_cell::cut_views::CutViews,
    reads: Arc<std::sync::OnceLock<rtdb_cell::pool_reads::PoolReads>>,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    wall: Arc<dyn bijection_effects::WallClock>,
}

#[cfg(feature = "servers")]
impl std::fmt::Debug for PoolStatelessAnalyticalPort {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PoolStatelessAnalyticalPort")
            .field("cell", &self.cell)
            .field("pool", &self.pool)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "servers")]
#[async_trait::async_trait]
impl rtdb_session::StatelessAnalyticalPort for PoolStatelessAnalyticalPort {
    async fn admit_database(
        &self,
        database: &str,
        principal: &rtdb_auth::Principal,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<rtdb_session::AnalyticalReadPermit> {
        if cancellation.is_cancelled() {
            return Err(Anomaly::from_code(
                rtdb_database::errors::OPERATION_CANCELLED,
                "Operation was cancelled",
            ));
        }
        let now = self.wall.now();
        principal.revalidate(rtdb_value::timestamp::Timestamp(now.as_micros())).await?;
        let reads = self.reads.get().ok_or_else(|| {
            Anomaly::from_code(
                crate::errors::ADAPTER_STARTING,
                "The stateless analytical reader is starting",
            )
        })?;
        let (db_id, access) = reads
            .admit(database, principal.tenant_member(), principal.role_session())
            .await
            .map_err(|_| rtdb_session::catalog_not_admitted())?;
        let reader_scope = if let Some(capability) = principal.role_session() {
            if capability.cell() != &self.cell {
                return Err(rtdb_session::catalog_not_admitted());
            }
            let birth_key = reads
                .feed_key(db_id)
                .await
                .map_err(|_| rtdb_session::catalog_not_admitted())?;
            let permit = capability
                .authorize_database(
                    self.pool.as_str(),
                    db_id.0,
                    &birth_key,
                    access.explicit_ceilings(),
                    rtdb_auth::RightSet::only(rtdb_auth::Right::Read),
                    now,
                )
                .map_err(|_| rtdb_session::catalog_not_admitted())?;
            let scope = permit.reader_scope().clone();
            permit.check_page(capability, self.monotonic.now(), now)?;
            scope
        } else {
            let scope = principal
                .authorize_scoped(database, rtdb_auth::Right::Read)
                .map_err(|_| rtdb_session::catalog_not_admitted())?;
            principal.configured_read(database).map_err(|_| rtdb_session::catalog_not_admitted())?;
            scope
        };
        Ok(rtdb_session::AnalyticalReadPermit {
            database_id: db_id,
            reader_scope,
        })
    }

    async fn open_read(
        &self,
        database: &str,
        principal: &rtdb_auth::Principal,
        cut: Option<rtdb_storage_encoding::coord::Cut>,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<rtdb_session::OpenedStatelessRead> {
        let grant = self.admit_database(database, principal, cancellation).await?;
        let rtdb_cell::cut_views::BasisRead { reader, read, source, inflight, permit } = cancellation
            .run_until_cancelled(self.views.open_at_basis(
                grant.database_id,
                cut,
                grant.reader_scope.clone(),
            ))
            .await
            .ok_or_else(|| {
                Anomaly::from_code(
                    rtdb_database::errors::OPERATION_CANCELLED,
                    "Operation was cancelled",
                )
            })??;
        Ok(rtdb_session::OpenedStatelessRead {
            grant, reader, read, view: Box::new(permit),
            delivery: Arc::new(rtdb_session::serving::ViewedQueryDelivery::new(source, inflight)),
        })
    }
}

#[cfg(feature = "servers")]
impl std::fmt::Debug for StatelessAnalyticalAdapter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("StatelessAnalyticalAdapter").field("pool", &self.pool).finish_non_exhaustive()
    }
}

#[cfg(feature = "servers")]
#[async_trait::async_trait]
impl rtdb_adapter_services::data::adapter::AdapterIngress for StatelessAnalyticalAdapter {
    fn pool(&self) -> &str { &self.pool }

    fn serving_node(&self) -> Option<String> { Some(self.node.as_str().to_owned()) }

    async fn reader(
        &self, name: &str, principal: &rtdb_auth::Principal, _: rtdb_grpc::origin::RequestOrigin,
        _: rtdb_history::attachment::read_bound::ReplicaRead,
    ) -> Result<rtdb_adapter_services::data::adapter::ReaderTarget> {
        let starting = || Anomaly::from_code(crate::errors::ADAPTER_STARTING, "The stateless analytical reader is starting");
        let reads = self.reads.get().ok_or_else(starting)?;
        let views = self.views.get().ok_or_else(starting)?;
        let (db_id, access) = reads.admit(name, principal.tenant_member(), principal.role_session()).await?;
        let feed_key = reads.feed_key(db_id).await?;
        let (hosted, view) = views
            .open_cut_view(db_id, rtdb_cell::cut_views::HeadSelector::Latest)
            .await?
            .into_hosted(Arc::clone(views.memory()));
        let attachment = Arc::new(
            hosted.with_serving_role(rtdb_database::serving::ServingRole::StatelessAnalytical).with_attachment_access(access).with_capability_scope(self.pool.clone(), feed_key),
        );
        Ok(rtdb_adapter_services::data::adapter::ReaderTarget::Replica { attachment, hold: Some(Box::new(view)) })
    }

    async fn writer(
        &self, _: &str, _: &rtdb_auth::Principal, _: rtdb_grpc::origin::RequestOrigin,
        purpose: rtdb_adapter_services::data::adapter::WriterPurpose,
    ) -> Result<rtdb_adapter_services::data::adapter::WriterTarget> {
        if matches!(purpose, rtdb_adapter_services::data::adapter::WriterPurpose::Speculative) {
            return Err(rtdb_writer::adapter_submit::not_seat());
        }
        Err(Anomaly::from_code(
            rtdb_session::errors::READ_ONLY_TX,
            "Stateless analytical reader holds no writer tenure and refuses writes",
        ))
    }

    async fn recheck_certified_read(
        &self, name: &str, database: rtdb_storage_encoding::coord::DatabaseId, principal: &rtdb_auth::Principal,
    ) -> Result<()> {
        let reads = self.reads.get()
            .ok_or_else(|| Anomaly::from_code(crate::errors::ADAPTER_STARTING, "The stateless analytical reader is starting"))?;
        let (current, _) = reads.admit(name, principal.tenant_member(), principal.role_session()).await?;
        if !step::still_serves(u128::from_be_bytes(current.0), u128::from_be_bytes(database.0)) {
            return Err(Anomaly::gone("The followed database no longer serves under this name"));
        }
        Ok(())
    }
}

/// Assembles a disaggregated stateless analytical reader node (`analytical.mode = stateless_reader`):
/// opens the node in `ServingRole::StatelessAnalytical`, configures `FlightTransport` in `StatelessReader` mode
/// under an isolated analytical `MemoryBudget` + `rtdb-read-tiers` cache, and starts zero writer tenures,
/// zero Logkeeper write seats, and zero compaction or reclaim loops.
#[cfg(feature = "servers")]
async fn stateless_analytical_node(
    mut settings: NodeSettings, domain: DomainMedia, supervision: Supervision,
) -> Result<(HostHandle, HostDriver)> {
    let storage_configuration = settings.configuration.clone();
    if settings.configuration.disk_cache.is_none() {
        settings.configuration.disk_cache = Some(crate::config::DiskCacheSettings {
            path: settings.cache_dir.clone(),
            maximum_bytes: Some(1 << 30),
            maximum_ratio: 0.5,
        });
    }
    settings.configuration.compactor.threads = 0;
    settings.configuration.garbage.enabled = false;
    settings.configuration.read_only_databases = true;
    settings.configuration.pgwire = None;
    let node_options = settings.configuration.node_options(settings.allocation_limit_bytes)?;
    settings.configuration.validate_analytical()?;
    let analytical_memory_bytes = settings.configuration
        .analytical_memory_bytes(node_options.execution_memory_bytes)?
        .ok_or_else(|| Anomaly::from_code(
            crate::errors::INVALID_NODE_CONFIG,
            "Stateless analytical reader requires a positive analyticalMemoryBytes budget",
        ))?;
    let analytical_memory = MemoryBudget::new(analytical_memory_bytes);
    let pool = rtdb_cell::peer::own_pool(&settings.identity.scope())?;
    let cell = rtdb_store::register::Cell::new(settings.identity.scope().cell.to_string());
    let node_id = rtdb_store::register::NodeId::new(settings.identity.node().to_string());
    let effects = settings.effects;
    let pool_reads = Arc::new(std::sync::OnceLock::new());
    let adapter = Arc::new(StatelessAnalyticalAdapter::new(
        node_id.clone(), pool.as_str().to_owned(), Arc::clone(&pool_reads),
    ));
    let session_state = staged_session_state_keyring(&domain.session_state).await?;
    let key_homes = vec![domain.storage.key_home.clone()];
    let opened = domain.storage.opened.clone();
    let ((server, mut server_driver), (heads, views, roots)) =
        Box::pin(ServerDriver::open_hosted_application_with(
            settings.configuration, settings.allocation_limit_bytes, Arc::clone(&settings.memory), session_state,
            effects.clone(), settings.network.clone(),
            crate::meters::process(rtdb_telemetry::metric_export::Role::AnalyticalReader, &settings.identity),
            |configuration, cache, metrics, reports| {
                let own_log = &settings.own_log;
                let DomainMedia { storage, due_keys, session_state: _ } = domain;
                let parent_roots = root_resolver(&settings.logs)?;
                let grants = rtdb_cell_registers::grant_roots::GrantSource::new(
                    settings.registers.directory().shared().clone(), cell.clone(), pool.clone(),
                );
                let roots = rtdb_auth::policy_cache::signer_watch::SignerWatch::with_proof_clock(
                    crate::proof_clock::of(effects.monotonic(), &settings.keeper_time), grants, due_keys,
                );
                let realm = rtdb_domain::names::CellName::try_from(own_log.scope.cell.as_str().to_owned())?;
                let pool_name = rtdb_domain::names::PoolName::try_from(pool.as_str().to_owned())?;
                let incidents = crate::resources::reclaim_incidents(metrics)?;
                rtdb_cell::damaged_receipts::tell(incidents.as_ref(), &settings.damaged_receipts);
                let opener = analytical_reader_opener(
                    &storage_configuration, storage, &analytical_memory, cache, &effects,
                    PoolSeat { registers: &settings.registers, pool: &pool, node: &node_id, cell: cell.clone(), log: own_log, write_fence: Some(settings.write_fence.clone()) },
                    parent_roots,
                    Arc::clone(&incidents),
                    &settings.runtime,
                )?;
                let opener = opener.with_reports(reports);
                let cache_bytes = opener.settings().cache_bytes;
                let seal_history = rtdb_cell::seal_history::StoredSealHistory::new(
                    opener.buffers().object_store().clone(), opener.domain_name().into(),
                );
                let views = rtdb_cell::cut_views::CutViews::new(
                    pool.clone(),
                    own_log.clone(),
                    settings.registers.control_records(),
                    opener.clone(),
                    settings.claims.keeper(),
                    Arc::clone(&analytical_memory),
                    step::view_cache_bytes(cache_bytes),
                    settings.agent.admission.max_open,
                );
                let _ = adapter.views.set(views.clone());
                let stateless_analytical: Arc<dyn rtdb_session::StatelessAnalyticalPort> =
                    Arc::new(PoolStatelessAnalyticalPort {
                        cell: realm.clone(),
                        pool: pool_name,
                        views: views.clone(),
                        reads: Arc::clone(&pool_reads),
                        monotonic: Arc::clone(effects.monotonic()),
                        wall: Arc::clone(effects.wall()),
                    });
                let heads = NodeHeads::new(settings.access, settings.runtime.frame_facts(), CellHeadsCollaborators {
                    pool_watch: Some(PoolWatch::new(
                        pool.to_string(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), own_log.log.clone(), roots.freshness(),
                    )),
                    seal_history: Some(seal_history),
                    incidents: Some(incidents),
                    ..Default::default()
                });
                configuration.adapter_heads = Some(Arc::clone(&heads));
                configuration.cell_trust = Some(crate::config::CellTrust { realm, roots: heads.clone() });
                let placed = HostedOptions {
                    pool_data: Some(rtdb_adapter_services::data::service::PoolData {
                        ingress: adapter.clone(), heads: Arc::clone(&heads),
                    }),
                    key_homes,
                    stateless_analytical: Some(stateless_analytical),
                    ..Default::default()
                };
                Ok((placed, (heads, views, roots)))
            },
        )).await?;
    // The reader admits reads through `PoolReads` but follows no database: its reads open a cut view per read.
    let _ = adapter.reads.set(rtdb_cell::pool_reads::PoolReads::new(rtdb_cell::pool_reads::PoolReadsParts {
        cell,
        records: settings.registers.control_records(),
        views,
        max_followed: 1,
    }));
    let grpc = server.grpc().map(|handle| Arc::new(PoolGrpc(handle.clone())));
    let peer = settings.network.bind(settings.peer.into()).await?;
    let peer_address = peer.local_addr();
    let client = if grpc.is_some() {
        let client_bind = match peer_address.as_memory() {
            Some(name) => NetAddress::memory(format!("{name}-client")),
            None => settings.client.into(),
        };
        Some(settings.network.bind(client_bind).await?)
    } else {
        None
    };
    let local = match &settings.local {
        Some(local) => Some(crate::local_listener::bind(local, &server, &settings.network, &storage_configuration, effects.monotonic()).await?),
        None => None,
    };
    let advertised_addr = match &client {
        Some(client) => advertised(&client.local_addr(), settings.advertise_host.as_deref())?,
        None => advertised(&peer_address, settings.advertise_host.as_deref())?,
    };
    let cache = match server.disk_cache() {
        Some(cache) => Some(cache.lifetime(effects.entropy().as_ref())?.as_uuid().hyphenated().to_string()),
        _ => None,
    };
    let Supervision { mut driver, commands, lifecycle: host_lifecycle } = supervision;
    driver.register_probe(&server)?;
    let cancellation = driver.cancellation();
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move { roots.follow(cancellation).await; Ok(()) });
    }
    {
        let routes = heads.route_view_follower();
        let clock = Arc::clone(effects.monotonic());
        let cancellation = cancellation.clone();
        driver.spawn(async move { routes.run(clock, cancellation).await; Ok(()) });
    }
    driver.watch(server_driver.export());
    driver.spawn(server_driver.run());
    let client_addr = client.as_ref().map(|client| client.local_addr());
    if let Some(client) = client {
        let front = Arc::new(Front {
            pool: pool.as_str().to_owned(),
            tls: settings.client_tls,
            pgwire: None,
            grpc: grpc.map(|grpc| grpc as Arc<dyn GrpcIngress>),
        });
        let accepts = driver.count_accepts(&server, "client")?;
        driver.spawn(rtdb_cell_ingress::front::serve(client, accepts, front, effects.monotonic().clone(), cancellation.clone()));
    }
    {
        let addresses = Addresses {
            operator: None,
            peer: Some(peer_address),
            client: client_addr,
            local_pgwire: local.as_ref().and_then(|local| local.pgwire_address()),
            local_grpc: local.as_ref().and_then(|local| local.grpc_address()),
            node: Some(node_id.as_str().to_owned()),
            ..Addresses::default()
        };
        let registers = settings.registers.clone();
        let pool = pool.clone();
        let node = node_id.clone();
        let monotonic = Arc::clone(effects.monotonic());
        let expected_addr = advertised_addr.clone();
        driver.ready_with(Box::pin(async move {
            loop {
                let record = registers.control_records().read_member(&pool, &node).await?.map(|tagged| tagged.value);
                if record.is_some_and(|record| step::member_stands(record.addr() == expected_addr, record.draining())) {
                    return Ok(addresses);
                }
                monotonic.sleep(MEMBERSHIP_POLL).await;
            }
        }));
    }
    if let Some(local) = local {
        for accept in local.serve(Arc::clone(server.node().memory()), cancellation.clone()) {
            driver.spawn(accept);
        }
    }
    let member = Arc::new(rtdb_cell_membership::membership::agent::MembershipAgent::new(
        effects.entropy().as_ref(),
        Arc::clone(effects.monotonic()),
        Arc::clone(effects.wall()),
        pool.clone(),
        node_id,
        settings.agent.zone,
        rtdb_cell_registers::records::MemberRole::AnalyticalReader {
            addr: advertised_addr,
            cache,
            schemas: settings.runtime.schemas()?.advertised(),
            draining: false,
        },
        settings.identity.role(),
        rtdb_cell_membership::membership::agent::MembershipConfig::new(
            settings.agent.member_ttl,
            Duration::from_secs(5),
        )?,
        settings.registers.control_records(),
        Arc::new(rtdb_cell_membership::membership::agent::StatelessDrain),
    )?.with_opened(opened));
    {
        let member = Arc::clone(&member);
        driver.drain_with(settings.drain_within, Box::pin(async move {
            member.set_draining(true);
            let _ = member.renew_once().await;
        }));
    }
    {
        let (entering, cancellation) = (Arc::clone(&member), cancellation.clone());
        driver.enter_with(async move { entering.enter(&cancellation).await });
    }
    {
        let cancellation = cancellation.clone();
        driver.spawn(member.run(cancellation));
    }
    let accepts = driver.count_accepts(&server, "peer")?;
    driver.spawn(rtdb_cell::peer::serve(
        peer, accepts, effects.monotonic().clone(), settings.identity, Arc::clone(effects.wall()),
        Arc::new(rtdb_cell::peer::node::AnalyticalReaderHandler), cancellation,
    ));
    {
        let server = server.clone();
        driver.stop_with(move || server.shutdown());
    }
    let handle = HostHandle::new_stateless_analytical(commands, host_lifecycle, server, pool);
    Ok((handle, driver))
}

#[allow(clippy::unwrap_used, reason = "The compiler evaluates it, so a zero does not build.")]
const DEFAULT_FOLLOWER_READ_TARGET: std::num::NonZeroU32 = std::num::NonZeroU32::new(200).unwrap();

/// How often a starting node reads its member record until it names the node's peer address.
const MEMBERSHIP_POLL: Duration = Duration::from_millis(100);

/// The edge runs one client listener and one cell membership subscription.
#[cfg(feature = "servers")]
pub(crate) async fn start_ingress(sections: IngressSections, providers: IngressProviders, supervision: Supervision) -> Result<(HostHandle, HostDriver)> {
    let IngressSections { cell, listen, options } = sections;
    let IngressProviders { effects, identity, certification, clients, registers: store, network } = providers;
    if identity.scope().cell.as_str() != cell.as_str() {
        return Err(Anomaly::from_code(rtdb_cell_registers::errors::CERTIFICATE_ROLE, "The edge needs the identity of this cell's ingress"));
    }
    let tls = identity.ingress_listener_config(&clients)?;
    let wall = Arc::clone(effects.wall());
    let registers = rtdb_cell_registers::registers::Registers::new(store);
    let membership_client = MembershipClient::new(network.clone(), identity.certified().subject(), identity.trust().clone(), &wall)?;
    let router = Arc::new(MembershipRouter::new(registers.clone(), cell, options.route_ttl, None, Arc::clone(&wall)));
    let membership = Arc::clone(router.membership());
    let dialer = rtdb_cell::peer::Dialer::new(network.clone(), identity, options.node_within, wall.clone())?;
    let reader_entropy = effects.entropy().clone();
    let ingress = rtdb_adapter_services::ingress::RoutedIngress::new(router.clone(), dialer, clients, effects, options.k);
    let Supervision { mut driver, commands, lifecycle } = supervision;
    let cancellation = driver.cancellation();
    driver.hold(certification);
    driver.also_within(options.shutdown_grace);
    use crate::spec::IngressTopology;
    use crate::reactors::{Reactors, quota};
    let bound = match options.topology {
        IngressTopology::Shared => {
            let splice = Splice::new(network.clone(), router, options)?;
            let listener = network.bind(listen.into()).await?;
            let bound = listener.local_addr();
            driver.spawn(rtdb_cell_ingress::ingress::serve(listener, splice, tls, move |stream| ingress.clone().serve(stream), cancellation.clone()));
            bound
        }
        IngressTopology::ThreadPerCore(count) => {
            let workers = Reactors::bind(listen, count, move |index, address, stop| {
                let mut limits = options.clone();
                limits.maximum_connections = quota(options.maximum_connections, count, index)?;
                limits.maximum_connections_per_pool = quota(options.maximum_connections_per_pool, count, index)?;
                let splice = Splice::new(network.clone(), router.clone(), limits)?;
                let listener = network.bind_reuse_port(address)?;
                let bound = listener.local_addr().as_tcp().ok_or_else(|| Anomaly::from_code(
                    rtdb_domain::errors::ADDRESS_KIND, "Dedicated reactors require TCP"))?;
                let ingress = ingress.for_worker();
                Ok((bound, rtdb_cell_ingress::ingress::serve(listener, splice, tls.clone(),
                    move |stream| ingress.clone().serve(stream), stop)))
            }).await?;
            let bound = NetAddress::Tcp(workers.address);
            driver.spawn(workers.run(cancellation.clone().cancelled_owned()));
            bound
        }
    };
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            rtdb_cell_membership::membership::run_cell(&membership, &registers, &membership_client, wall.as_ref(), reader_entropy.as_ref(), cancellation).await
        });
    }
    driver.ready_with(Box::pin(async move {
        Ok(Addresses { listen: Some(bound), ..Addresses::default() })
    }));
    Ok((HostHandle::new(commands, lifecycle, None), driver))
}


/// What one process brings to its zone's peer cache.
pub(crate) struct PeerCache<'a> {
    pub(crate) network: Arc<dyn Network>,
    pub(crate) wall: Arc<dyn bijection_effects::WallClock>,
    pub(crate) identity: &'a NodeIdentity,
    pub(crate) registers: DueStore,
    pub(crate) membership: Option<Arc<rtdb_cell_membership::membership::Membership>>,
    pub(crate) zone: String,
    pub(crate) settings: &'a PeerCacheSettings,
    pub(crate) cache: Arc<DiskCache>,
    /// The cache's lifetime, from [`DiskCache::lifetime`].
    pub(crate) lifetime: rtdb_domain::names::NodeId,
    pub(crate) memory: &'a Arc<MemoryBudget>,
}

/// Joins the zone's peer cache unless `peerCache.enabled` is false: `cache` asks the zone's peers before its provider,
/// and the returned route serves them on the member's peer listener under the `rtdb-cache/1` ALPN. The roster selects
/// processes in its zone; a member that returns a route advertises `serves_cache`.
pub(crate) fn join(peer: PeerCache<'_>, cancellation: CancellationToken, driver: &mut HostDriver) -> Result<Option<MemberRoute>> {
    if !peer.settings.enabled { return Ok(None); }
    let pool = rtdb_cell::peer::own_pool(&peer.identity.scope())?;
    let endpoint = network_caps::bind(CachePeer(peer.settings.timeout), &peer.network, &MemberContext {
        identity: peer.identity.clone(), wall: Arc::clone(&peer.wall),
    })?;
    let membership = if let Some(membership) = peer.membership {
        membership
    } else {
        let membership = Arc::new(Membership::default());
        let reader = Arc::clone(&membership);
        let registers = peer.registers;
        let pool = pool.clone();
        let client = MembershipClient::new(peer.network.clone(), peer.identity.certified().subject(), peer.identity.trust().clone(), &peer.wall)?;
        let id = peer.identity.node().to_string();
        let wall = Arc::clone(&peer.wall);
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            rtdb_cell_membership::membership::run_pool(&reader, registers.directory(), &client, &pool, &id, wall.as_ref(), cancellation).await;
            Ok(())
        });
        membership
    };
    let peers = zone_peers::RosterPeers::new(
        membership, rtdb_cell::peer::own_cell(&peer.identity.scope()), pool, peer.zone, Arc::clone(&peer.wall),
    );
    rtdb_read_tiers::peer_server::attach_peer_cache(
        endpoint.dialer, peer.settings.timeout, &peer.cache, peer.lifetime, peers.clone(), peer.memory,
    )?;
    Ok(Some(rtdb_read_tiers::peer_server::peer_cache_route(endpoint.acceptor, peer.cache, peers)))
}

#[cfg(all(test, feature = "flight-sql"))]
mod tests {
    use super::*;
    use crate::assemble::assemble;
    use crate::memory::MemoryMedia;
    use crate::spec::{NodeSections, ProcessSpec, Role};
    use rtdb_database::serving::ServingRole;
    use rtdb_wire::analytical::AnalyticalSettings;

    fn node_spec_from_yaml(media: &MemoryMedia, cache: &std::path::Path, yaml: &str) -> ProcessSpec {
        let configuration = NodeConfiguration::from_engine(crate::config::yaml::parse_yaml(yaml).unwrap(), std::time::UNIX_EPOCH).unwrap();
        let allocation_limit_bytes = 256 << 20;
        let memory = configuration.execution_memory(allocation_limit_bytes).unwrap();
        ProcessSpec {
            probe: None,
            role: Role::Node(NodeSections {
                configuration,
                allocation_limit_bytes,
                memory,
                limits: media.limits(),
                peer: "127.0.0.1:0".parse().unwrap(),
                client: "127.0.0.1:0".parse().unwrap(),
                local: None,
                advertise_host: None,
                cache_dir: cache.to_owned(),
                local_compaction: true,
                drain_within: Duration::from_secs(5),
                agent: rtdb_cell::agent::AgentOptions::default(),
                history_policy: rtdb_cell_registers::records::HistoryPolicy::default(),
                pool_class: None,
                max_nodes: None,
                follower_read_target: None,
            }),
        }
    }

    #[tokio::test]
    async fn stateless_analytical_node_starts_without_writer_tenure_and_coordinator_syncs_directory() {
        let media = MemoryMedia::new(rtdb_effects::system::effects()).unwrap();
        let (control_handle, control_driver) =
            assemble(media.embedded_control_spec(), media.control_providers().await.unwrap()).await.unwrap();
        let control_task = tokio::spawn(control_driver.run());
        let mut control_life = control_handle.lifecycle();
        let _ = tokio::time::timeout(Duration::from_secs(10), control_life.serving()).await.unwrap().unwrap();

        let coord_cache = tempfile::tempdir().unwrap();
        let reader_cache = tempfile::tempdir().unwrap();

        let coord_spec = node_spec_from_yaml(
            &media,
            coord_cache.path(),
            "compactor: {threads: 0}\nauthn: !SingleRootUser {insecureLocal: true}\nanalytical: {mode: read_write, parallelSlices: 2}",
        );
        let coord_providers = media.providers("analytics").await.unwrap();
        let (coord_handle, coord_driver) = assemble(coord_spec, coord_providers).await.unwrap();
        let coord_task = tokio::spawn(coord_driver.run());
        let mut coord_life = coord_handle.lifecycle();
        let _ = tokio::time::timeout(Duration::from_secs(10), coord_life.serving()).await.unwrap().unwrap();
        assert!(coord_handle.has_writer_agent());
        let coord_server = coord_handle.server().expect("coordinator server handle");
        assert_eq!(coord_server.node().serving_role(), ServingRole::ReadWrite);
        assert!(coord_server.analytical_directory().is_some());

        let reader_yaml =
            "authn: !SingleRootUser {insecureLocal: true}\nanalytical: {mode: stateless_reader, analyticalMemoryBytes: 33554432}";
        let reader_spec = node_spec_from_yaml(&media, reader_cache.path(), reader_yaml);
        let as_member = node_spec_from_yaml(&media, reader_cache.path(), reader_yaml);
        assert_eq!(
            assemble(as_member, media.providers("analytics").await.unwrap()).await.err().map(|error| error.code),
            Some(rtdb_cell_registers::errors::CERTIFICATE_ROLE),
            "a member certificate cannot start a stateless analytical node",
        );
        let reader_providers = media.analytical_providers("analytics").await.unwrap();
        let (reader_handle, reader_driver) = assemble(reader_spec, reader_providers).await.unwrap();
        let reader_task = tokio::spawn(reader_driver.run());
        let mut reader_life = reader_handle.lifecycle();
        let _ = tokio::time::timeout(Duration::from_secs(10), reader_life.serving()).await.unwrap().unwrap();

        assert!(!reader_handle.has_writer_agent(), "stateless reader starts no writer tenure agent");
        let reader_server = reader_handle.server().expect("stateless reader server handle");
        assert_eq!(reader_server.node().serving_role(), ServingRole::StatelessAnalytical);
        assert!(reader_server.node().stateless_analytical().is_some());
        let reader_transport = reader_server.flight_transport().expect("stateless reader Flight SQL transport");
        assert_eq!(
            reader_transport.analytical,
            AnalyticalSettings::StatelessReader { analytical_memory_bytes: 33_554_432 },
        );
        let attach_err = reader_handle
            .attach("analytics_db")
            .await
            .err()
            .expect("stateless analytical node must refuse attach");
        assert_eq!(attach_err.code, crate::errors::ATTACH_ROLE);

        let directory = coord_server.analytical_directory().expect("coordinator AnalyticalReaderDirectory");
        let mut watch = directory.watch();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if watch.borrow().endpoints.iter().any(|endpoint| endpoint.is_eligible()) {
                    return;
                }
                if watch.changed().await.is_err() {
                    panic!("analytical directory watch closed before discovering stateless reader");
                }
            }
        }).await.unwrap();
        let live_endpoints = crate::runtime::resolved_analytical_endpoints(&[], Some(directory));
        assert!(!live_endpoints.is_empty());
        let router = coord_server.analytical_router().expect("coordinator live AnalyticalEndpointRouter");
        assert!(router.eligible_count() >= 1);
        assert!(!router.assign_slice_uris(rtdb_storage_encoding::coord::DatabaseId([1; 16]), 2).is_empty());

        reader_handle.shutdown();
        coord_handle.shutdown();
        control_handle.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(10), reader_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(10), coord_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(10), control_task).await;
    }
}
