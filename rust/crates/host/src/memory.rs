//! Memory media (Pass O §2, §3.2): one cell's shared in-memory port media and the effects they run on, from which each
//! process of the cell takes its own [`Providers`].
//!
//! Sharing is passing the same `MemoryMedia`, so a process over private media while its peers share is not expressible
//! through it. The effects given to [`MemoryMedia::new`] are the one time source of the keeper set and the certificate
//! authority. `MemoryMedia` takes no fault plan and names no decorator; `rtdb-deploy` never builds one.

use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use logkeeper_contract::{CellId, NodeId as KeeperNodeId};
use rtdb_blob::{RegisterSpace, StorageRoot, memory::MemoryBlobStore};
use rtdb_effects::Effects;
use rtdb_identity::{CONTROL_POOL, ClientDomain, NodeIdentity, NodeSubject, PoolAddress, PoolRole, Policy, Renewal};
use rtdb_identity::local::LocalAuthority;
use rtdb_keys::memory::LocalKeyService;
use rtdb_log::CellLimits;
use rtdb_identity::UrnSubjectCodec;
use rtdb_log::memory::{KeeperPorts, KeeperSet};
use rtdb_net::{MemoryNetwork, Network};
use rtdb_keys::StorageDomain;
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::CertificateDer;

use crate::providers::{
    Certification, ControlProviders, FollowerProviders, DomainMedia, IngressProviders, Keys, NodeProviders, OpenedObjects,
    Providers, StorageMedia, WorkerProviders,
};
use crate::resources::KeyHomeMedia;
use crate::spec::{ControlSections, NodeSections, ProcessSpec, Role};

/// The cell every process over memory media belongs to.
pub const MEMORY_CELL: &str = "memory";

/// The storage domain of memory media.
const MEMORY_DOMAIN: &str = "memory";

/// The keepers of memory media, spread round-robin across [`ZONES`] zones.
const KEEPERS: usize = 6;
const ZONES: usize = 3;

/// The log limits memory media's keepers run under; a process over them takes these as its `CellLimits`.
const LIMITS: CellLimits = CellLimits::from_quiet_ms(1000, 1 << 30, 1 << 20);

/// How long a certificate the memory authority issues stays valid; each process renews at a third of it.
const CERTIFICATE_LIFETIME: Duration = Duration::from_secs(60 * 60);

/// How memory media's keepers run, which also decides how its certificate authority draws its key.
#[derive(Clone, Copy)]
enum Keepers {
    /// Logkeeper's production keeper store over temporary media; the authority draws from the OS.
    OnDisk,
    /// Virtual-clock keepers over `SimKeeperStore`; the authority's key is drawn from the media's seeded entropy.
    #[cfg(any(test, feature = "sim"))]
    Simulated,
}

/// One cell's shared memory media: the register space, the storage domain's object store, the in-process keeper set,
/// the shared memory network, the certificate authority every node identity chains to, and the domain's key
/// service and key home.
pub struct MemoryMedia {
    effects: Effects,
    registers: RegisterSpace,
    heads: Arc<keyhome::MemoryKeyBucket>,
    objects: Arc<MemoryBlobStore>,
    keepers: KeeperSet,
    ports: KeeperPorts,
    network: Arc<MemoryNetwork>,
    authority: Arc<LocalAuthority>,
    keys: LocalKeyService,
    key_home: KeyHomeMedia,
    #[cfg(feature = "sim")]
    recovery: Arc<crate::logkeeper_logs::RecoveryKeyBucket>,
    #[cfg(feature = "sim")]
    primary: Arc<crate::logkeeper_logs::RecoveryKeyBucket>,
}

impl MemoryMedia {
    /// Fresh media on `effects`, every keeper started at `Skew::NONE`.
    pub fn new(effects: Effects) -> Result<Self> {
        Self::with_clock_bounds(effects, logkeeper_contract::ClockBounds::DEFAULT)
    }

    /// Fresh media on `effects` with explicit X-7 [`logkeeper_contract::ClockBounds`] on the in-process keepers.
    pub fn with_clock_bounds(effects: Effects, clock_bounds: logkeeper_contract::ClockBounds) -> Result<Self> {
        Self::open_with_keepers(effects, clock_bounds, Keepers::OnDisk)
    }

    #[cfg(any(test, feature = "sim"))]
    /// Fresh media on `effects` backed by pure virtual-clock, zero-thread, single-task deterministic
    /// in-process keepers (for paused-clock deterministic simulation).
    pub fn simulated(effects: Effects, clock_bounds: logkeeper_contract::ClockBounds) -> Result<Self> {
        Self::open_with_keepers(effects, clock_bounds, Keepers::Simulated)
    }

    fn open_with_keepers(effects: Effects, clock_bounds: logkeeper_contract::ClockBounds, keepers: Keepers) -> Result<Self> {
        let cell = CellId::new(MEMORY_CELL).ok_or_else(|| Anomaly::from_code(crate::errors::MEMORY_MEDIA, "The memory cell is not a cell name"))?;
        let (set, ports) = match keepers {
            Keepers::OnDisk => {
                rtdb_log::memory::in_process_with_clock_bounds(cell, KEEPERS, ZONES, LIMITS.quiet_ms(), clock_bounds, &effects)?
            }
            #[cfg(any(test, feature = "sim"))]
            Keepers::Simulated => {
                rtdb_log::memory::in_process_simulated(cell, KEEPERS, ZONES, LIMITS.quiet_ms(), clock_bounds, &effects)?
            }
        };
        let network = Arc::new(MemoryNetwork::new(Arc::clone(effects.monotonic())));
        // Every node of pool `p` presents its own identity to clients as `p.memory.localhost`.
        let authority = match keepers {
            #[cfg(any(test, feature = "sim"))]
            Keepers::Simulated => {
                let mut ca_seed = [0u8; 32];
                effects.entropy().fill_bytes(&mut ca_seed).map_err(rtdb_effects::entropy_failed)?;
                LocalAuthority::serving_with_seed(
                    Arc::clone(effects.wall()), CERTIFICATE_LIFETIME, UrnSubjectCodec::logkeeper(), ClientDomain::new(format!("{MEMORY_CELL}.localhost"))?, &ca_seed,
                )?
            }
            Keepers::OnDisk => LocalAuthority::serving(
                Arc::clone(effects.wall()), CERTIFICATE_LIFETIME, UrnSubjectCodec::logkeeper(), ClientDomain::new(format!("{MEMORY_CELL}.localhost"))?,
            )?,
        };
        let mut kms_key = [0; 32];
        effects.entropy().fill_bytes(&mut kms_key).map_err(rtdb_effects::entropy_failed)?;
        #[cfg(feature = "sim")]
        let recovery = Arc::new(crate::logkeeper_logs::RecoveryKeyBucket {
            inner: keyhome::MemoryKeyBucket::new("secondary"), faults: Default::default(),
        });
        #[cfg(feature = "sim")]
        let primary = Arc::new(crate::logkeeper_logs::RecoveryKeyBucket {
            inner: keyhome::MemoryKeyBucket::new("primary"), faults: Default::default(),
        });
        let key_home = KeyHomeMedia::new(
            StorageDomain::new(MEMORY_DOMAIN)?,
            #[cfg(feature = "sim")]
            primary.clone(),
            #[cfg(not(feature = "sim"))]
            Arc::new(keyhome::MemoryKeyBucket::new("primary")),
            #[cfg(feature = "sim")]
            recovery.clone(),
            #[cfg(not(feature = "sim"))]
            Arc::new(keyhome::MemoryKeyBucket::new("secondary")),
            Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new(kms_key), effects.entropy().clone())),
            &effects,
        );
        let (registers, _) = MemoryBlobStore::new(format!("{MEMORY_CELL}-registers")).open_with_retirement(&StorageRoot::root())?;
        Ok(Self {
            keys: LocalKeyService::new(effects.entropy().clone()),
            effects,
            registers: registers.registers,
            heads: Arc::new(keyhome::MemoryKeyBucket::new("logkeeper")),
            objects: MemoryBlobStore::new(MEMORY_CELL),
            keepers: set,
            ports,
            network,
            authority,
            key_home,
            #[cfg(feature = "sim")]
            recovery,
            #[cfg(feature = "sim")]
            primary,
        })
    }

    /// The log limits the keepers run under, which every process over these media takes as its `CellLimits`.
    pub fn limits(&self) -> CellLimits {
        LIMITS
    }

    /// Settings for the Control process that commissions databases in an ephemeral cell.
    pub fn embedded_control_spec(&self) -> ProcessSpec {
        ProcessSpec {
            probe: None,
            role: Role::Control(ControlSections {
                peer: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), operator: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                advertise_host: None,
                home_account: None,
                assignment_root: None,
                genesis_databases: Vec::new(),
                clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
                legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
            }),
        }
    }

    /// Settings for the single node of an ephemeral embedded cell.
    pub fn embedded_node_spec(
        &self, cache_dir: &Path, allocation_limit_bytes: usize, now: SystemTime,
    ) -> Result<ProcessSpec> {
        let mut configuration = crate::config::NodeConfiguration::from_engine(
            crate::config::yaml::parse_yaml("compactor: {threads: 0}")?,
            now,
        )?;
        // The embedding reaches its node in-process, so the node runs no client service and binds no client front.
        configuration.pgwire = None;
        configuration.grpc = None;
        configuration.auth = rtdb_auth::AuthConfig::InsecureLocalRoot;
        let memory = configuration.execution_memory(allocation_limit_bytes)?;
        let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        Ok(ProcessSpec {
            probe: None,
            role: Role::Node(NodeSections {
                configuration,
                allocation_limit_bytes,
                memory,
                limits: self.limits(),
                scale: rtdb_log::keeper::Scale::default(),
                peer: loopback,
                client: loopback,
                local: None,
                advertise_host: None,
                cache_dir: cache_dir.to_owned(),
                local_compaction: true,
                drain_within: crate::process::DRAIN_WITHIN,
                agent: rtdb_cell::agent::AgentOptions::default(),
                history_policy: rtdb_cell_records::records::HistoryPolicy::default(),
                pool_class: None,
                max_nodes: None,
                follower_read_target: None,
            }),
        })
    }

    /// The keeper set's lifecycle handle; it yields no port.
    pub fn keepers(&self) -> &KeeperSet {
        &self.keepers
    }

    /// The shared in-memory network switchboard of this cell.
    pub fn network(&self) -> Arc<MemoryNetwork> {
        Arc::clone(&self.network)
    }

    /// The root every node identity chains to, for clients to trust: a node of pool `p` presents its own identity to
    /// clients, naming `p.memory.localhost`.
    pub fn client_root(&self) -> &CertificateDer<'static> {
        self.authority.root()
    }

    /// Issues and spawns renewal for a fresh identity in `pool`: a member's, a read follower's or an analytical reader's.
    async fn issue_identity(&self, pool: &str, role: PoolRole) -> Result<(NodeIdentity, Certification)> {
        let mut node = [0; 16];
        self.effects.entropy().fill_bytes(&mut node).map_err(rtdb_effects::entropy_failed)?;
        let node = rtdb_domain::names::NodeId::new(uuid::Builder::from_random_bytes(node).into_uuid())?;
        let scope = PoolAddress::new(MEMORY_CELL, pool)?;
        let subject = NodeSubject::of_role(node, scope, role)?;
        let wall = Arc::clone(self.effects.wall());
        let now = wall.now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH);
        let identity = NodeIdentity::obtain(&self.authority.caller(subject.clone()), self.authority.trust(), now).await?;
        let renewal = Renewal::spawn(
            identity.clone(), Arc::new(self.authority.caller(subject)), Policy::default(), wall, Arc::clone(self.effects.monotonic()),
        );
        Ok((identity, Certification::Renewed(renewal)))
    }

    async fn registered_log_pool(&self, name: &str) -> Result<logkeeper_contract::PoolId> {
        let pool = rtdb_cell_records::pool_name::data_pool(name)?;
        let records = rtdb_cell_records::records::ControlRecords::new(self.registers.clone());
        records.bind_pool_domain(&pool, &rtdb_store::register::Domain::new(self.key_home.domain().as_str())).await?;
        records.log_pool(&pool).await
    }

    /// The port handles of one node of `pool`: a fresh node identity issued and renewed by the memory authority, the
    /// shared registers, a keeper boundary presenting that identity's key, and the shared storage domain, whose key
    /// service the node opens with its own retirement.
    pub async fn providers(&self, pool: &str) -> Result<Providers> {
        self.node_providers(pool, PoolRole::Member).await
    }

    /// The port handles of one stateless analytical reader node of `pool`: as [`Self::providers`], under a fresh
    /// identity certified as an analytical reader, which starts only a stateless analytical node.
    pub async fn analytical_providers(&self, pool: &str) -> Result<Providers> {
        self.node_providers(pool, PoolRole::AnalyticalReader).await
    }

    async fn node_providers(&self, pool: &str, role: PoolRole) -> Result<Providers> {
        let (identity, certification) = self.issue_identity(pool, role).await?;
        let keeper_pool = self.registered_log_pool(pool).await?;
        let log = self.ports.boundary(identity.key().digest(), KeeperNodeId(identity.node().as_uuid().as_u128()),
            keeper_pool);
        let scope = identity.scope();
        let root = StorageRoot::parse(&format!("data/{MEMORY_DOMAIN}"))?;
        let (opened, retirement) = self.objects.open_with_retirement(&root)?;
        let domain = DomainMedia {
            storage: StorageMedia {
                domain: self.key_home.domain().clone(),
                objects: OpenedObjects { opened, retirement: Some(Arc::new(retirement)) },
                recovery_history: None,
                keys: Keys::Retiring(self.keys.clone().with_retirement().1),
                key_home: self.key_home.home().await?,
                keyrings: self.key_home.keyrings(&scope).await?,
            },
            due_keys: self.key_home.due_signing_keys(scope.cell.as_str(), scope.pool.as_str())?,
            session_state: self.key_home.session_state_keys(scope.cell.as_str(), scope.pool.as_str())?,
        };
        Ok(Providers::Node(NodeProviders {
            effects: self.effects.clone(),
            cloudwatch: None,
            identity,
            certification,
            registers: self.registers.clone(),
            heads: self.heads.clone(),
            log,
            keeper_verifier: self.ports.verifier(),
            segment_keys: self.key_home.segment_keys().await?,
            domain,
            region_recovery: None,
            network: Arc::clone(&self.network) as Arc<dyn Network>,
        }))
    }

    /// The port handles of one compaction worker of `pool`: a fresh worker identity, the shared registers, and the
    /// shared storage domain with a shared key service (no retirement).
    pub async fn worker_providers(&self, pool: &str) -> Result<Providers> {
        let (identity, certification) = self.issue_identity(pool, PoolRole::Member).await?;
        let scope = identity.scope();
        let root = StorageRoot::parse(&format!("data/{MEMORY_DOMAIN}"))?;
        let (opened, _retirement) = self.objects.open_with_retirement(&root)?;
        let storage = StorageMedia {
            domain: self.key_home.domain().clone(),
            objects: OpenedObjects { opened, retirement: None },
            recovery_history: None,
            keys: Keys::Shared(Arc::new(self.keys.clone())),
            key_home: self.key_home.home().await?,
            keyrings: self.key_home.keyrings(&scope).await?,
        };
        Ok(Providers::Worker(WorkerProviders {
            effects: self.effects.clone(),
            identity,
            certification,
            registers: self.registers.clone(),
            storage,
            network: Arc::clone(&self.network) as Arc<dyn Network>,
        }))
    }

    /// The port handles of one read follower of `pool`: a fresh identity certified as a follower, the shared registers,
    /// a keeper boundary presenting that identity's key, and the shared storage domain with a shared key service (no
    /// retirement).
    pub async fn follower_providers(&self, pool: &str) -> Result<Providers> {
        let (identity, certification) = self.issue_identity(pool, PoolRole::Follower).await?;
        let keeper_pool = self.registered_log_pool(pool).await?;
        let log = self.ports.boundary(identity.key().digest(), KeeperNodeId(identity.node().as_uuid().as_u128()),
            keeper_pool);
        let scope = identity.scope();
        let root = StorageRoot::parse(&format!("data/{MEMORY_DOMAIN}"))?;
        let (opened, _retirement) = self.objects.open_with_retirement(&root)?;
        let storage = StorageMedia {
            domain: self.key_home.domain().clone(),
            objects: OpenedObjects { opened, retirement: None },
            recovery_history: None,
            keys: Keys::Shared(Arc::new(self.keys.clone())),
            key_home: self.key_home.home().await?,
            keyrings: self.key_home.keyrings(&scope).await?,
        };
        Ok(Providers::Follower(FollowerProviders {
            effects: self.effects.clone(),
            cloudwatch: None,
            identity,
            certification,
            registers: self.registers.clone(),
            heads: self.heads.clone(),
            log,
            keeper_verifier: self.ports.verifier(),
            segment_keys: self.key_home.segment_keys().await?,
            storage,
            due_keys: self.key_home.due_signing_keys(scope.cell.as_str(), scope.pool.as_str())?,
            session_state: self.key_home.session_state_keys(scope.cell.as_str(), scope.pool.as_str())?,
            network: Arc::clone(&self.network) as Arc<dyn Network>,
        }))
    }

    /// The port handles of the edge, with a freshly issued ingress identity.
    pub async fn ingress_providers(&self, clients: rtdb_identity::ingress::ClientPoolTrust) -> Result<Providers> {
        let (identity, certification) = self.issue_identity(rtdb_identity::INGRESS_POOL, PoolRole::Member).await?;
        Ok(Providers::Ingress(IngressProviders {
            effects: self.effects.clone(),
            identity, certification, clients,
            registers: self.registers.clone(),
            network: Arc::clone(&self.network) as Arc<dyn Network>,
        }))
    }

    /// The port handles of a control process: a fresh control-pool identity and the shared registers.
    pub async fn control_providers(&self) -> Result<Providers> {
        let (identity, certification) = self.issue_identity(CONTROL_POOL, PoolRole::Member).await?;
        Ok(Providers::Control(ControlProviders {
            effects: self.effects.clone(),
            identity,
            certification,
            registers: self.registers.clone(),
            heads: rtdb_log::scoped_head::HeadCensus::new(self.heads.clone()),
            region_recovery: None,
            network: Arc::clone(&self.network) as Arc<dyn Network>,
        }))
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod family_ingress;

#[cfg(test)]
mod tests;

/// An independent reader survives writer replacement. Keep the key and
/// its cache private to KeyHome, exposing only service or exact puncture.
#[cfg(feature = "sim")]
pub struct SimulatedKeyReader {
    keys: Arc<keyhome::SegmentKeys>,
    db: logkeeper_contract::DbRef,
    segment: logkeeper_contract::SegmentId,
}

#[cfg(feature = "sim")]
impl SimulatedKeyReader {
    /// Start a separate lease while the named fixture key is still live.
    pub async fn reopen(&self, media: &MemoryMedia) -> Result<Self> {
        media.lease_orphan(&self.db, self.segment).await
    }

    pub async fn remaining(&self) -> Result<Option<Duration>> {
        match self.keys.leased_segment_key(self.db.pool.name.as_str(), self.db.db.0, self.segment.0).await {
            Ok((_, remaining)) => Ok(Some(remaining)),
            Err(keyhome::Error::Punctured) => Ok(None),
            Err(error) => Err(Anomaly::from_code(crate::errors::KEY_HOME, format!("Lease read: {error:?}"))),
        }
    }
}

#[cfg(feature = "sim")]
impl MemoryMedia {
    pub(crate) async fn lease_orphan(
        &self, db: &logkeeper_contract::DbRef, segment: logkeeper_contract::SegmentId,
    ) -> Result<SimulatedKeyReader> {
        let reader = SimulatedKeyReader { keys: self.key_home.segment_keys().await?, db: db.clone(), segment };
        if !reader.remaining().await?.is_some_and(|left| !left.is_zero() && left <= logkeeper_contract::L_KEY) {
            return Err(Anomaly::from_code(crate::errors::KEY_HOME, "No live lease before primary retirement"));
        }
        Ok(reader)
    }

    /// Keep a consecutive run across raw listing pages. Only newly
    /// created keys enter the fixture, never an installed extent.
    pub(crate) async fn create_orphans(
        &self, db: &logkeeper_contract::DbRef, version: logkeeper_contract::HeadVersion,
    ) -> Result<Vec<logkeeper_contract::SegmentId>> {
        use logkeeper_contract::SegmentKeys as _;
        let mut name = [0; 16];
        self.effects.entropy().fill_bytes(&mut name).map_err(rtdb_effects::entropy_failed)?;
        let keys = self.key_home.segment_keys().await?;
        let mut ids = Vec::new();
        for index in 0..=rtdb_log::MAX_RESIDUAL_ORPHAN_DELETES_PER_PASS {
            name[15] = u8::try_from(index).expect("one follow budget fits in a byte");
            let segment = logkeeper_contract::SegmentId(u128::from_be_bytes(name));
            let mut key = [0; 32];
            self.effects.entropy().fill_bytes(&mut key).map_err(rtdb_effects::entropy_failed)?;
            keys.create(db, segment, version, &keyhome::Key32::new(key)).await
                .map_err(|error| Anomaly::from_code(crate::errors::KEY_HOME, format!("Orphan creation: {error:?}")))?;
            ids.push(segment);
        }
        Ok(ids)
    }

    /// Keep the walked predecessor available across paged live sweeps.
    /// Only conditional writes fail. Reads and all protection checks still run.
    pub fn hold_primary(&self, segment: &logkeeper_contract::SegmentRef) {
        let path = format!("keys/{MEMORY_DOMAIN}/{}", keyhome::seg_path(segment.db().db.0, segment.id.0));
        self.primary.faults.lock().insert(path, Default::default());
    }

    pub fn release_primary(&self, segment: &logkeeper_contract::SegmentRef) -> bool {
        let path = format!("keys/{MEMORY_DOMAIN}/{}", keyhome::seg_path(segment.db().db.0, segment.id.0));
        self.primary.faults.lock().remove(&path).is_some()
    }

    pub(crate) fn block_secondary(&self, db: logkeeper_contract::DbId, segment: logkeeper_contract::SegmentId) {
        let path = format!("keys/{MEMORY_DOMAIN}/{}", keyhome::seg_path(db.0, segment.0));
        self.recovery.faults.lock().insert(path, Default::default());
    }

    /// Restore availability only. A later follow still has to write the tombstone.
    pub fn resume_secondary(&self, db: logkeeper_contract::DbId, segment: logkeeper_contract::SegmentId) -> bool {
        let path = format!("keys/{MEMORY_DOMAIN}/{}", keyhome::seg_path(db.0, segment.0));
        self.recovery.faults.lock().get_mut(&path)
            .is_some_and(|writes| !std::mem::replace(&mut writes.available, true))
    }

    /// Restore the path but lose the first successful conditional response.
    /// The observer receives no tag and the follower must read back the bytes.
    pub fn resume_secondary_losing_reply(
        &self, db: logkeeper_contract::DbId, segment: logkeeper_contract::SegmentId,
    ) -> Option<tokio::sync::oneshot::Receiver<()>> {
        let path = format!("keys/{MEMORY_DOMAIN}/{}", keyhome::seg_path(db.0, segment.0));
        let mut faults = self.recovery.faults.lock();
        let writes = faults.get_mut(&path)?;
        if writes.available { return None; }
        let (send, receive) = tokio::sync::oneshot::channel();
        writes.lose_reply = Some(send);
        writes.available = true;
        Some(receive)
    }

    /// First polls, returned Busy errors and successful conditional writes since the fault was armed.
    pub fn secondary_writes(&self, db: logkeeper_contract::DbId, segment: logkeeper_contract::SegmentId) -> Option<(u64, u64, u64)> {
        let path = format!("keys/{MEMORY_DOMAIN}/{}", keyhome::seg_path(db.0, segment.0));
        self.recovery.faults.lock().get(&path).map(|writes| (writes.polled, writes.busy, writes.stored))
    }
}
