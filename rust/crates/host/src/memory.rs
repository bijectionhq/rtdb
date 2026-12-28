//! Memory media (Pass O §2, §3.2): one cell's shared in-memory port media and the effects they run on, from which each
//! process of the cell takes its own [`Providers`].
//!
//! Sharing is passing the same `MemoryMedia`, so a process over private media while its peers share is not expressible
//! through it. The effects given to [`MemoryMedia::new`] are the time source of the keeper set and the certificate
//! authority. `MemoryMedia` takes no fault plan and names no decorator; `rtdb-deploy` never builds one.

use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use logkeeper_contract::NodeId as KeeperNodeId;
use rtdb_blob::{RegisterSpace, StorageRoot, memory::MemoryBlobStore};
use rtdb_domain::{names::CellName, placement::PoolId};
use rtdb_effects::Effects;
use rtdb_identity::{NodeIdentity, Policy, Renewal};
use rtdb_identity_records::{CONTROL_POOL, ClientDomain, NodeSubject, PoolAddress, PoolRole};
use rtdb_identity::local::LocalAuthority;
use rtdb_keys::{memory::LocalKeyService};
use rtdb_log::CellLimits;
use rtdb_identity::UrnSubjectCodec;
use rtdb_log::memory::{KeeperPorts, KeeperSet};
use rtdb_net::{MemoryNetwork, Network};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::CertificateDer;

use crate::providers::{
    Certification, ControlProviders, FollowerProviders, DomainMedia, IngressProviders, Keys, NodeProviders, OpenedObjects,
    Providers, StorageMedia, WorkerProviders,
};
use crate::resources::{KeyHomeMedia, NodeKeyHome};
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
enum Keepers<'a> {
    /// Logkeeper's production keeper store over temporary media; the authority draws from the OS.
    OnDisk(&'a std::path::Path),
    /// Virtual-clock keepers over `SimKeeperStore`; a fixed simulation CA signs each cluster slot.
    #[cfg(feature = "sim")]
    Simulated,
}

enum Authority {
    Local(Arc<LocalAuthority>),
    #[cfg(feature = "sim")]
    Simulated(simulation::Cluster),
}

impl Authority {
    fn ca(&self) -> &Arc<LocalAuthority> {
        match self {
            Self::Local(ca) => ca,
            #[cfg(feature = "sim")]
            Self::Simulated(cluster) => &cluster.ca,
        }
    }
}

#[cfg(feature = "sim")]
mod simulation {
    use std::sync::{LazyLock, atomic::{AtomicU64, Ordering}};

    use bijection_effects::WallTime;
    use rtdb_effects::manual::FixedWall;
    use rtdb_identity::{Certificate, IdentityPort, NodeKey};

    use super::{
        Arc, CERTIFICATE_LIFETIME, ClientDomain, Effects, LocalAuthority, MEMORY_CELL, NodeIdentity, NodeSubject,
        PoolAddress, PoolRole, Result, StorageDomain, SystemTime, UrnSubjectCodec, local_subject,
    };

    /// Only immutable bootstrap material is shared. Each cell has its own slot counter, renewal
    /// serials and virtual clock, and each process gets a fresh mutable identity.
    pub(super) struct Cluster {
        pub(super) ca: Arc<LocalAuthority>,
        next: AtomicU64,
    }

    struct Slot {
        subject: NodeSubject,
        issued: i64,
        key: NodeKey,
        certificate: Certificate,
    }

    impl Cluster {
        pub(super) fn new(effects: &Effects) -> Result<Self> {
            static ROOT: LazyLock<Result<Arc<LocalAuthority>>> = LazyLock::new(|| {
                LocalAuthority::serving_with_seed(
                    FixedWall::at_micros(0), CERTIFICATE_LIFETIME, UrnSubjectCodec::logkeeper(),
                    ClientDomain::new(format!("{MEMORY_CELL}.localhost"))?, &[0xCA; 32],
                )
            });
            // Reserve the low half for initial certificates. Renewals never consume a bootstrap slot.
            let ca = ROOT.as_ref().map_err(Clone::clone)?.replay_at(effects.wall().clone(), 1 << 63);
            Ok(Self { ca, next: AtomicU64::new(2) })
        }

        pub(super) fn fork_snapshot(&self, effects: &Effects) -> Result<Self> {
            let ca = self.ca.replay_at(effects.wall().clone(), 1 << 63);
            let next = self.next.load(Ordering::Relaxed);
            Ok(Self { ca, next: AtomicU64::new(next) })
        }

        pub(super) async fn issue(&self, scope: PoolAddress, role: PoolRole, domain: &StorageDomain, now: SystemTime) -> Result<(NodeSubject, NodeIdentity)> {
            static SLOTS: parking_lot::Mutex<Vec<Arc<Slot>>> = parking_lot::Mutex::new(Vec::new());
            let serial = self.next.fetch_add(1, Ordering::Relaxed);
            let node = rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(u128::from(serial)))?;
            let subject = local_subject(node, scope, role, domain)?;
            // X.509 validity has second precision. The serial is independent of cache insertion order.
            let micros = WallTime::from_system_time(now).as_micros();
            let issued = micros.div_euclid(1_000_000);
            // Never await another seed's bootstrap. A pause on another runtime can advance the
            // virtual clock. Concurrent cold misses issue identical bytes independently.
            let cached = SLOTS.lock().iter().find(|s| s.subject == subject && s.issued == issued).cloned();
            let slot = if let Some(slot) = cached {
                slot
            } else {
                let mut seed = [0x51; 32];
                seed[..8].copy_from_slice(&serial.to_be_bytes());
                let key = NodeKey::from_ed25519_seed(&seed)?;
                let issuer = self.ca.replay_at(FixedWall::at_micros(micros), serial);
                let certificate = issuer.caller(subject.clone()).obtain(&key).await?;
                let slot = Arc::new(Slot { subject: subject.clone(), issued, key, certificate });
                let mut slots = SLOTS.lock();
                slots.retain(|s| s.subject != subject);
                slots.push(slot.clone());
                slot
            };
            let identity = NodeIdentity::new(slot.key.clone(), slot.certificate.clone(), self.ca.trust(), now)?;
            Ok((subject, identity))
        }
    }
}

/// Whom the local authority certifies. As the issuer of a deployment does, it names the storage domain in every certificate of
/// a data pool: members of one pool take each other only under one domain.
fn local_subject(node: rtdb_domain::names::NodeId, scope: PoolAddress, role: PoolRole, domain: &StorageDomain) -> Result<NodeSubject> {
    let of_data = scope.is_data();
    let subject = NodeSubject::of_role(node, scope, role)?;
    if !of_data { return Ok(subject); }
    subject.with_domain(rtdb_domain::names::DomainName::try_from(domain.as_str().to_owned())?)
}

/// One cell's shared memory media: the register space, the storage domain's object store, the in-process keeper set,
/// the shared memory network, the certificate authority every node identity chains to, and the domain's key
/// service and key home.
pub struct MemoryMedia {
    effects: Effects,
    registers: RegisterSpace,
    #[cfg(feature = "sim")]
    registers_store: Arc<MemoryBlobStore>,
    heads: Arc<dyn bijection_object_store::Bucket>,
    objects: Arc<MemoryBlobStore>,
    keepers: KeeperSet,
    ports: KeeperPorts,
    network: Arc<MemoryNetwork>,
    authority: Authority,
    keys: LocalKeyService,
    key_home: KeyHomeMedia,
    log_keys: MemoryLogKeys,
    #[cfg(feature = "sim")]
    kms_key: rtdb_keys::DataKey,
    /// RTDB's own two key buckets.
    #[cfg(feature = "sim")]
    key_buckets: [Arc<dyn bijection_object_store::Bucket>; 2],
    /// The log's two key buckets, which the keepers read.
    #[cfg(feature = "sim")]
    recovery: Arc<dyn bijection_object_store::Bucket>,
    #[cfg(feature = "sim")]
    primary: Arc<dyn bijection_object_store::Bucket>,
}

/// In-memory log key-home assembly over the log's two key buckets and KMS.
#[derive(Clone)]
struct MemoryLogKeys {
    domain: StorageDomain,
    primary: Arc<dyn bijection_object_store::Bucket>,
    secondary: Arc<rtdb_cell_custody::second_key_bucket::SecondKeyBucket>,
    kms: Arc<rtdb_keys::custody::DomainKey>,
    effects: Effects,
    keks: Arc<tokio::sync::OnceCell<Arc<rtdb_keys::custody::LogPoolKeks>>>,
}

impl MemoryLogKeys {
    fn new(
        domain: StorageDomain,
        primary: Arc<dyn bijection_object_store::Bucket>,
        secondary: Arc<dyn bijection_object_store::Bucket>,
        kms: Arc<rtdb_keys::custody::DomainKey>,
        effects: &Effects,
    ) -> Self {
        let secondary = Arc::new(rtdb_cell_custody::second_key_bucket::SecondKeyBucket::new(
            secondary, Arc::clone(effects.monotonic()),
        ));
        Self { domain, primary, secondary, kms, effects: effects.clone(), keks: Arc::default() }
    }

    async fn keks(&self) -> Result<&Arc<rtdb_keys::custody::LogPoolKeks>> {
        self.keks.get_or_try_init(|| async {
            let secondary = Arc::clone(&self.secondary) as Arc<dyn bijection_object_store::Bucket>;
            rtdb_keys::custody::LogPoolKeks::open(
                self.domain.as_str(),
                Arc::clone(&self.primary),
                secondary,
                rtdb_keys::custody::SERVING_LOG,
                self.kms.clone(),
                rtdb_keys::keyrings::key_runtime(&self.effects),
            ).await.map(Arc::new)
        }).await
    }

    async fn pool_keks(&self) -> Result<Arc<dyn rtdb_cell_registers::pool_kek::PoolKeks>> {
        Ok(Arc::new(rtdb_cell_custody::pool_kek::key_home::KeyHomePoolKeks(Arc::clone(self.keks().await?))))
    }

    #[allow(dead_code)]
    async fn node_home(&self) -> Result<NodeKeyHome> {
        Ok(NodeKeyHome { repairs: self.keks().await?.repairs(), second: Arc::clone(&self.secondary) })
    }
}

/// RTDB's key home over `own` and that of the log over `log`. No key lies in both, and one KMS key wraps for the two.
fn key_homes(
    own: &[Arc<dyn bijection_object_store::Bucket>; 2], log: [Arc<dyn bijection_object_store::Bucket>; 2], kms_key: &rtdb_keys::DataKey, effects: &Effects,
) -> Result<(KeyHomeMedia, MemoryLogKeys)> {
    let domain = StorageDomain::new(MEMORY_DOMAIN)?;
    let kms = rtdb_keys::memory::memory_kms(kms_key, effects.entropy().clone());
    let unstated = rtdb_keys::keyrings::HomeMedium::Unstated;
    let ([primary, secondary], [log_primary, log_secondary]) = (own.clone(), log);
    Ok((
        KeyHomeMedia::new(domain.clone(), primary, secondary, unstated, kms.clone(), effects),
        MemoryLogKeys::new(domain, log_primary, log_secondary, kms, effects),
    ))
}

impl MemoryMedia {
    /// Fresh media on `effects`, every keeper started at `Skew::NONE`.
    pub fn new(scratch_parent: &std::path::Path, effects: Effects) -> Result<Self> {
        Self::with_clock_bounds(scratch_parent, effects, rtdb_domain::lapse::ClockBounds::DEFAULT)
    }

    /// Fresh media on `effects` with explicit X-7 [`rtdb_domain::lapse::ClockBounds`] on the in-process keepers.
    pub fn with_clock_bounds(scratch_parent: &std::path::Path, effects: Effects, clock_bounds: rtdb_domain::lapse::ClockBounds) -> Result<Self> {
        Self::open_with_keepers(effects, clock_bounds, Keepers::OnDisk(scratch_parent))
    }

    #[cfg(feature = "sim")]
    /// Fresh media on `effects` backed by pure virtual-clock, zero-thread, single-task deterministic
    /// in-process keepers (for paused-clock deterministic simulation).
    pub fn simulated(effects: Effects, clock_bounds: rtdb_domain::lapse::ClockBounds) -> Result<Self> {
        Self::open_with_keepers(effects, clock_bounds, Keepers::Simulated)
    }

    fn open_with_keepers(effects: Effects, clock_bounds: rtdb_domain::lapse::ClockBounds, keepers: Keepers<'_>) -> Result<Self> {
        let cell = CellName::try_from(MEMORY_CELL.to_owned())?;
        let (set, ports) = match keepers {
            Keepers::OnDisk(parent) => {
                rtdb_log::memory::in_process_with_clock_bounds(parent, cell, KEEPERS, ZONES, LIMITS.quiet_ms(), clock_bounds, &effects)?
            }
            #[cfg(feature = "sim")]
            Keepers::Simulated => {
                rtdb_log::memory::in_process_simulated(cell, KEEPERS, ZONES, LIMITS.quiet_ms(), clock_bounds, &effects)?
            }
        };
        let network = Arc::new(MemoryNetwork::new(Arc::clone(effects.monotonic())));
        // Every node of pool `p` presents its own identity to clients as `p.memory.localhost`.
        let authority = match keepers {
            #[cfg(feature = "sim")]
            Keepers::Simulated => Authority::Simulated(simulation::Cluster::new(&effects)?),
            Keepers::OnDisk(_) => Authority::Local(LocalAuthority::serving(effects.entropy().as_ref(),
                Arc::clone(effects.wall()), CERTIFICATE_LIFETIME, UrnSubjectCodec::logkeeper(), ClientDomain::new(format!("{MEMORY_CELL}.localhost"))?,
            )?),
        };
        let kms_key = rtdb_keys::random_key(effects.entropy().as_ref())?;
        let recovery = rtdb_keys::memory::memory_bucket("log-secondary");
        let primary = rtdb_keys::memory::memory_bucket("log-primary");
        set.read_keys(rtdb_log::memory::key_copies(primary.clone(), recovery.clone()));
        let key_buckets = [rtdb_keys::memory::memory_bucket("primary"), rtdb_keys::memory::memory_bucket("secondary")];
        let (key_home, log_keys) = key_homes(&key_buckets, [primary.clone(), recovery.clone()], &kms_key, &effects)?;
        let registers_store = MemoryBlobStore::new(format!("{MEMORY_CELL}-registers"));
        let (registers, _) = registers_store.open_with_retirement(Arc::clone(effects.monotonic()), Arc::clone(effects.entropy()), &StorageRoot::root())?;
        Ok(Self {
            keys: LocalKeyService::new(effects.entropy().clone()),
            effects,
            registers: registers.registers,
            #[cfg(feature = "sim")]
            registers_store,
            heads: rtdb_keys::memory::memory_bucket("logkeeper"),
            objects: MemoryBlobStore::new(MEMORY_CELL),
            keepers: set,
            ports,
            network,
            authority,
            key_home,
            log_keys,
            #[cfg(feature = "sim")]
            kms_key,
            #[cfg(feature = "sim")]
            key_buckets,
            #[cfg(feature = "sim")]
            recovery,
            #[cfg(feature = "sim")]
            primary,
        })
    }

    #[cfg(feature = "sim")]
    /// Forks a quiescent simulated cell's entire persistent and in-memory distributed state
    /// (`SimKeeperStore`s + `SimDisk` durable/unflushed WAL tails, `MemoryBlobStore` sealed objects,
    /// `RegisterSpace` cell registers, `KeyHome` buckets, `LocalKeyService` generations, and CA
    /// identity serials) onto independent `effects` with zero replay from step 0.
    pub(crate) fn fork_snapshot(&self, effects: Effects) -> Result<Self> {
        use futures::FutureExt as _;
        use bijection_object_store::{Bucket, Condition};

        #[allow(clippy::expect_used, reason = "Only simulations and tests link it.")]
        fn clone_key_bucket(src: &Arc<dyn Bucket>) -> Arc<dyn Bucket> {
            let dst = rtdb_keys::memory::memory_bucket(src.name());
            let entries = src.list("").now_or_never().expect("immediate list").expect("memory listing");
            for (path, _) in entries {
                let (bytes, _) = src.get(&path).now_or_never().expect("immediate read")
                    .expect("memory read").expect("listed key in quiescent cell");
                dst.put_if(&path, bytes, Condition::Absent).now_or_never().expect("immediate write").expect("fresh bucket");
            }
            dst
        }

        let (keepers, ports) = self.ports.fork_snapshot(&effects)?;
        let registers_store = self.registers_store.fork_snapshot();
        let (registers_opened, _) = registers_store.open_with_retirement(Arc::clone(effects.monotonic()), Arc::clone(effects.entropy()), &StorageRoot::root())?;
        let objects = self.objects.fork_snapshot();
        let heads = clone_key_bucket(&self.heads);
        let primary = clone_key_bucket(&self.primary);
        let recovery = clone_key_bucket(&self.recovery);
        keepers.read_keys(rtdb_log::memory::key_copies(primary.clone(), recovery.clone()));
        let key_buckets = self.key_buckets.each_ref().map(clone_key_bucket);
        let (key_home, log_keys) = key_homes(&key_buckets, [primary.clone(), recovery.clone()], &self.kms_key, &effects)?;
        let authority = match &self.authority {
            Authority::Simulated(cluster) => Authority::Simulated(cluster.fork_snapshot(&effects)?),
            Authority::Local(_) => {
                return Err(Anomaly::from_code(
                    crate::errors::MEMORY_MEDIA,
                    "MemoryMedia::fork_snapshot requires simulated media",
                ));
            }
        };
        let keys = self.keys.fork_snapshot(effects.entropy().clone());
        let network = Arc::new(MemoryNetwork::new(Arc::clone(effects.monotonic())));
        Ok(Self {
            effects,
            registers: registers_opened.registers,
            registers_store,
            heads,
            objects,
            keepers,
            ports,
            network,
            authority,
            keys,
            key_home,
            log_keys,
            kms_key: self.kms_key.clone(),
            key_buckets,
            recovery,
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
                clock_bounds: rtdb_domain::lapse::ClockBounds::DEFAULT,
                legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
            }),
        }
    }

    /// Settings for the single node of an ephemeral cell, whose tests reach it in-process.
    pub fn embedded_node_spec(
        &self, cache_dir: &Path, allocation_limit_bytes: usize, now: SystemTime,
    ) -> Result<ProcessSpec> {
        let mut configuration = crate::config::NodeConfiguration::from_engine(
            crate::config::yaml::parse_yaml("compactor: {threads: 0}")?,
            now,
        )?;
        // Its tests reach the node in-process, so the node runs no client service and binds no client front.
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
                history_policy: rtdb_cell_registers::records::HistoryPolicy::default(),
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
        self.authority.ca().root()
    }

    /// The verifier that checks writer and keeper evidence sealed over this memory keeper set.
    pub fn evidence_verifier(&self) -> Arc<dyn logkeeper_contract::EvidenceVerifier> {
        self.ports.verifier()
    }

    /// Client TLS configuration trusting [`Self::client_root`] over HTTP/2, validating certificates on this media's
    /// wall clock in simulation.
    pub(crate) fn client_tls_config(&self) -> Result<Arc<rustls::ClientConfig>> {
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(self.client_root().clone())
            .map_err(|error| Anomaly::from_code(rtdb_identity::errors::TLS, error.to_string()))?;
        let mut config = rustls::ClientConfig::builder_with_provider(Arc::clone(self.authority.ca().trust().provider()))
            .with_safe_default_protocol_versions()
            .map_err(|error| Anomaly::from_code(rtdb_identity::errors::TLS, error.to_string()))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        #[cfg(feature = "sim")]
        {
            config.time_provider = rtdb_identity::simulation_time_provider(Arc::clone(self.effects.wall()));
        }
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Arc::new(config))
    }

    /// Issues and spawns renewal for a fresh identity in `pool`: a member's, a read follower's or an analytical reader's.
    async fn issue_identity(&self, pool: &str, role: PoolRole) -> Result<(NodeIdentity, Certification)> {
        let scope = PoolAddress::new(MEMORY_CELL, pool)?;
        let wall = Arc::clone(self.effects.wall());
        let now = wall.now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH);
        let (subject, identity) = match &self.authority {
            Authority::Local(ca) => {
                let mut node = [0; 16];
                self.effects.entropy().fill_bytes(&mut node).map_err(|_| rtdb_value::errors::entropy_failed())?;
                let node = rtdb_domain::names::NodeId::new(uuid::Builder::from_random_bytes(node).into_uuid())?;
                let subject = local_subject(node, scope, role, self.key_home.domain())?;
                let identity = NodeIdentity::obtain(self.effects.entropy().as_ref(), &ca.caller(subject.clone()), ca.trust(), now).await?;
                (subject, identity)
            }
            #[cfg(feature = "sim")]
            Authority::Simulated(cluster) => {
                let (subject, identity) = cluster.issue(scope, role, self.key_home.domain(), now).await?;
                (subject, identity.with_simulation_clock(wall.clone()))
            }
        };
        let renewal = Renewal::spawn(
            identity.clone(), Arc::new(self.authority.ca().caller(subject)), Policy::default(), wall, Arc::clone(self.effects.monotonic()),
        );
        Ok((identity, Certification::Renewed(renewal)))
    }

    fn binding(&self) -> rtdb_identity_records::issuer_records::StorageBinding {
        rtdb_identity_records::issuer_records::StorageBinding::in_memory(self.key_home.domain().as_str())
    }

    async fn registered_log_pool(&self, name: &str) -> Result<PoolId> {
        let pool = rtdb_cell_registers::pool_name::data_pool(name)?;
        let records = rtdb_cell_registers::records::ControlRecords::new(self.registers.clone());
        records.bind_pool_domain(&pool, &self.binding()).await?;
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
    pub(crate) async fn analytical_providers(&self, pool: &str) -> Result<Providers> {
        self.node_providers(pool, PoolRole::AnalyticalReader).await
    }

    async fn node_providers(&self, pool: &str, role: PoolRole) -> Result<Providers> {
        let (identity, certification) = self.issue_identity(pool, role).await?;
        let keeper_pool = self.registered_log_pool(pool).await?;
        let log = self.ports.boundary(identity.key().digest(), KeeperNodeId(identity.node().as_uuid().as_u128()),
            keeper_pool);
        let scope = identity.scope();
        let root = StorageRoot::parse(&format!("data/{MEMORY_DOMAIN}"))?;
        let (opened, retirement) = self.objects.open_with_retirement(Arc::clone(self.effects.monotonic()), Arc::clone(self.effects.entropy()), &root)?;
        let due_keys = self.key_home.due_signing_keys(scope.cell.as_str(), scope.pool.as_str())?;
        let grants = rtdb_cell_registers::grant_roots::GrantRoots::new(
            self.registers.clone(),
            rtdb_store::register::Cell::new(MEMORY_CELL),
        );
        let pool_name = rtdb_store::register::Pool::new(pool);
        if grants.signer(&pool_name).await?.is_none() {
            grants.activate_signer(&pool_name, 1, &due_keys, std::future::ready(Ok(()))).await?;
        }
        let domain = DomainMedia {
            storage: StorageMedia {
                domain: self.key_home.domain().clone(),
                opened: self.binding(),
                objects: OpenedObjects { opened, retirement: Some(Arc::new(retirement)) },
                recovery_history: None,
                keys: Keys::Retiring(self.keys.clone().with_retirement().1),
                key_home: self.key_home.node_home().await?,
                keyrings: self.key_home.keyrings(&scope).await?,
            },
            due_keys,
            session_state: self.key_home.session_state_keys(scope.cell.as_str(), scope.pool.as_str())?,
        };
        let pool_keks = self.log_keys.pool_keks().await?;
        Ok(Providers::Node(NodeProviders {
            effects: self.effects.clone(),
            cloudwatch: None,
            identity,
            certification,
            registers: self.registers.clone(),
            heads: self.heads.clone(),
            log,
            keeper_verifier: self.ports.verifier(),
            pool_keks,
            domain,
            region_recovery: None,
            network: Arc::clone(&self.network) as Arc<dyn Network>,
        }))
    }

    /// The port handles of one compaction worker of `pool`: a fresh worker identity, the shared registers, and the
    /// shared storage domain with a shared key service (no retirement).
    pub async fn worker_providers(&self, pool: &str) -> Result<Providers> {
        let (identity, certification) = self.issue_identity(pool, PoolRole::Member).await?;
        self.registered_log_pool(pool).await?;
        let scope = identity.scope();
        let root = StorageRoot::parse(&format!("data/{MEMORY_DOMAIN}"))?;
        let (opened, _retirement) = self.objects.open_with_retirement(Arc::clone(self.effects.monotonic()), Arc::clone(self.effects.entropy()), &root)?;
        let storage = StorageMedia {
            domain: self.key_home.domain().clone(),
            opened: self.binding(),
            objects: OpenedObjects { opened, retirement: None },
            recovery_history: None,
            keys: Keys::Shared(Arc::new(self.keys.clone())),
            key_home: self.key_home.node_home().await?,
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
        let (opened, _retirement) = self.objects.open_with_retirement(Arc::clone(self.effects.monotonic()), Arc::clone(self.effects.entropy()), &root)?;
        let storage = StorageMedia {
            domain: self.key_home.domain().clone(),
            opened: self.binding(),
            objects: OpenedObjects { opened, retirement: None },
            recovery_history: None,
            keys: Keys::Shared(Arc::new(self.keys.clone())),
            key_home: self.key_home.node_home().await?,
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
            storage,
            due_keys: self.key_home.due_signing_keys(scope.cell.as_str(), scope.pool.as_str())?,
            session_state: self.key_home.session_state_keys(scope.cell.as_str(), scope.pool.as_str())?,
            network: Arc::clone(&self.network) as Arc<dyn Network>,
        }))
    }

    /// The port handles of the edge, with a freshly issued ingress identity.
    pub async fn ingress_providers(&self, clients: rtdb_identity::ingress::ClientPoolTrust) -> Result<Providers> {
        let (identity, certification) = self.issue_identity(rtdb_identity_records::INGRESS_POOL, PoolRole::Ingress).await?;
        Ok(Providers::Ingress(IngressProviders {
            effects: self.effects.clone(),
            identity, certification, clients,
            registers: self.registers.clone(),
            network: Arc::clone(&self.network) as Arc<dyn Network>,
        }))
    }

    /// The port handles of a control process: a fresh control-pool identity and the shared registers.
    pub async fn control_providers(&self) -> Result<Providers> {
        let (identity, certification) = self.issue_identity(CONTROL_POOL, PoolRole::Control).await?;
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

#[cfg(all(feature = "servers", any(test, feature = "test-support")))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, reason = "Only simulations and tests link it.")]
pub mod family_ingress;

#[cfg(test)]
mod tests;
