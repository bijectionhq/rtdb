//! One process's port handles, sealed per role (Pass O §2, §3.1): the only thing that differs between a production
//! process and a test one. Each variant holds only the ports that role uses. Production providers are opened from
//! the process's deployment (`rtdb_deploy::providers`); memory
//! providers come from `memory::MemoryMedia` (feature `memory`).

#[path = "providers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod providers_step;

use std::sync::Arc;

use logkeeper_contract::{EvidenceVerifier, SegmentKeys};
use rtdb_blob::RegisterSpace;
use rtdb_effects::Effects;
use rtdb_identity::{NodeIdentity, Renewal, Standing};
use rtdb_keys::{KeyService, service::KeyRetirement};
use rtdb_log::keeper::KeeperBoundary;
use rtdb_net::Network;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_keys::session_state::SessionStateKeys;
use rtdb_keys::keyrings::UnitKeyrings;
use tokio::sync::watch;

use rtdb_cell_custody::due_signing::DueSigningCustody;

/// One process's port handles, sealed per role.
pub enum Providers {
    Node(NodeProviders),
    Worker(WorkerProviders),
    Ingress(IngressProviders),
    Control(ControlProviders),
    Follower(FollowerProviders),
}

impl Providers {
    /// The role these providers were built for, in diagnostics.
    pub fn role_name(&self) -> &'static str {
        use providers_step::{Role, RoutingRole, StorageRole};

        providers_step::name(match self {
            Self::Node(_) => Role::Storage(StorageRole::Node),
            Self::Worker(_) => Role::Storage(StorageRole::Worker),
            Self::Ingress(_) => Role::Routing(RoutingRole::Ingress),
            Self::Control(_) => Role::Routing(RoutingRole::Control),
            Self::Follower(_) => Role::Storage(StorageRole::Follower),
        })
    }
}

/// A node's port handles.
pub struct NodeProviders {
    pub effects: Effects,
    /// The bound AWS use of the deployment's CloudWatch destination; local and memory media have none.
    pub cloudwatch: Option<rtdb_outbound::AwsScope>,
    pub identity: NodeIdentity,
    /// How the identity's certificate stays current.
    pub certification: Certification,
    /// The cell's control records.
    pub registers: RegisterSpace,
    /// Logkeeper's conditional head objects.
    pub heads: Arc<dyn logkeeper::Objects>,
    /// The process's keeper port and its placement source.
    pub log: KeeperBoundary,
    /// Verifies the keepers' fence certificates.
    pub keeper_verifier: Arc<dyn EvidenceVerifier>,
    /// Where the log client keeps each segment's data key.
    pub segment_keys: Arc<dyn SegmentKeys>,
    /// The key home that holds those keys, which is Logkeeper's own.
    pub log_key_home: crate::NodeKeyHome,
    /// The KEK generations that wrap those data keys, which Control may read and rotate through this node.
    pub pool_keks: Arc<dyn rtdb_cell::pool_kek::PoolKeks>,
    /// The pool's storage domain media.
    pub domain: DomainMedia,
    pub region_recovery: Option<rtdb_cell::lifecycle::region_recovery::NodeRecoveryPorts>,
    /// The network transport port (`TcpNetwork` in production, `MemoryNetwork` in memory media).
    pub network: Arc<dyn Network>,
}

/// A compaction worker's port handles: it holds a shared key service (never a retirement) and no keeper boundary or
/// client listener.
pub struct WorkerProviders {
    pub effects: Effects,
    pub identity: NodeIdentity,
    /// How the identity's certificate stays current.
    pub certification: Certification,
    /// The cell's register space (`member/`).
    pub registers: RegisterSpace,
    /// The pool's storage domain objects and shared key service; workers never dispose.
    pub storage: StorageMedia,
    /// The network transport port.
    pub network: Arc<dyn Network>,
}

/// A read follower's port handles: the log tier it follows databases through, the storage domain it reads them from
/// with a shared key service (never a retirement: it disposes of nothing), and the key-home services its serving
/// engine and grant-root follower open.
pub struct FollowerProviders {
    pub effects: Effects,
    /// The bound AWS use of the deployment's CloudWatch destination; local and memory media have none.
    pub cloudwatch: Option<rtdb_outbound::AwsScope>,
    pub identity: NodeIdentity,
    /// How the identity's certificate stays current.
    pub certification: Certification,
    /// The cell's control records.
    pub registers: RegisterSpace,
    /// Logkeeper's conditional head objects.
    pub heads: Arc<dyn logkeeper::Objects>,
    /// The process's keeper port and its placement source.
    pub log: KeeperBoundary,
    /// Verifies the keepers' fence certificates.
    pub keeper_verifier: Arc<dyn EvidenceVerifier>,
    /// Where the log client keeps each segment's data key.
    pub segment_keys: Arc<dyn SegmentKeys>,
    /// The key home that holds those keys, which is Logkeeper's own.
    pub log_key_home: crate::NodeKeyHome,
    /// The pool's storage domain objects and shared key service.
    pub storage: StorageMedia,
    /// The pool's due-ticket signing keys, which the grant-root follower opens.
    pub due_keys: DueSigningCustody,
    /// The pool's session-state keys: a relayed read's session state opens under the pool's key.
    pub session_state: SessionStateKeys,
    /// The network transport port.
    pub network: Arc<dyn Network>,
}

/// The edge's port handles for routing and terminating client TLS.
pub struct IngressProviders {
    pub effects: Effects,
    pub identity: NodeIdentity,
    pub certification: Certification,
    pub clients: rtdb_identity::ingress::ClientPoolTrust,
    /// The cell's register space (`route/`, `member/`).
    pub registers: RegisterSpace,
    /// The network transport port.
    pub network: Arc<dyn Network>,
}

/// The control process's port handles: a control-pool identity and the cell's register space.
pub struct ControlProviders {
    pub effects: Effects,
    pub identity: NodeIdentity,
    /// How the identity's certificate stays current.
    pub certification: Certification,
    /// The cell's register space (`route/`, `name/`, `member/`, `due/`, grant roots).
    pub registers: RegisterSpace,
    /// Durable Logkeeper heads, for the fence recovery census.
    pub heads: rtdb_log::scoped_head::HeadCensus,
    /// A partner Cell's Control recovery ports, mounted only once the recovery activation opens: the source Cell's
    /// witness view and loss fence, and the pool of the designated recovery node Control dials.
    pub region_recovery: Option<rtdb_cell::lifecycle::region_recovery::ControlRecoveryPorts>,
    /// The network transport port.
    pub network: Arc<dyn Network>,
}

/// How a process's certificate stays current.
pub enum Certification {
    /// A certificate never renewed: its standing turns `Expiring` one lead before `not_after`, then `Expired`.
    Fixed(watch::Receiver<Standing>),
    /// A certificate its issuer renews for as long as the process holds this renewal.
    Renewed(Renewal),
}

impl Certification {
    /// The certificate's standing.
    pub fn standing(&self) -> watch::Receiver<Standing> {
        match self {
            Self::Fixed(standing) => standing.clone(),
            Self::Renewed(renewal) => renewal.standing(),
        }
    }
}

/// The objects of a storage domain, opened at a provider leaf (`FsConfig`, `MemoryBlobStore`, S3) at
/// the domain's root, with the retirement handle present only for roles that dispose (nodes) and absent for roles
/// that never delete (workers; Pass L §3.1, invariant 9).
pub struct OpenedObjects {
    pub opened: rtdb_blob::OpenedProvider,
    pub retirement: Option<Arc<rtdb_blob::RetirementHandle>>,
}

/// A storage domain's media: its objects and its key home's services.
pub struct DomainMedia {
    /// What the domain's databases are stored through.
    pub storage: StorageMedia,
    /// The pool's due-ticket signing keys, kept in the domain's key home.
    pub due_keys: DueSigningCustody,
    /// The pool's session-state keys, kept in the domain's key home: every node of the pool seals portable session
    /// state under the same key.
    pub session_state: SessionStateKeys,
}

/// The objects and keys a storage domain's databases are stored through.
pub struct StorageMedia {
    pub domain: StorageDomain,
    /// The pool's domain with the names of the media opened here.
    pub opened: rtdb_identity::issuer_records::StorageBinding,
    pub key_home: crate::NodeKeyHome,
    pub objects: OpenedObjects,
    pub recovery_history: Option<rtdb_log::recovery_history::RecoveryHistory>,
    pub keys: Keys,
    pub keyrings: Arc<UnitKeyrings>,
}

impl StorageMedia {
    /// The secrets that seal the deadline indexes of the domain's databases.
    pub(crate) fn database_secrets(&self, effects: &rtdb_effects::Effects) -> Arc<rtdb_keys::database_secret::DatabaseSecrets> {
        Arc::new(rtdb_keys::database_secret::DatabaseSecrets::new(Arc::clone(self.keys.service()), effects))
    }
}

/// A process's key service (cross-pass X13-p, X13-p'): shared, or, for the role that disposes of databases, held inside
/// the retirement capability separated from it at the same open, so no second copy of the service can disagree with it.
pub enum Keys {
    Shared(Arc<dyn KeyService>),
    Retiring(KeyRetirement),
}

impl Keys {
    /// The key service, in either arm.
    pub fn service(&self) -> &Arc<dyn KeyService> {
        match self {
            Self::Shared(service) => service,
            Self::Retiring(retirement) => retirement.service(),
        }
    }
}
