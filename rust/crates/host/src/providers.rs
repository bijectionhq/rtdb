//! One process's port handles, sealed per role (Pass O §2, §3.1): the only thing that differs between a production
//! process and a test one. Each variant holds only the ports that role uses. Production providers are opened from
//! the process's deployment (`rtdb_deploy::providers`); memory
//! providers come from [`MemoryMedia`](crate::memory::MemoryMedia).

use std::sync::Arc;

use logkeeper_contract::{IdentityVerifier, SegmentKeys};
use rtdb_blob::RegisterSpace;
use rtdb_effects::Effects;
use rtdb_identity::{NodeIdentity, Renewal, Standing, Trust};
use rtdb_keys::secret_vault::SecretVault;
use rtdb_keys::{KeyService, service::KeyRetirement};
use rtdb_log::keeper::KeeperBoundary;
use rtdb_net::Network;
use rtdb_observe::IncidentSink;
use rtdb_source::SourceKind;
use rtdb_keys::StorageDomain;
use rtdb_unit_store::crypt::session_state::SessionStateKeys;
use rtdb_unit_store::keyrings::UnitKeyrings;
use tokio::sync::watch;

use crate::due_signing::DueSigningCustody;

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
        match self {
            Self::Node(_) => "node",
            Self::Worker(_) => "worker",
            Self::Ingress(_) => "ingress",
            Self::Control(_) => "control",
            Self::Follower(_) => "follower",
        }
    }
}

/// A node's port handles; every field is required.
pub struct NodeProviders {
    pub effects: Effects,
    pub identity: NodeIdentity,
    /// How the identity's certificate stays current.
    pub certification: Certification,
    /// The cell's register space; the control records, keeper hints and Logkeeper heads live in it.
    pub registers: RegisterSpace,
    /// The process's keeper port and its placement source.
    pub log: KeeperBoundary,
    /// Verifies the keepers' fence certificates.
    pub keeper_verifier: Arc<dyn IdentityVerifier>,
    /// Where the log client keeps each segment's data key.
    pub segment_keys: Arc<dyn SegmentKeys>,
    /// The pool's storage domain media.
    pub domain: DomainMedia,
    /// The network transport port (`TcpNetwork` in production, `MemoryNetwork` in memory media).
    pub network: Arc<dyn Network>,
    /// The external source adapters wired into this node's writers.
    pub sources: Vec<Arc<dyn SourceKind>>,
    /// The node's observation sinks.
    pub observers: Observers,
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
    /// The worker's observation sinks.
    pub observers: Observers,
}

/// A read follower's port handles: the log tier it follows databases through, the storage domain it reads them from
/// with a shared key service (never a retirement: it disposes of nothing), and the key-home services its serving
/// engine and grant-root follower open. It holds no source credentials: it runs no source.
pub struct FollowerProviders {
    pub effects: Effects,
    pub identity: NodeIdentity,
    /// How the identity's certificate stays current.
    pub certification: Certification,
    /// The cell's register space; the control records, keeper hints and Logkeeper heads live in it.
    pub registers: RegisterSpace,
    /// The process's keeper port and its placement source.
    pub log: KeeperBoundary,
    /// Verifies the keepers' fence certificates.
    pub keeper_verifier: Arc<dyn IdentityVerifier>,
    /// Where the log client keeps each segment's data key.
    pub segment_keys: Arc<dyn SegmentKeys>,
    /// The pool's storage domain objects and shared key service.
    pub storage: StorageMedia,
    /// The pool's due-ticket signing keys, which the grant-root follower opens.
    pub due_keys: DueSigningCustody,
    /// The pool's session-state keys: a relayed read's session state opens under the pool's key.
    pub session_state: SessionStateKeys,
    /// The network transport port.
    pub network: Arc<dyn Network>,
    /// The follower's observation sinks.
    pub observers: Observers,
}

/// The edge's port handles for routing and, when serving HTTP/2, terminating client TLS.
pub struct IngressProviders {
    pub effects: Effects,
    /// The cell CA's trust anchors for membership gossip.
    pub trust: Trust,
    pub http2: Option<IngressHttp2>,
    /// The cell's register space (`route/`, `member/`).
    pub registers: RegisterSpace,
    /// The network transport port.
    pub network: Arc<dyn Network>,
    /// The edge's observation sinks.
    pub observers: Observers,
}

pub struct IngressHttp2 {
    pub identity: NodeIdentity,
    pub certification: Certification,
    pub clients: rtdb_identity::ingress::ClientPoolTrust,
}

/// The control process's port handles: a control-pool identity and the cell's register space.
pub struct ControlProviders {
    pub effects: Effects,
    pub identity: NodeIdentity,
    /// How the identity's certificate stays current.
    pub certification: Certification,
    /// The cell's register space (`route/`, `name/`, `member/`, `due/`, grant roots).
    pub registers: RegisterSpace,
    /// The network transport port.
    pub network: Arc<dyn Network>,
    /// The control process's observation sinks.
    pub observers: Observers,
}

/// Observation sinks a process wires into its components.
#[derive(Clone)]
pub struct Observers {
    pub incidents: Arc<dyn IncidentSink>,
}

impl Observers {
    /// The default production sink, logging every incident through `tracing`.
    pub fn logged() -> Self {
        Self { incidents: crate::resources::logged_incidents() }
    }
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

/// The objects of a storage domain, opened at a provider leaf (`FsConfig`, `MemoryBlobStore`, S3, Azure, GCS) at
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
    /// The source credentials kept in the domain's key home.
    pub credentials: Arc<dyn SecretVault>,
}

/// The objects and keys a storage domain's databases are stored through.
pub struct StorageMedia {
    pub domain: StorageDomain,
    pub key_home: Arc<keyhome::KeyHome>,
    pub objects: OpenedObjects,
    pub keys: Keys,
    pub keyrings: Arc<UnitKeyrings>,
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
