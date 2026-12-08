//! One process's port handles (Pass O §2, §3.1): the only thing that differs between a production process and a test
//! one. Production providers are opened from the process's deployment (`rtdb_deploy::providers`); memory providers come
//! from [`MemoryMedia`](crate::memory::MemoryMedia).

use std::sync::Arc;

use logkeeper_contract::{IdentityVerifier, SegmentKeys};
use rtdb_effects::Effects;
use rtdb_identity::{NodeIdentity, Renewal, Standing};
use rtdb_keys::secret_vault::SecretVault;
use rtdb_log::keeper::KeeperBoundary;
use rtdb_store::ObjectStore;
use rtdb_reclaim::CondemnedSeries;
use rtdb_keys::{KeyService, service::KeyRetirement};
use rtdb_unit_store::crypt::StorageDomain;
use rtdb_unit_store::crypt::due_signing::DueSigningKeys;
use rtdb_unit_store::keyrings::UnitKeyrings;
use tokio::sync::watch;
use tokio_rustls::rustls;

/// A node's port handles; every field is required.
pub struct Providers {
    pub effects: Effects,
    pub identity: NodeIdentity,
    /// How the identity's certificate stays current.
    pub certification: Certification,
    /// The cell's registers store; the control records, keeper hints and Logkeeper heads live in it.
    pub registers: Arc<dyn ObjectStore>,
    /// The process's keeper port and its placement source.
    pub log: KeeperBoundary,
    /// Verifies the keepers' fence certificates.
    pub keeper_verifier: Arc<dyn IdentityVerifier>,
    /// Where the log client keeps each segment's data key.
    pub segment_keys: Arc<dyn SegmentKeys>,
    /// The pool's storage domain media.
    pub domain: DomainMedia,
    /// The certificate the node presents to clients for its cell's database names.
    pub client_tls: Arc<rustls::ServerConfig>,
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

/// The objects of a storage domain, opened.
pub enum OpenedObjects {
    /// One object store holding the domain's objects.
    Store(Arc<dyn rtdb_unit_store::ObjectStore>),
    /// A provider leaf (S3, Azure, GCS) opened at the domain's root, with the retirement handle
    /// moved only to pass D's collector (Pass L §3.1, invariant 9).
    Provider {
        opened: rtdb_blob::OpenedProvider,
        retirement: Arc<rtdb_blob::RetirementHandle>,
    },
}

/// A storage domain's media: its objects and its key home's services.
pub struct DomainMedia {
    /// What the domain's databases are stored through.
    pub storage: StorageMedia,
    /// The pool's due-ticket signing keys, kept in the domain's key home.
    pub due_keys: DueSigningKeys,
    /// The source credentials kept in the domain's key home.
    pub credentials: Arc<dyn SecretVault>,
}

/// The objects and keys a storage domain's databases are stored through.
pub struct StorageMedia {
    pub domain: StorageDomain,
    pub objects: OpenedObjects,
    pub keys: Keys,
    pub keyrings: Arc<UnitKeyrings>,
}

/// A process's key service (cross-pass X13-p, X13-p'): shared, or, for the role that disposes of databases, held inside
/// the retirement capability separated from it at the same open, so no second copy of the service can disagree with it.
pub enum Keys {
    Shared(Arc<dyn KeyService>),
    Retiring(KeyRetirement<CondemnedSeries>),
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
