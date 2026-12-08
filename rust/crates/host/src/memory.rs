//! Memory media (Pass O §2, §3.2): one cell's shared in-memory port media and the effects they run on, from which each
//! process of the cell takes its own [`Providers`].
//!
//! Sharing is passing the same `MemoryMedia`, so a process over private media while its peers share is not expressible
//! through it. The effects given to [`MemoryMedia::new`] are the one time source of the keeper set and the certificate
//! authority. `MemoryMedia` takes no fault plan and names no decorator; `rtdb-deploy` never builds one.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use logkeeper_contract::{CellId, NodeId as KeeperNodeId, PoolId};
use rtdb_effects::Effects;
use rtdb_identity::{NodeIdentity, NodeSubject, PoolAddress, Policy, Renewal};
use rtdb_identity::local::LocalAuthority;
use rtdb_keys::memory::LocalKeyService;
use rtdb_log::CellLimits;
use rtdb_log::keeper::subject::LogkeeperSubjectCodec;
use rtdb_log::memory::{KeeperPorts, KeeperSet};
use rtdb_store::ObjectStore;
use rtdb_store::memory::MemoryStore;
use rtdb_unit_store::crypt::StorageDomain;
use rtdb_value::error::{Anomaly, Result};
use tokio_rustls::rustls::{self, pki_types::CertificateDer};

use crate::providers::{Certification, DomainMedia, Keys, OpenedObjects, Providers, StorageMedia};
use crate::resources::KeyHomeMedia;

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

/// One cell's shared memory media: the registers store, the storage domain's object store, the in-process keeper set,
/// the certificate authority with the cell's public certificate, and the domain's key service and key home.
pub struct MemoryMedia {
    effects: Effects,
    registers: Arc<dyn ObjectStore>,
    objects: Arc<dyn ObjectStore>,
    keepers: KeeperSet,
    ports: KeeperPorts,
    authority: Arc<LocalAuthority>,
    client_tls: Arc<rustls::ServerConfig>,
    keys: LocalKeyService,
    key_home: KeyHomeMedia,
}

impl MemoryMedia {
    /// Fresh media on `effects`, every keeper started at `Skew::NONE`.
    pub fn new(effects: Effects) -> Result<Self> {
        let cell = CellId::new(MEMORY_CELL).ok_or_else(|| Anomaly::fault("rtdb.host/memory-media", "The memory cell is not a cell name"))?;
        let (keepers, ports) = rtdb_log::memory::in_process(cell, KEEPERS, ZONES, LIMITS.quiet_ms(), Arc::clone(effects.wall()))?;
        let authority = LocalAuthority::new(Arc::clone(effects.wall()), CERTIFICATE_LIFETIME, LogkeeperSubjectCodec)?;
        let (chain, key) = authority.server_certificate(vec![format!("*.{MEMORY_CELL}.localhost")])?;
        let client_tls = Arc::new(crate::tls::pool_identity_of(chain, key)?);
        let mut kms_key = [0; 32];
        effects.entropy().fill_bytes(&mut kms_key)?;
        let key_home = KeyHomeMedia {
            domain: StorageDomain::new(MEMORY_DOMAIN)?,
            primary: Arc::new(keyhome::MemoryKeyBucket::new("primary")),
            secondary: Arc::new(keyhome::MemoryKeyBucket::new("secondary")),
            kms: Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new(kms_key))),
        };
        Ok(Self {
            effects,
            registers: Arc::new(MemoryStore::new()),
            objects: Arc::new(MemoryStore::new()),
            keepers,
            ports,
            authority,
            client_tls,
            keys: LocalKeyService::new(),
            key_home,
        })
    }

    /// The log limits the keepers run under, which every process over these media takes as its `CellLimits`.
    pub fn limits(&self) -> CellLimits {
        LIMITS
    }

    /// The keeper set's lifecycle handle; it yields no port.
    pub fn keepers(&self) -> &KeeperSet {
        &self.keepers
    }

    /// The root the cell's public certificate chains to, for clients to trust. The certificate names every
    /// `<pool>.memory.localhost`.
    pub fn client_root(&self) -> &CertificateDer<'static> {
        self.authority.root()
    }

    /// The port handles of one process of `pool`: a fresh node identity issued and renewed by the memory authority, the
    /// shared registers, a keeper boundary presenting that identity's key, and the shared storage domain, whose key
    /// service the process opens with its own retirement.
    pub async fn providers(&self, pool: &str) -> Result<Providers> {
        let mut node = [0; 16];
        self.effects.entropy().fill_bytes(&mut node)?;
        let subject = NodeSubject {
            node: rtdb_value::names::NodeId::new(uuid::Builder::from_random_bytes(node).into_uuid())?,
            scope: PoolAddress::new(MEMORY_CELL, pool)?,
        };
        let wall = Arc::clone(self.effects.wall());
        let now = wall.now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH);
        let identity = NodeIdentity::obtain(&self.authority.caller(subject.clone()), self.authority.trust(), now).await?;
        let renewal = Renewal::spawn(
            identity.clone(), Arc::new(self.authority.caller(subject)), Policy::default(), wall, Arc::clone(self.effects.monotonic()),
        );
        let keeper_pool = PoolId::new(pool).ok_or_else(|| Anomaly::incorrect("rtdb.host/memory-media", format!("{pool} is not a pool name")))?;
        let log = self.ports.boundary(identity.key().digest(), KeeperNodeId(identity.node().as_uuid().as_u128()), keeper_pool);
        let scope = identity.scope();
        let domain = DomainMedia {
            storage: StorageMedia {
                domain: self.key_home.domain.clone(),
                objects: OpenedObjects::Store(Arc::clone(&self.objects)),
                keys: Keys::Retiring(self.keys.clone().with_retirement::<rtdb_erasure::CondemnedSeries>().1),
                keyrings: self.key_home.keyrings(&scope).await?,
            },
            due_keys: self.key_home.due_signing_keys(scope.cell.as_str(), scope.pool.as_str())?,
            credentials: Arc::new(self.key_home.source_credentials()?),
        };
        Ok(Providers {
            effects: self.effects.clone(),
            identity,
            certification: Certification::Renewed(renewal),
            registers: Arc::clone(&self.registers),
            log,
            keeper_verifier: self.ports.verifier(),
            segment_keys: self.key_home.segment_keys().await?,
            domain,
            client_tls: Arc::clone(&self.client_tls),
        })
    }
}

#[cfg(test)]
mod tests;
