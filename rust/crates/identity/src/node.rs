//! A process's identity: its fixed key and its current certificate chain,
//! shared by every rustls client and server configuration it builds. A
//! renewal installs a new chain; open configurations pick it up at their next
//! handshake.

use std::{
    fmt,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use bijection_effects::WallTime;
use parking_lot::RwLock;
use rtdb_crypto::{KeyDigest, Signer};
use rtdb_value::error::{Anomaly, Result};
use rustls::{
    ClientConfig, ServerConfig, SignatureScheme,
    client::ResolvesClientCert,
    pki_types::{CertificateDer, PrivateKeyDer},
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use zeroize::Zeroizing;

use rtdb_domain::names::NodeId;

use crate::{Certificate, IdentityPort, NodeKey, Trust, Usage, peer_step::{self, Replacement}};
use rtdb_identity_records::{Certified, PoolAddress, names_step::{self, Admits}, subject::invalid};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node_step;

/// The peer names a TLS configuration admits after path validation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerPolicy {
    Any,
    Cell(rtdb_domain::names::CellName),
    Pool(PoolAddress),
}

impl PeerPolicy {
    pub fn admits(&self, peer: &Certified) -> bool {
        let policy = match self {
            Self::Any => Admits::Any,
            Self::Cell(cell) => Admits::Cell(cell.as_str().as_bytes()),
            Self::Pool(pool) => pool.only(),
        };
        names_step::admits(policy, peer.scope.cell.as_str().as_bytes(), peer.scope.pool().as_bytes())
    }
}

struct Current {
    certificate: Certificate,
    certified: Certified,
    not_before: SystemTime,
    rustls: Arc<CertifiedKey>,
}

struct Inner {
    key: NodeKey,
    trust: Trust,
    current: RwLock<Current>,
}

#[cfg(feature = "sim")]
pub(crate) struct SimulationTime(pub(crate) Arc<dyn bijection_effects::WallClock>);

#[cfg(feature = "sim")]
pub fn simulation_time_provider(
    wall: Arc<dyn bijection_effects::WallClock>,
) -> Arc<dyn rustls::time_provider::TimeProvider> {
    Arc::new(SimulationTime(wall))
}

#[cfg(feature = "sim")]
impl fmt::Debug for SimulationTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SimulationTime").field(&self.0.now()).finish()
    }
}

#[cfg(feature = "sim")]
impl rustls::time_provider::TimeProvider for SimulationTime {
    fn current_time(&self) -> Option<rustls::pki_types::UnixTime> {
        let since_epoch = self.0.now().to_system_time()?.duration_since(UNIX_EPOCH).ok()?;
        Some(rustls::pki_types::UnixTime::since_unix_epoch(since_epoch))
    }
}

/// The certificate chain and private key of one process, which the keepers' transport presents
/// (`logkeeper_logs` of the cell).
#[derive(Clone)]
pub struct NodeIdentity {
    inner: Arc<Inner>,
    #[cfg(feature = "sim")]
    tls_time: Arc<dyn rustls::time_provider::TimeProvider>,
}

impl fmt::Debug for NodeIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let current = self.inner.current.read();
        formatter
            .debug_struct("NodeIdentity")
            .field("node", &current.certified.node)
            .field("scope", &current.certified.scope)
            .field("not_after", &current.certified.not_after)
            .finish_non_exhaustive()
    }
}

/// A member certificate of this process, by its key. Only [`NodeIdentity::member`] makes one, so code that asks for it runs
/// in no reader and in no control, ingress or keeper process. A keeper refuses a write under any other certificate too.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemberCertificate(KeyDigest);

impl MemberCertificate {
    pub fn key(&self) -> KeyDigest { self.0 }
}

impl NodeIdentity {
    /// Generates the process key and obtains its first certificate.
    pub async fn obtain(entropy: &dyn bijection_effects::Entropy, port: &dyn IdentityPort, trust: Trust, now: SystemTime) -> Result<Self> {
        let key = NodeKey::generate(entropy)?;
        let certificate = port.obtain(&key).await?;
        Self::new(key, certificate, trust, now)
    }

    /// The chain must validate under `trust` at `now` and certify `key`.
    pub fn new(key: NodeKey, certificate: Certificate, trust: Trust, now: SystemTime) -> Result<Self> {
        let current = current(&key, &trust, certificate, now)?;
        Ok(Self {
            #[cfg(feature = "sim")]
            tls_time: Arc::new(rustls::time_provider::DefaultTimeProvider),
            inner: Arc::new(Inner {
                key,
                trust,
                current: RwLock::new(current),
            }),
        })
    }

    /// Validate peer certificates at the same virtual instant as local issuance and renewal.
    #[cfg(feature = "sim")]
    pub fn with_simulation_clock(mut self, wall: Arc<dyn bijection_effects::WallClock>) -> Self {
        self.tls_time = Arc::new(SimulationTime(wall));
        self
    }

    /// Installs a renewed chain: the same key and the same names, expiring
    /// no earlier than the chain it replaces.
    pub fn install(&self, certificate: Certificate, now: SystemTime) -> Result<()> {
        let next = current(&self.inner.key, &self.inner.trust, certificate, now)?;
        let mut current = self.inner.current.write();
        let end = |of: &Current| WallTime::from_system_time(of.certified.not_after).as_micros();
        match peer_step::replacement(next.certified.subject() == current.certified.subject(), end(&current), end(&next)) {
            Replacement::OtherNames => Err(invalid("A renewal changed the certificate's names")),
            Replacement::EndsEarlier => Err(invalid("A renewal expires before the certificate it replaces")),
            Replacement::Taken => {
                *current = next;
                Ok(())
            }
        }
    }

    pub fn key(&self) -> &NodeKey {
        &self.inner.key
    }

    pub fn trust(&self) -> &Trust {
        &self.inner.trust
    }

    pub fn certified(&self) -> Certified {
        self.inner.current.read().certified.clone()
    }

    pub fn node(&self) -> NodeId {
        self.inner.current.read().certified.node
    }

    pub fn scope(&self) -> PoolAddress {
        self.inner.current.read().certified.scope.clone()
    }

    /// What this process is to its pool, as its certificate states it.
    pub fn role(&self) -> rtdb_identity_records::PoolRole {
        self.inner.current.read().certified.role
    }

    /// This process's right to write its pool's databases, which its certificate gives it only as a data pool's member. A renewal
    /// keeps the certificate's names ([`Self::install`]), so the right holds for the life of the process.
    pub fn member(&self) -> Option<MemberCertificate> {
        rtdb_identity_records::pool_role::may_write(self.role()).then(|| MemberCertificate(self.key_digest()))
    }

    pub fn not_before(&self) -> SystemTime {
        self.inner.current.read().not_before
    }

    pub fn not_after(&self) -> SystemTime {
        self.inner.current.read().certified.not_after
    }

    /// The identity key keepers record for this process's claims.
    pub fn key_digest(&self) -> KeyDigest {
        self.inner.key.digest()
    }

    /// Signs with the process key, the certificate's key, under [`Self::key_digest`].
    pub fn signer(&self) -> Arc<dyn Signer> {
        self.inner.key.signer()
    }

    pub fn certificate(&self) -> Certificate {
        self.inner.current.read().certificate.clone()
    }

    pub fn chain(&self) -> Vec<CertificateDer<'static>> {
        self.inner.current.read().certificate.chain().to_vec()
    }

    pub fn private_key(&self) -> PrivateKeyDer<'static> {
        self.inner.key.private_key_der()
    }

    pub fn certificate_pem(&self) -> String {
        self.inner.current.read().certificate.to_pem()
    }

    pub fn private_key_pem(&self) -> Zeroizing<String> {
        self.inner.key.private_key_pem()
    }

    /// Verifies a peer chain presented to this process.
    pub fn peer(&self, chain: &[CertificateDer<'_>], now: SystemTime, usage: Usage) -> Result<Certified> {
        self.inner.trust.verify(chain, now, usage)
    }

    /// Mutual TLS as a client: presents this identity and accepts servers
    /// under the regional root that `admit` allows. Server names are unused.
    pub fn client_config(&self, admit: PeerPolicy) -> Result<Arc<ClientConfig>> {
        let provider = Arc::clone(self.inner.trust.provider());
        let mut config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .dangerous()
            .with_custom_certificate_verifier(self.inner.trust.server_verifier(admit))
            .with_client_cert_resolver(Arc::new(Resolver(self.clone())));
        #[cfg(feature = "sim")]
        {
            config.time_provider = self.tls_time.clone();
        }
        config.resumption = rustls::client::Resumption::disabled();
        Ok(Arc::new(config))
    }

    /// Mutual TLS as a server: presents this identity and requires a client
    /// certificate under the regional root that `admit` allows.
    pub fn server_config(&self, admit: PeerPolicy) -> Result<Arc<ServerConfig>> {
        let clients = self.inner.trust.client_verifier(admit);
        self.client_listener_with(clients).map(Arc::new)
    }

    /// The listener a node presents to its clients: this identity, following its renewals, so the certificate a
    /// client sees is the one the node holds by its tenure, and a data pool's certificate names the pool's client
    /// hostname ([`rtdb_identity_records::ClientDomain`]). Client authentication is optional and possession-only: a client proves the
    /// key its capability chain is admitted against, and no certificate authority vouches for clients (Pass M §3.1).
    /// Sessions never resume, so every connection proves its key afresh.
    pub fn client_listener_config(&self) -> Result<ServerConfig> {
        let provider = self.inner.trust.provider();
        self.client_listener_with(rtdb_net::tls::validation::optional_client_possession(provider))
    }

    /// The cell ingress shares the renewable server identity and requires a separately trusted client certificate.
    pub fn ingress_listener_config(&self, clients: &crate::ingress::ClientPoolTrust) -> Result<ServerConfig> {
        let scope = self.scope();
        if !scope.is_ingress() || &scope.cell != clients.cell() {
            return Err(invalid("The ingress identity and client trust must belong to the same cell"));
        }
        self.client_listener_with(clients.tls_verifier())
    }

    pub(crate) fn client_listener_with(&self, clients: Arc<dyn rustls::server::danger::ClientCertVerifier>) -> Result<ServerConfig> {
        let mut config = ServerConfig::builder_with_provider(Arc::clone(self.inner.trust.provider()))
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .with_client_cert_verifier(clients)
            .with_cert_resolver(Arc::new(Resolver(self.clone())));
        #[cfg(feature = "sim")]
        {
            config.time_provider = self.tls_time.clone();
        }
        config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        config.send_tls13_tickets = 0;
        Ok(config)
    }

    pub fn server_only_config(&self) -> Result<ServerConfig> {
        let mut config = ServerConfig::builder_with_provider(Arc::clone(self.inner.trust.provider()))
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(Resolver(self.clone())));
        #[cfg(feature = "sim")]
        {
            config.time_provider = self.tls_time.clone();
        }
        config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        config.send_tls13_tickets = 0;
        Ok(config)
    }

    fn rustls_key(&self) -> Arc<CertifiedKey> {
        Arc::clone(&self.inner.current.read().rustls)
    }
}

impl Trust {
    pub fn server_client_config(&self, admit: PeerPolicy) -> Result<ClientConfig> {
        let mut config = ClientConfig::builder_with_provider(Arc::clone(self.provider()))
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .dangerous()
            .with_custom_certificate_verifier(self.server_verifier(admit))
            .with_no_client_auth();
        config.resumption = rustls::client::Resumption::disabled();
        Ok(config)
    }
}

fn current(key: &NodeKey, trust: &Trust, certificate: Certificate, now: SystemTime) -> Result<Current> {
    let certified = trust.verify(certificate.chain(), now, Usage::Client)?;
    trust.verify(certificate.chain(), now, Usage::Server)?;
    if !node_step::certifies(&certified.key, &key.digest()) {
        return Err(invalid("The certificate does not certify this process's key"));
    }
    let not_before = certificate.not_before()?;
    let rustls = CertifiedKey::from_der(
        certificate.chain().to_vec(),
        key.private_key_der(),
        trust.provider(),
    )
    .map_err(tls_error)?;
    Ok(Current {
        certificate,
        certified,
        not_before,
        rustls: Arc::new(rustls),
    })
}

pub(crate) fn tls_error(error: rustls::Error) -> Anomaly {
    Anomaly::from_code(crate::errors::TLS, error.to_string())
}

struct Resolver(NodeIdentity);

impl fmt::Debug for Resolver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_tuple("Resolver").field(&self.0).finish()
    }
}

impl ResolvesClientCert for Resolver {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[SignatureScheme],
    ) -> Option<Arc<CertifiedKey>> {
        Some(self.0.rustls_key())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

impl ResolvesServerCert for Resolver {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.0.rustls_key())
    }
}

/// Seconds since the epoch, for logs and metrics.
pub fn unix_seconds(instant: SystemTime) -> u64 {
    node_step::seconds(instant.duration_since(UNIX_EPOCH).ok().map(|since| since.as_secs()))
}


#[cfg(test)]
mod policy_tests {
    use super::*;

    #[tokio::test]
    async fn server_only_identity_config_disables_server_sessions() {
        use crate::{UrnSubjectCodec, local::LocalAuthority};
        use rtdb_identity_records::NodeSubject;
        use std::time::Duration;

        let wall = rtdb_effects::manual::FixedWall::at_micros(2_000_000_000_000_000);
        let now = wall.now().to_system_time().unwrap();
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), wall, Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
        let subject = NodeSubject::member(
            NodeId::new(uuid::Uuid::from_u128(1)).unwrap(),
            PoolAddress::new("cell-a", "one").unwrap(),
        );
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), now).await.unwrap();
        let server = identity.server_only_config().unwrap();
        assert!(!server.session_storage.can_cache());
        assert_eq!(server.send_tls13_tickets, 0);
    }

    #[test]
    fn peer_policy_compares_validated_cells_and_pools() {
        let pool = PoolAddress::new("cell", "data").unwrap();
        let other_pool = PoolAddress::new("cell", "other").unwrap();
        let other_cell = PoolAddress::new("other", "data").unwrap();
        let make_peer = |scope| Certified {
            placement: None,
            scope, key: [0; 32], node: NodeId::new(uuid::Uuid::from_u128(1)).unwrap(), role: rtdb_identity_records::PoolRole::Member,
            not_after: SystemTime::UNIX_EPOCH,
        };
        let cell = PeerPolicy::Cell(pool.cell.clone());
        assert!(cell.admits(&make_peer(other_pool.clone())));
        assert!(!cell.admits(&make_peer(other_cell)));
        assert!(PeerPolicy::Pool(pool.clone()).admits(&make_peer(pool.clone())));
        assert!(!PeerPolicy::Pool(pool).admits(&make_peer(other_pool)));
    }
}
