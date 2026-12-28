//! Always-compiled in-memory certificate authority (`LocalAuthority`) over injected [`WallClock`]
//! with no fault hooks (Pass O §3.2, I11-48, I14-01).

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use rcgen::{
    BasicConstraints, CertificateParams, CertificateSigningRequestParams, DistinguishedName,
    DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose, SanType, SerialNumber,
    string::Ia5String,
};
use bijection_effects::WallClock;
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::{CertificateDer, CertificateSigningRequestDer};
use time::OffsetDateTime;

use crate::{Certificate, IdentityPort, NodeKey, Trust, Usage, issuance::{CertificateAuthority, IssuableSubject}};
use rtdb_identity_records::{Certified, ClientDomain, NodeSubject, SubjectCodec};
use rtdb_domain::names::DomainName;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_step;
use local_step::Holder;

/// The storage domain to which this authority binds a data pool whose subject names none. An issuer over a deployment reads
/// it from the pool's binding.
const LOCAL_DOMAIN: &str = "local";

/// Ordinary, always-compiled in-memory certificate authority bound to an injected [`WallClock`].
pub struct LocalAuthority {
    issuer: Arc<Issuer<'static, KeyPair>>,
    root: CertificateDer<'static>,
    trust: Trust,
    codec: Arc<dyn SubjectCodec>,
    /// The domain a data pool's certificates also name their pool's client hostname under, if the cell serves clients.
    clients: Option<ClientDomain>,
    wall: Arc<dyn WallClock>,
    lifetime: Duration,
    serial: AtomicU64,
}

impl LocalAuthority {
    /// Builds a regional in-memory CA issuing certificates valid for `lifetime` on `wall`, for a cell that serves no
    /// clients.
    pub fn new(
        entropy: &dyn bijection_effects::Entropy,
        wall: Arc<dyn WallClock>,
        lifetime: Duration,
        codec: impl SubjectCodec + 'static,
    ) -> Result<Arc<Self>> {
        Self::build(entropy, wall, lifetime, codec, None)
    }

    /// [`Self::new`] for a cell whose pools serve clients under `clients`: every certificate of a data pool `p` also
    /// names `p.<clients>`, so a node presents its own renewed identity to its clients
    /// ([`crate::NodeIdentity::client_listener_config`]), and clients trust [`Self::root`].
    pub fn serving(
        entropy: &dyn bijection_effects::Entropy,
        wall: Arc<dyn WallClock>,
        lifetime: Duration,
        codec: impl SubjectCodec + 'static,
        clients: ClientDomain,
    ) -> Result<Arc<Self>> {
        Self::build(entropy, wall, lifetime, codec, Some(clients))
    }

    /// [`Self::serving`] with a deterministic Ed25519 root key derived from `seed`, so repeated
    /// deterministic simulation runs produce bit-for-bit identical certificates and trust roots.
    pub fn serving_with_seed(
        wall: Arc<dyn WallClock>,
        lifetime: Duration,
        codec: impl SubjectCodec + 'static,
        clients: ClientDomain,
        seed: &[u8; 32],
    ) -> Result<Arc<Self>> {
        let der = crate::key::ed25519_pkcs8_v1(seed);
        let key = KeyPair::try_from(der.as_slice()).map_err(fault)?;
        Self::build_with_key(wall, lifetime, codec, Some(clients), key)
    }

    fn build(
        entropy: &dyn bijection_effects::Entropy,
        wall: Arc<dyn WallClock>,
        lifetime: Duration,
        codec: impl SubjectCodec + 'static,
        clients: Option<ClientDomain>,
    ) -> Result<Arc<Self>> {
        let der = rtdb_crypto::SigningKey::generate_p256_pkcs8(entropy)?;
        let key = KeyPair::try_from(der.as_slice()).map_err(fault)?;
        Self::build_with_key(wall, lifetime, codec, clients, key)
    }

    fn build_with_key(
        wall: Arc<dyn WallClock>,
        lifetime: Duration,
        codec: impl SubjectCodec + 'static,
        clients: Option<ClientDomain>,
        key: KeyPair,
    ) -> Result<Arc<Self>> {
        let mut params = CertificateParams::default();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, "rtdb local regional root");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = key_usages(Holder::Authority);
        let (opens, ends) = local_step::root_window();
        params.not_before = OffsetDateTime::from(SystemTime::UNIX_EPOCH + Duration::from_secs(opens));
        params.not_after = OffsetDateTime::from(SystemTime::UNIX_EPOCH + Duration::from_secs(ends));
        params.serial_number = Some(SerialNumber::from(local_step::first_serial(Holder::Authority)));
        let root = params.self_signed(&key).map_err(fault)?.der().clone();
        let codec: Arc<dyn SubjectCodec> = Arc::new(codec);
        let trust = Trust::new(std::slice::from_ref(&root), Arc::clone(&codec))?;
        Ok(Arc::new(Self {
            issuer: Arc::new(Issuer::new(params, key)),
            root,
            trust,
            codec,
            clients,
            wall,
            lifetime,
            serial: AtomicU64::new(local_step::first_serial(Holder::Process)),
        }))
    }

    /// Reuse a simulation root without sharing its clock or serial sequence between runs.
    #[cfg(feature = "sim")]
    pub fn replay_at(&self, wall: Arc<dyn WallClock>, first_serial: u64) -> Arc<Self> {
        Arc::new(Self {
            issuer: self.issuer.clone(),
            root: self.root.clone(),
            trust: self.trust(),
            codec: self.codec.clone(),
            clients: self.clients.clone(),
            wall,
            lifetime: self.lifetime,
            serial: AtomicU64::new(first_serial),
        })
    }

    pub fn trust(&self) -> Trust {
        self.trust.clone()
    }

    pub fn root(&self) -> &CertificateDer<'static> {
        &self.root
    }

    /// Returns a passive [`IdentityPort`] bound to `subject` under this authority.
    pub fn caller(self: &Arc<Self>, subject: NodeSubject) -> LocalIdentityPort {
        LocalIdentityPort {
            authority: Arc::clone(self),
            subject,
        }
    }

    pub fn operator(&self, entropy: &dyn bijection_effects::Entropy, subject: crate::OperatorSubject) -> Result<crate::OperatorIdentity> {
        let now = self.wall.now().to_system_time().ok_or_else(|| rtdb_identity_records::subject::invalid("Invalid CA clock"))?;
        let expiry = now.checked_add(self.lifetime).ok_or_else(|| rtdb_identity_records::subject::invalid("Invalid operator lifetime"))?;
        let key = NodeKey::generate(entropy)?;
        let certificate = self.sign(&key.csr()?, &IssuableSubject::operator(subject), expiry)?;
        let identity = crate::OperatorIdentity::new(key, certificate, self.trust(), now)?;
        #[cfg(feature = "sim")]
        let identity = identity.with_simulation_clock(Arc::clone(&self.wall));
        Ok(identity)
    }

    /// The names of a certificate for `identity`. As every issuer does, it names a storage domain for a data pool's process.
    fn uris(&self, identity: &IssuableSubject) -> Result<Vec<String>> {
        match identity.process() {
            Some(subject) if subject.scope.is_data() && subject.domain().is_none() => {
                let bound = subject.clone().with_domain(DomainName::try_from(LOCAL_DOMAIN.to_owned())?)?;
                Ok(self.codec.encode(&bound))
            }
            _ => Ok(identity.uris(self.codec.as_ref())),
        }
    }

    fn sign(&self, csr: &[u8], identity: &IssuableSubject, not_after: SystemTime) -> Result<Certificate> {
        let request =
            CertificateSigningRequestParams::from_der(&CertificateSigningRequestDer::from(csr))
                .map_err(|_| {
                    Anomaly::from_code(rtdb_identity_records::errors::INVALID_CERTIFICATE, "The CSR is malformed or not signed by its key")
                })?;
        let mut params = CertificateParams::default();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, identity.common_name());
        params.subject_alt_names = self.uris(identity)?
            .into_iter()
            .map(|uri| Ia5String::try_from(uri).map(SanType::URI).map_err(fault))
            .chain(
                self.clients
                    .as_ref()
                    .and_then(|clients| identity.process().and_then(|subject| clients.hostname(&subject.scope)))
                    .map(|host| Ia5String::try_from(host).map(SanType::DnsName).map_err(fault)),
            )
            .collect::<Result<_>>()?;
        let holder = local_step::leaf_holder(identity.process().is_some());
        params.key_usages = key_usages(holder);
        params.extended_key_usages = extended_key_usages(holder);
        params.use_authority_key_identifier_extension = true;
        let now = self.wall.now().to_system_time()
            .ok_or_else(|| rtdb_identity_records::subject::invalid("The local CA clock is outside its supported range"))?;
        params.not_before = OffsetDateTime::from(now);
        params.not_after = OffsetDateTime::from(not_after);
        params.serial_number = Some(SerialNumber::from(
            self.serial.fetch_add(1, Ordering::SeqCst),
        ));
        let leaf = params
            .signed_by(&request.public_key, &self.issuer)
            .map_err(fault)?;
        Certificate::new(vec![leaf.der().clone()])
    }
}

#[async_trait]
impl CertificateAuthority for LocalAuthority {
    async fn issue(
        &self,
        csr: &[u8],
        subject: &IssuableSubject,
        not_after: SystemTime,
    ) -> Result<Certificate> {
        self.sign(csr, subject, not_after)
    }
}

/// Passive [`IdentityPort`] backed by [`LocalAuthority`] for one process subject.
pub struct LocalIdentityPort {
    authority: Arc<LocalAuthority>,
    subject: NodeSubject,
}

impl LocalIdentityPort {
    fn issue(&self, key: &NodeKey) -> Result<Certificate> {
        let not_after = self
            .authority
            .wall
            .now()
            .checked_add(self.authority.lifetime)
            .and_then(bijection_effects::WallTime::to_system_time)
            .ok_or_else(|| rtdb_identity_records::subject::invalid("The local certificate expiry is outside the clock range"))?;
        self.authority.sign(&key.csr()?, &IssuableSubject::task(self.subject.clone())?, not_after)
    }
}

#[async_trait]
impl IdentityPort for LocalIdentityPort {
    async fn obtain(&self, key: &NodeKey) -> Result<Certificate> {
        self.issue(key)
    }

    async fn renew(&self, key: &NodeKey) -> Result<Certificate> {
        self.issue(key)
    }

    fn verify(&self, chain: &[CertificateDer<'_>], now: SystemTime) -> Result<Certified> {
        self.authority.trust.verify(chain, now, Usage::Client)
    }
}

/// What the key of `holder` may sign.
fn key_usages(holder: Holder) -> Vec<KeyUsagePurpose> {
    [
        (local_step::signs_certificates(holder), KeyUsagePurpose::KeyCertSign),
        (local_step::signs_revocations(holder), KeyUsagePurpose::CrlSign),
        (local_step::signs_handshakes(holder), KeyUsagePurpose::DigitalSignature),
    ]
    .into_iter()
    .filter_map(|(granted, purpose)| granted.then_some(purpose))
    .collect()
}

/// The ends of a connection that a leaf of `holder` authenticates.
fn extended_key_usages(holder: Holder) -> Vec<ExtendedKeyUsagePurpose> {
    [
        (local_step::authenticates_client(holder), ExtendedKeyUsagePurpose::ClientAuth),
        (local_step::authenticates_server(holder), ExtendedKeyUsagePurpose::ServerAuth),
    ]
    .into_iter()
    .filter_map(|(granted, purpose)| granted.then_some(purpose))
    .collect()
}

fn fault(error: rcgen::Error) -> Anomaly {
    Anomaly::from_code(crate::errors::LOCAL_CA, error.to_string())
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::{Duration, SystemTime}};

    use rustls::{
        ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection,
        pki_types::{CertificateDer, ServerName},
    };

    use super::LocalAuthority;
    use crate::{IdentityPort, NodeIdentity, Policy, Renewal, UrnSubjectCodec};
    use rtdb_identity_records::{ClientDomain, NodeSubject, PoolAddress};

    fn subject(pool: PoolAddress) -> NodeSubject {
        NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(), pool)
    }

    #[tokio::test]
    async fn verified_domain_survives_renewal_and_cannot_change() {
        let wall = rtdb_effects::manual::FixedWall::at_micros(2_000_000_000_000_000);
        let now = wall.now().to_system_time().unwrap();
        let ca = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), wall, Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
        let subject = subject(PoolAddress::new("cell", "orders").unwrap());
        let domain = |s: &str| rtdb_domain::names::DomainName::try_from(s.to_owned()).unwrap();
        let bound = ca.caller(subject.clone().with_domain(domain("blue")).unwrap());
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &bound, ca.trust(), now).await.unwrap();
        assert_eq!(identity.certified().domain(), Some(&domain("blue")));
        let renewed = bound.renew(identity.key()).await.unwrap();
        assert!(identity.install(renewed, now).is_ok());

        let changed = ca.caller(subject.with_domain(domain("green")).unwrap());
        let renewed = changed.renew(identity.key()).await.unwrap();
        assert!(identity.install(renewed, now).is_err());
        assert_eq!(identity.certified().domain(), Some(&domain("blue")));
        assert_eq!(identity.member().map(|member| member.key()), Some(identity.key_digest()));
    }

    #[tokio::test]
    async fn a_follower_identity_is_certified_as_a_follower_and_keeps_its_role_across_renewal() {
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::wall(), Duration::from_secs(3600), UrnSubjectCodec::logkeeper()).unwrap();
        let pool = PoolAddress::new("cell-a", "pool-a").unwrap();
        let member = subject(pool.clone());
        let follower = NodeSubject::follower(member.node, pool).unwrap();
        let now = std::time::SystemTime::now();
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(follower.clone()), authority.trust(), now).await.unwrap();
        assert_eq!(identity.role(), rtdb_identity_records::PoolRole::Follower);
        assert_eq!(identity.certified().subject(), follower.clone().with_domain(
            rtdb_domain::names::DomainName::try_from("local".to_owned()).unwrap(),
        ).unwrap(), "the authority binds a pool that states no domain");
        let renewed = authority.caller(follower).renew(identity.key()).await.unwrap();
        identity.install(renewed, now).unwrap();
        assert_eq!(identity.role(), rtdb_identity_records::PoolRole::Follower);
        let as_member = authority.caller(member).renew(identity.key()).await.unwrap();
        assert!(identity.install(as_member, now).is_err(), "a renewal never changes a follower into a member");
        assert_eq!(identity.member(), None);
    }

    fn serving(lifetime: Duration) -> Arc<LocalAuthority> {
        LocalAuthority::serving(rtdb_effects::system::entropy().as_ref(),
            rtdb_effects::system::wall(),
            lifetime,
            UrnSubjectCodec::logkeeper(),
            ClientDomain::new("cell.localhost").unwrap(),
        )
        .unwrap()
    }

    /// Completes a handshake from a client trusting only `root` to `server` under `name`, and returns the leaf the
    /// server presented.
    fn handshake(root: &CertificateDer<'static>, server: Arc<ServerConfig>, name: &str) -> Result<CertificateDer<'static>, rustls::Error> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut roots = RootCertStore::empty();
        roots.add(root.clone()).unwrap();
        let client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut client = ClientConnection::new(Arc::new(client), ServerName::try_from(name.to_owned()).unwrap()).unwrap();
        let mut server = ServerConnection::new(server).unwrap();
        for _ in 0..8 {
            let mut bytes = Vec::new();
            client.write_tls(&mut bytes).unwrap();
            server.read_tls(&mut bytes.as_slice()).unwrap();
            server.process_new_packets()?;
            let mut bytes = Vec::new();
            server.write_tls(&mut bytes).unwrap();
            client.read_tls(&mut bytes.as_slice()).unwrap();
            client.process_new_packets()?;
        }
        assert!(!client.is_handshaking() && !server.is_handshaking());
        Ok(client.peer_certificates().unwrap()[0].clone())
    }

    #[tokio::test]
    async fn a_data_pool_node_presents_its_own_identity_to_clients_under_the_pool_hostname() {
        let authority = serving(Duration::from_secs(3600));
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(),
            &authority.caller(subject(PoolAddress::new("cell", "orders").unwrap())), authority.trust(), SystemTime::now(),
        )
        .await
        .unwrap();
        let listener = Arc::new(identity.client_listener_config().unwrap());
        let presented = handshake(authority.root(), Arc::clone(&listener), "orders.cell.localhost").unwrap();
        assert_eq!(presented, identity.chain()[0]);
        assert!(handshake(authority.root(), listener, "billing.cell.localhost").is_err(), "the certificate names only its own pool");
    }

    #[tokio::test]
    async fn a_control_identity_names_no_client_hostname() {
        let authority = serving(Duration::from_secs(3600));
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(),
            &authority.caller(subject(PoolAddress::control("cell").unwrap())), authority.trust(), SystemTime::now(),
        )
        .await
        .unwrap();
        let listener = Arc::new(identity.client_listener_config().unwrap());
        assert!(handshake(authority.root(), listener, "control.cell.localhost").is_err());
    }

    #[tokio::test]
    async fn the_client_listener_presents_each_renewed_certificate_without_a_restart() {
        let authority = serving(Duration::from_secs(3600));
        let port = authority.caller(subject(PoolAddress::new("cell", "orders").unwrap()));
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &port, authority.trust(), SystemTime::now()).await.unwrap();
        let listener = Arc::new(identity.client_listener_config().unwrap());
        let first = handshake(authority.root(), Arc::clone(&listener), "orders.cell.localhost").unwrap();
        identity.install(port.renew(identity.key()).await.unwrap(), SystemTime::now()).unwrap();
        let renewed = handshake(authority.root(), listener, "orders.cell.localhost").unwrap();
        assert_ne!(renewed, first);
        assert_eq!(renewed, identity.chain()[0]);
    }

    #[tokio::test]
    async fn the_renewal_loop_keeps_the_client_listener_current_while_the_node_runs() {
        let lifetime = Duration::from_secs(3);
        let authority = serving(lifetime);
        let port = Arc::new(authority.caller(subject(PoolAddress::new("cell", "orders").unwrap())));
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), port.as_ref(), authority.trust(), SystemTime::now()).await.unwrap();
        let listener = Arc::new(identity.client_listener_config().unwrap());
        let first = handshake(authority.root(), Arc::clone(&listener), "orders.cell.localhost").unwrap();
        let first_expiry = identity.not_after();
        let _renewal = Renewal::spawn(
            identity.clone(), port as Arc<dyn IdentityPort>, Policy { expiry_lead: Duration::from_secs(1), retry_floor: Duration::from_millis(100), retry_ceiling: Duration::from_millis(400) },
            rtdb_effects::system::wall(), rtdb_effects::system::monotonic(),
        );
        // The loop renews a third of the way through the certificate's life, well before it expires.
        tokio::time::timeout(lifetime * 2, async {
            while identity.not_after() <= first_expiry {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the renewal loop renews before the certificate expires");
        let renewed = handshake(authority.root(), listener, "orders.cell.localhost").unwrap();
        assert_ne!(renewed, first);
        assert_eq!(renewed, identity.chain()[0]);
    }

    #[tokio::test]
    async fn the_renewal_loop_installs_each_renewed_chain_through_every_registered_consumer() {
        let lifetime = Duration::from_secs(3);
        let authority = serving(lifetime);
        let port = Arc::new(authority.caller(subject(PoolAddress::new("cell", "orders").unwrap())));
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), port.as_ref(), authority.trust(), SystemTime::now()).await.unwrap();
        let first_expiry = identity.not_after();
        let renewal = Renewal::spawn(
            identity.clone(), port as Arc<dyn IdentityPort>, Policy { expiry_lead: Duration::from_secs(1), retry_floor: Duration::from_millis(100), retry_ceiling: Duration::from_millis(400) },
            rtdb_effects::system::wall(), rtdb_effects::system::monotonic(),
        );
        // The keepers' transport registers like this (rtdb-deploy `node_providers`): it copied the chain and must be
        // given each renewed one, or its new keeper connections present an expired certificate.
        let installed = Arc::new(parking_lot::Mutex::new(Vec::<SystemTime>::new()));
        let seen = Arc::clone(&installed);
        renewal.on_renew(Arc::new(move |renewed: &NodeIdentity| {
            seen.lock().push(renewed.not_after());
            Ok(())
        }));
        tokio::time::timeout(lifetime * 2, async {
            while installed.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("a renewal installs its chain through the registered consumer before the certificate expires");
        let installed = installed.lock().clone();
        assert!(installed.iter().all(|not_after| *not_after > first_expiry), "only renewed chains are installed: {installed:?}");
    }
}
