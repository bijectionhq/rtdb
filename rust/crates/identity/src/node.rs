//! A process's identity: its fixed key and its current certificate chain,
//! shared by every rustls client and server configuration it builds. A
//! renewal installs a new chain; open configurations pick it up at their next
//! handshake.

use std::{
    fmt,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use parking_lot::RwLock;
use rtdb_value::error::{Anomaly, Result};
use rustls::{
    ClientConfig, DigitallySignedStruct, DistinguishedName, ServerConfig, SignatureScheme,
    client::{
        ResolvesClientCert,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    crypto::{verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
    server::{
        ClientHello, ResolvesServerCert,
        danger::{ClientCertVerified, ClientCertVerifier},
    },
    sign::CertifiedKey,
};
use zeroize::Zeroizing;

use crate::{
    Certificate, Certified, IdentityPort, KeyDigest, NodeId, NodeKey, Scope, Trust, Usage,
    subject::invalid,
};

/// Which authenticated peers a configuration accepts, after chain validation.
pub type Admit = Arc<dyn Fn(&Certified) -> bool + Send + Sync>;

/// Accepts every certificate under the regional root.
pub fn admit_any() -> Admit {
    Arc::new(|_| true)
}

/// Accepts peers of one cell, whatever their pool. Callers that act for a
/// pool compare the peer's pool themselves.
pub fn admit_cell(cell: impl Into<String>) -> Admit {
    let cell = cell.into();
    Arc::new(move |peer| peer.scope.cell == cell)
}

/// Accepts peers of exactly `scope`: one pool of one cell.
pub fn admit_pool(scope: Scope) -> Admit {
    Arc::new(move |peer| peer.scope == scope)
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

/// The certificate chain and private key of one process, which the keepers' transport presents
/// (`LogkeeperLogs::connect` in the host).
#[derive(Clone)]
pub struct NodeIdentity {
    inner: Arc<Inner>,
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

impl NodeIdentity {
    /// Generates the process key and obtains its first certificate.
    pub async fn obtain(port: &dyn IdentityPort, trust: Trust, now: SystemTime) -> Result<Self> {
        let key = NodeKey::generate()?;
        let certificate = port.obtain(&key).await?;
        Self::new(key, certificate, trust, now)
    }

    /// The chain must validate under `trust` at `now` and certify `key`.
    pub fn new(key: NodeKey, certificate: Certificate, trust: Trust, now: SystemTime) -> Result<Self> {
        let current = current(&key, &trust, certificate, now)?;
        Ok(Self {
            inner: Arc::new(Inner {
                key,
                trust,
                current: RwLock::new(current),
            }),
        })
    }

    /// Installs a renewed chain: the same key and the same names, expiring
    /// no earlier than the chain it replaces.
    pub fn install(&self, certificate: Certificate, now: SystemTime) -> Result<()> {
        let next = current(&self.inner.key, &self.inner.trust, certificate, now)?;
        let mut current = self.inner.current.write();
        if next.certified.subject() != current.certified.subject() {
            return Err(invalid("A renewal changed the certificate's names"));
        }
        if next.certified.not_after < current.certified.not_after {
            return Err(invalid("A renewal expires before the certificate it replaces"));
        }
        *current = next;
        Ok(())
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

    pub fn scope(&self) -> Scope {
        self.inner.current.read().certified.scope.clone()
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
    pub fn signer(&self) -> Arc<dyn crate::Signer> {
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
    pub fn client_config(&self, admit: Admit) -> Result<Arc<ClientConfig>> {
        let provider = Arc::clone(self.inner.trust.provider());
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(PeerVerifier {
                trust: self.inner.trust.clone(),
                admit,
            }))
            .with_client_cert_resolver(Arc::new(Resolver(self.clone())));
        Ok(Arc::new(config))
    }

    /// Mutual TLS as a server: presents this identity and requires a client
    /// certificate under the regional root that `admit` allows.
    pub fn server_config(&self, admit: Admit) -> Result<Arc<ServerConfig>> {
        let provider = Arc::clone(self.inner.trust.provider());
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .with_client_cert_verifier(Arc::new(PeerVerifier {
                trust: self.inner.trust.clone(),
                admit,
            }))
            .with_cert_resolver(Arc::new(Resolver(self.clone())));
        Ok(Arc::new(config))
    }

    pub fn server_only_config(&self) -> Result<ServerConfig> {
        ServerConfig::builder_with_provider(Arc::clone(self.inner.trust.provider()))
            .with_safe_default_protocol_versions()
            .map_err(tls_error)
            .map(|config| config.with_no_client_auth().with_cert_resolver(Arc::new(Resolver(self.clone()))))
    }

    fn rustls_key(&self) -> Arc<CertifiedKey> {
        Arc::clone(&self.inner.current.read().rustls)
    }
}

impl Trust {
    pub fn server_client_config(&self, admit: Admit) -> Result<ClientConfig> {
        ClientConfig::builder_with_provider(Arc::clone(self.provider()))
            .with_safe_default_protocol_versions()
            .map_err(tls_error)
            .map(|config| config.dangerous()
                .with_custom_certificate_verifier(Arc::new(PeerVerifier { trust: self.clone(), admit }))
                .with_no_client_auth())
    }
}

fn current(key: &NodeKey, trust: &Trust, certificate: Certificate, now: SystemTime) -> Result<Current> {
    let certified = trust.verify(certificate.chain(), now, Usage::Client)?;
    trust.verify(certificate.chain(), now, Usage::Server)?;
    if certified.key != key.digest() {
        return Err(invalid("The certificate does not certify this process's key"));
    }
    let not_before = certificate.leaf()?.not_before;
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

fn tls_error(error: rustls::Error) -> Anomaly {
    Anomaly::fault("rtdb.identity/tls", error.to_string())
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

struct PeerVerifier {
    trust: Trust,
    admit: Admit,
}

impl fmt::Debug for PeerVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("PeerVerifier").finish_non_exhaustive()
    }
}

impl PeerVerifier {
    fn check(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
        usage: Usage,
    ) -> std::result::Result<(), rustls::Error> {
        let chain: Vec<CertificateDer<'_>> = std::iter::once(end_entity.clone())
            .chain(intermediates.iter().cloned())
            .collect();
        let peer = self
            .trust
            .verify_at(&chain, now, usage)
            .map_err(|error| rustls::Error::General(error.message.unwrap_or(error.code)))?;
        if (self.admit)(&peer) {
            Ok(())
        } else {
            Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::ApplicationVerificationFailure,
            ))
        }
    }

    fn tls12(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.trust.provider().signature_verification_algorithms,
        )
    }

    fn tls13(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.trust.provider().signature_verification_algorithms,
        )
    }

    fn schemes(&self) -> Vec<SignatureScheme> {
        self.trust
            .provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

impl ServerCertVerifier for PeerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        self.check(end_entity, intermediates, now, Usage::Server)
            .map(|()| ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.tls12(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.tls13(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes()
    }
}

impl ClientCertVerifier for PeerVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> std::result::Result<ClientCertVerified, rustls::Error> {
        self.check(end_entity, intermediates, now, Usage::Client)
            .map(|()| ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.tls12(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.tls13(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes()
    }
}

/// Seconds since the epoch, for logs and metrics.
pub fn unix_seconds(instant: SystemTime) -> u64 {
    instant
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_secs())
        .unwrap_or(0)
}
