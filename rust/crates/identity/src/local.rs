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
use rtdb_effects::WallClock;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rustls::pki_types::{CertificateDer, CertificateSigningRequestDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use time::OffsetDateTime;

use crate::{
    Certificate, Certified, IdentityPort, NodeKey, NodeSubject, SubjectCodec, Trust, Usage,
    issuance::CertificateAuthority,
};

/// Ordinary, always-compiled in-memory certificate authority bound to an injected [`WallClock`].
pub struct LocalAuthority {
    issuer: Issuer<'static, KeyPair>,
    root: CertificateDer<'static>,
    trust: Trust,
    codec: Arc<dyn SubjectCodec>,
    wall: Arc<dyn WallClock>,
    lifetime: Duration,
    serial: AtomicU64,
}

impl LocalAuthority {
    /// Builds a regional in-memory CA issuing certificates valid for `lifetime` on `wall`.
    pub fn new(
        wall: Arc<dyn WallClock>,
        lifetime: Duration,
        codec: impl SubjectCodec + 'static,
    ) -> Result<Arc<Self>> {
        let key = KeyPair::generate().map_err(fault)?;
        let mut params = CertificateParams::default();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, "rtdb local regional root");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        params.not_before = OffsetDateTime::UNIX_EPOCH;
        params.not_after =
            OffsetDateTime::from(SystemTime::UNIX_EPOCH + Duration::from_secs(1 << 36));
        params.serial_number = Some(SerialNumber::from(1u64));
        let root = params.self_signed(&key).map_err(fault)?.der().clone();
        let codec: Arc<dyn SubjectCodec> = Arc::new(codec);
        let trust = Trust::new(std::slice::from_ref(&root), Arc::clone(&codec))?;
        Ok(Arc::new(Self {
            issuer: Issuer::new(params, key),
            root,
            trust,
            codec,
            wall,
            lifetime,
            serial: AtomicU64::new(2),
        }))
    }

    pub fn trust(&self) -> Trust {
        self.trust.clone()
    }

    pub fn root(&self) -> &CertificateDer<'static> {
        &self.root
    }

    /// Issues a server certificate for the DNS `names`, chained to [`Self::root`], with its private key: the public
    /// certificate a memory cell presents to its clients, who trust the root. It is valid for as long as the root, so
    /// no clock a test moves outlives it.
    pub fn server_certificate(
        &self,
        names: Vec<String>,
    ) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
        let key = KeyPair::generate().map_err(fault)?;
        let mut params = CertificateParams::new(names).map_err(fault)?;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        params.use_authority_key_identifier_extension = true;
        params.not_before = OffsetDateTime::UNIX_EPOCH;
        params.not_after =
            OffsetDateTime::from(SystemTime::UNIX_EPOCH + Duration::from_secs(1 << 36));
        params.serial_number = Some(SerialNumber::from(
            self.serial.fetch_add(1, Ordering::SeqCst),
        ));
        let leaf = params.signed_by(&key, &self.issuer).map_err(fault)?;
        Ok((
            vec![leaf.der().clone()],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
        ))
    }

    /// Returns a passive [`IdentityPort`] bound to `subject` under this authority.
    pub fn caller(self: &Arc<Self>, subject: NodeSubject) -> LocalIdentityPort {
        LocalIdentityPort {
            authority: Arc::clone(self),
            subject,
        }
    }

    fn sign(&self, csr: &[u8], subject: &NodeSubject, not_after: SystemTime) -> Result<Certificate> {
        let request =
            CertificateSigningRequestParams::from_der(&CertificateSigningRequestDer::from(csr))
                .map_err(|_| {
                    Anomaly::new(
                        AnomalyCategory::Forbidden,
                        "rtdb.identity/invalid-certificate",
                        "The CSR is malformed or not signed by its key",
                    )
                })?;
        let mut params = CertificateParams::default();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, subject.node.to_string());
        params.subject_alt_names = self
            .codec
            .encode(subject)
            .into_iter()
            .map(|uri| Ia5String::try_from(uri).map(SanType::URI).map_err(fault))
            .collect::<Result<_>>()?;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ClientAuth,
            ExtendedKeyUsagePurpose::ServerAuth,
        ];
        params.use_authority_key_identifier_extension = true;
        params.not_before =
            OffsetDateTime::from(self.wall.now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH));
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
        subject: &NodeSubject,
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
            .saturating_add(self.authority.lifetime)
            .to_system_time()
            .unwrap_or(SystemTime::UNIX_EPOCH);
        self.authority.sign(&key.csr()?, &self.subject, not_after)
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

fn fault(error: rcgen::Error) -> Anomaly {
    Anomaly::fault("rtdb.identity/local-ca", error.to_string())
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, pki_types::ServerName};

    use super::LocalAuthority;
    use crate::UrnSubjectCodec;

    #[test]
    fn a_client_trusting_the_root_completes_a_handshake_with_a_server_certificate_for_its_name() {
        let authority = LocalAuthority::new(
            rtdb_effects::system::wall(),
            Duration::from_secs(3600),
            UrnSubjectCodec::new("urn:rtdb:test"),
        )
        .unwrap();
        let (chain, key) = authority.server_certificate(vec!["*.cell.localhost".to_owned()]).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let server = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(authority.root().clone()).unwrap();
        let client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let name = ServerName::try_from("orders.cell.localhost").unwrap();
        let mut client = ClientConnection::new(Arc::new(client), name).unwrap();
        let mut server = ServerConnection::new(Arc::new(server)).unwrap();
        for _ in 0..8 {
            let mut bytes = Vec::new();
            client.write_tls(&mut bytes).unwrap();
            server.read_tls(&mut bytes.as_slice()).unwrap();
            server.process_new_packets().unwrap();
            let mut bytes = Vec::new();
            server.write_tls(&mut bytes).unwrap();
            client.read_tls(&mut bytes.as_slice()).unwrap();
            client.process_new_packets().unwrap();
        }
        assert!(!client.is_handshaking() && !server.is_handshaking());
    }
}
