use std::{fmt, sync::Arc};

use rtdb_crypto::{ConnectionProof, KeyDigest, PublicKey};
use rustls::{
    CertificateError, DigitallySignedStruct, DistinguishedName, Error, RootCertStore, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, ServerName, UnixTime},
    server::danger::{ClientCertVerified, ClientCertVerifier},
};
use webpki::{EndEntityCert, KeyUsage, VerifiedPath};

use crate::net_step::{ClientPolicy, chain_policy, client_checks, client_mandatory, nonempty_store};

pub type PeerAdmission = Arc<dyn Fn(&CertificateDer<'_>) -> Result<(), Error> + Send + Sync>;

pub type ServerPathValidation = Arc<
    dyn Fn(&CertificateDer<'_>, &[CertificateDer<'_>], &ServerName<'_>, UnixTime) -> Result<(), Error> + Send + Sync,
>;

pub fn outbound_verifier(provider: &CryptoProvider, validate_path: ServerPathValidation) -> Arc<dyn ServerCertVerifier> {
    Arc::new(ServerVerifier { validate_path, algorithms: provider.signature_verification_algorithms })
}

pub struct PeerChainVerifier {
    roots: RootCertStore,
    provider: Arc<CryptoProvider>,
}

impl PeerChainVerifier {
    pub fn new(roots: &[CertificateDer<'_>]) -> Result<Self, Error> {
        let mut store = RootCertStore::empty();
        for root in roots {
            store.add(root.clone())?;
        }
        let roots = nonempty_store(store.roots.len(), store).ok_or(Error::NoCertificatesPresented)?;
        Ok(Self {
            roots,
            provider: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        })
    }

    pub fn root_store(&self) -> RootCertStore {
        self.roots.clone()
    }

    pub fn provider(&self) -> &Arc<CryptoProvider> {
        &self.provider
    }

    pub fn verify_client(
        &self, leaf: &CertificateDer<'_>, intermediates: &[CertificateDer<'_>], now: UnixTime,
    ) -> Result<(), Error> {
        self.verify(leaf, intermediates, now, KeyUsage::client_auth()).map(drop)
    }

    pub fn verify_server(
        &self, leaf: &CertificateDer<'_>, intermediates: &[CertificateDer<'_>],
        now: UnixTime, name: Option<&ServerName<'_>>,
    ) -> Result<(), Error> {
        let certificate = self.verify(leaf, intermediates, now, KeyUsage::server_auth())?;
        if let Some(name) = name {
            certificate.verify_is_valid_for_subject_name(name).map_err(invalid_certificate)?;
        }
        Ok(())
    }

    fn verify<'a>(
        &self, leaf: &'a CertificateDer<'a>, intermediates: &[CertificateDer<'_>], now: UnixTime, usage: KeyUsage,
    ) -> Result<EndEntityCert<'a>, Error> {
        let certificate = EndEntityCert::try_from(leaf).map_err(invalid_certificate)?;
        self.verify_path(&certificate, intermediates, now, usage)?;
        Ok(certificate)
    }

    fn verify_path<'a>(
        &'a self, certificate: &'a EndEntityCert<'a>, intermediates: &'a [CertificateDer<'a>],
        now: UnixTime, usage: KeyUsage,
    ) -> Result<VerifiedPath<'a>, Error> {
        certificate.verify_for_usage(
            self.provider.signature_verification_algorithms.all,
            &self.roots.roots,
            intermediates,
            now,
            usage,
            None,
            None,
        ).map_err(invalid_certificate)
    }

    pub fn client_verifier(self: &Arc<Self>, admission: PeerAdmission, mandatory: bool) -> Arc<dyn ClientCertVerifier> {
        Arc::new(ClientVerifier {
            policy: chain_policy((Arc::clone(self), admission), mandatory),
            algorithms: self.provider.signature_verification_algorithms,
        })
    }

    pub fn server_verifier(self: &Arc<Self>, admission: PeerAdmission) -> Arc<dyn ServerCertVerifier> {
        let chain = Arc::clone(self);
        outbound_verifier(&self.provider, Arc::new(move |leaf, intermediates, _, now| {
            chain.verify_server(leaf, intermediates, now, None)?;
            admission(leaf)
        }))
    }
}

fn invalid_certificate(error: webpki::Error) -> Error {
    Error::InvalidCertificate(CertificateError::Other(rustls::OtherError(Arc::new(error))))
}

pub fn proved_key(leaf: &CertificateDer<'_>) -> Result<KeyDigest, Error> {
    PublicKey::from_x509_der(leaf.as_ref())
        .map(|key| key.digest())
        .map_err(|_| Error::InvalidCertificate(CertificateError::BadEncoding))
}

pub fn connection_proof(peer_certificates: Option<&[CertificateDer<'_>]>) -> Result<ConnectionProof, Error> {
    match crate::net_step::peer_leaf(peer_certificates) {
        Some(leaf) => Ok(ConnectionProof::Keyed(proved_key(leaf)?)),
        None => Ok(ConnectionProof::Anonymous),
    }
}

pub fn optional_client_possession(provider: &CryptoProvider) -> Arc<dyn ClientCertVerifier> {
    Arc::new(ClientVerifier {
        policy: ClientPolicy::PossessionOnly,
        algorithms: provider.signature_verification_algorithms,
    })
}

struct ClientVerifier {
    policy: ClientPolicy<(Arc<PeerChainVerifier>, PeerAdmission)>,
    algorithms: WebPkiSupportedAlgorithms,
}

impl fmt::Debug for ClientVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("ClientVerifier").field("mandatory", &self.client_auth_mandatory()).finish_non_exhaustive()
    }
}

impl ClientCertVerifier for ClientVerifier {
    fn client_auth_mandatory(&self) -> bool {
        client_mandatory(&self.policy)
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self, leaf: &CertificateDer<'_>, intermediates: &[CertificateDer<'_>], now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        proved_key(leaf)?;
        if let Some((chain, admit)) = client_checks(&self.policy) {
            chain.verify_client(leaf, intermediates, now)?;
            admit(leaf)?;
        }
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self, message: &[u8], cert: &CertificateDer<'_>, signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(message, cert, signature, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self, message: &[u8], cert: &CertificateDer<'_>, signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(message, cert, signature, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

struct ServerVerifier {
    validate_path: ServerPathValidation,
    algorithms: WebPkiSupportedAlgorithms,
}

impl fmt::Debug for ServerVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("ServerVerifier").finish_non_exhaustive()
    }
}

impl ServerCertVerifier for ServerVerifier {
    fn verify_server_cert(
        &self, leaf: &CertificateDer<'_>, intermediates: &[CertificateDer<'_>],
        name: &ServerName<'_>, _: &[u8], now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        (self.validate_path)(leaf, intermediates, name, now)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self, message: &[u8], cert: &CertificateDer<'_>, signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(message, cert, signature, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self, message: &[u8], cert: &CertificateDer<'_>, signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(message, cert, signature, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outbound_verifier_preserves_the_path_decision_and_provider_schemes() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let allowed = ServerName::try_from("registry.test").unwrap();
        let unknown = ServerName::try_from("unknown.test").unwrap();
        let validated = allowed.clone();
        let verifier = outbound_verifier(&provider, Arc::new(move |_, _, name, _| {
            if name == &validated {
                Ok(())
            } else {
                Err(Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure))
            }
        }));
        let certificate = CertificateDer::from(&[1][..]);
        let now = UnixTime::since_unix_epoch(std::time::Duration::from_secs(1));
        assert!(verifier.verify_server_cert(&certificate, &[], &allowed, &[], now).is_ok());
        assert_eq!(
            verifier.verify_server_cert(&certificate, &[], &unknown, &[], now).unwrap_err(),
            Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure),
        );
        assert_eq!(verifier.supported_verify_schemes(), provider.signature_verification_algorithms.supported_schemes());
    }

    #[test]
    fn possession_verifier_validates_spki_and_extracts_connection_proof() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let verifier = optional_client_possession(&provider);
        assert!(!verifier.client_auth_mandatory());
        let now = UnixTime::since_unix_epoch(std::time::Duration::from_secs(1));
        let chain = [CertificateDer::from(&[1][..]), CertificateDer::from(&[2][..])];
        assert_eq!(crate::net_step::peer_leaf(Some(&chain)), Some(&chain[0]));
        assert_eq!(connection_proof(None).unwrap(), ConnectionProof::Anonymous);
        assert_eq!(connection_proof(Some(&[])).unwrap(), ConnectionProof::Anonymous);
        let invalid = CertificateDer::from(&[1, 2, 3][..]);
        assert!(verifier.verify_client_cert(&invalid, &[], now).is_err());
        assert!(connection_proof(Some(&[invalid])).is_err());
    }
}
