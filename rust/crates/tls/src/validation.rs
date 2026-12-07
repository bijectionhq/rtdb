use std::{fmt, sync::Arc};

use rustls::{
    CertificateError, DigitallySignedStruct, DistinguishedName, Error, RootCertStore, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, ServerName, UnixTime},
    server::danger::{ClientCertVerified, ClientCertVerifier},
};
use webpki::{EndEntityCert, KeyUsage};

pub type PeerAdmission = Arc<dyn Fn(&CertificateDer<'_>) -> Result<(), Error> + Send + Sync>;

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
        if store.is_empty() {
            return Err(Error::NoCertificatesPresented);
        }
        Ok(Self {
            roots: store,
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
        certificate.verify_for_usage(
            self.provider.signature_verification_algorithms.all,
            &self.roots.roots,
            intermediates,
            now,
            usage,
            None,
            None,
        ).map_err(invalid_certificate)?;
        Ok(certificate)
    }

    pub fn client_verifier(self: &Arc<Self>, admission: PeerAdmission, mandatory: bool) -> Arc<dyn ClientCertVerifier> {
        Arc::new(ClientVerifier {
            chain: Some((Arc::clone(self), admission)),
            mandatory,
            algorithms: self.provider.signature_verification_algorithms,
        })
    }

    pub fn server_verifier(self: &Arc<Self>, admission: PeerAdmission) -> Arc<dyn ServerCertVerifier> {
        Arc::new(ServerVerifier { chain: Arc::clone(self), admission })
    }
}

fn invalid_certificate(error: webpki::Error) -> Error {
    Error::InvalidCertificate(CertificateError::Other(rustls::OtherError(Arc::new(error))))
}

pub fn optional_client_possession(provider: &CryptoProvider) -> Arc<dyn ClientCertVerifier> {
    Arc::new(ClientVerifier {
        chain: None,
        mandatory: false,
        algorithms: provider.signature_verification_algorithms,
    })
}

struct ClientVerifier {
    chain: Option<(Arc<PeerChainVerifier>, PeerAdmission)>,
    mandatory: bool,
    algorithms: WebPkiSupportedAlgorithms,
}

impl fmt::Debug for ClientVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("ClientVerifier").field("mandatory", &self.mandatory).finish_non_exhaustive()
    }
}

impl ClientCertVerifier for ClientVerifier {
    fn client_auth_mandatory(&self) -> bool {
        self.mandatory
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self, leaf: &CertificateDer<'_>, intermediates: &[CertificateDer<'_>], now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        if let Some((chain, admit)) = &self.chain {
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
    chain: Arc<PeerChainVerifier>,
    admission: PeerAdmission,
}

impl fmt::Debug for ServerVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("ServerVerifier").finish_non_exhaustive()
    }
}

impl ServerCertVerifier for ServerVerifier {
    fn verify_server_cert(
        &self, leaf: &CertificateDer<'_>, intermediates: &[CertificateDer<'_>],
        _: &ServerName<'_>, _: &[u8], now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        self.chain.verify_server(leaf, intermediates, now, None)?;
        (self.admission)(leaf)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self, message: &[u8], cert: &CertificateDer<'_>, signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(message, cert, signature, &self.chain.provider.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self, message: &[u8], cert: &CertificateDer<'_>, signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(message, cert, signature, &self.chain.provider.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.chain.provider.signature_verification_algorithms.supported_schemes()
    }
}
