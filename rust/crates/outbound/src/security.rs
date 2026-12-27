use std::sync::Arc;

use rtdb_net::tls::validation::PeerChainVerifier;
use rtdb_value::error::{Anomaly, Result};
use rustls::ClientConfig;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, pem::PemObject};
use zeroize::Zeroizing;

/// Pinned X.509 trust anchor set (DER-encoded certificates), supplied by the caller.
/// Never uses `webpki_roots` or OpenSSL ambient stores.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrustAnchors {
    certificates_der: Vec<Vec<u8>>,
}

impl TrustAnchors {
    /// Parses explicit PEM roots and verifies that every certificate can be a trust anchor.
    pub fn from_pem(pem: &[u8]) -> Result<Self> {
        let invalid = |error: &dyn std::fmt::Display| Anomaly::from_code(crate::errors::OUTBOUND_TLS,
            format!("Invalid TLS trust anchor bundle: {error}"));
        let roots = CertificateDer::pem_slice_iter(pem).collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|error| invalid(&error))?;
        PeerChainVerifier::new(&roots).map_err(|error| invalid(&error))?;
        Self::new(roots.into_iter().map(|certificate| certificate.as_ref().to_vec()).collect())
    }

    pub fn new(certificates_der: Vec<Vec<u8>>) -> Result<Self> {
        if !crate::outbound_step::trust_anchors_non_empty(certificates_der.len()) {
            return Err(Anomaly::from_code(crate::errors::OUTBOUND_TLS, "VerifiedTls requires at least one pinned trust anchor certificate"));
        }
        Ok(Self { certificates_der })
    }
}

/// Mutual-TLS client certificate chain and PKCS#8 private key (DER-encoded, zeroed on drop).
#[derive(Clone)]
pub struct ClientIdentity {
    pub certificate_chain_der: Vec<Vec<u8>>,
    pub private_key_pkcs8_der: Zeroizing<Vec<u8>>,
}

impl std::fmt::Debug for ClientIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientIdentity")
            .field("certificates", &self.certificate_chain_der.len())
            .field("private_key", &"[redacted]")
            .finish()
    }
}

impl PartialEq for ClientIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.certificate_chain_der == other.certificate_chain_der
            && self.private_key_pkcs8_der.as_slice() == other.private_key_pkcs8_der.as_slice()
    }
}

impl Eq for ClientIdentity {}

/// Sealed outbound transport security policy.
/// `Prefer` does not exist: a connection is either verified TLS or explicit plaintext.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransportSecurity {
    VerifiedTls {
        anchors: TrustAnchors,
        /// Optional SNI / hostname override; defaults to the admitted `Destination` host.
        server_name: Option<String>,
        client_identity: Option<ClientIdentity>,
    },
    Plaintext,
}

impl TransportSecurity {
    pub const fn is_verified_tls(&self) -> bool {
        matches!(self, Self::VerifiedTls { .. })
    }

    /// Structural invariant: clear-text password / client secret auth is
    /// permitted ONLY over `VerifiedTls`.
    pub fn require_tls_for_password(&self, has_password: bool) -> Result<()> {
        if !crate::outbound_step::secret_requires_tls(has_password, self.is_verified_tls()) {
            return Err(Anomaly::from_code(crate::errors::OUTBOUND_TLS, "Password or secret authentication in clear requires VerifiedTls"));
        }
        Ok(())
    }

    pub(crate) fn foundation(&self) -> Result<Option<bijection_outbound::TransportSecurity>> {
        let Self::VerifiedTls { anchors, client_identity, .. } = self else { return Ok(None) };
        let mut roots = rustls::RootCertStore::empty();
        for der in &anchors.certificates_der {
            roots.add(CertificateDer::from(der.clone())).map_err(|e|
                Anomaly::from_code(crate::errors::OUTBOUND_TLS, format!("Invalid trust anchor: {e}")))?;
        }
        let identity = client_identity.as_ref().map(|id| bijection_outbound::ClientIdentity {
            chain: id.certificate_chain_der.iter().cloned().map(CertificateDer::from).collect(),
            key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(id.private_key_pkcs8_der.to_vec())),
        });
        Ok(Some(bijection_outbound::TransportSecurity { roots, identity }))
    }

    /// The raw protocol and tonic connectors share the foundation's TLS policy.
    pub fn build_rustls_config(&self, default_host: &str) -> Result<(Arc<ClientConfig>, ServerName<'static>)> {
        let Self::VerifiedTls { server_name, .. } = self else {
            return Err(Anomaly::from_code(crate::errors::OUTBOUND_TLS, "TLS required"));
        };
        let name = ServerName::try_from(server_name.as_deref().unwrap_or(default_host).to_owned())
            .map_err(|_| Anomaly::from_code(crate::errors::OUTBOUND_TLS, "Invalid TLS server name"))?;
        let tls = self.foundation()?.ok_or_else(|| Anomaly::from_code(crate::errors::OUTBOUND_TLS, "TLS required"))?;
        Ok((Arc::new(tls.config().map_err(crate::errors::outbound)?), name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn password_auth_requires_verified_tls_and_empty_anchors_are_refused() {
        assert_eq!(TrustAnchors::new(vec![]).unwrap_err().code.name, "rtdb/outbound-tls");
        assert!(TransportSecurity::Plaintext.require_tls_for_password(false).is_ok());
        assert_eq!(
            TransportSecurity::Plaintext.require_tls_for_password(true).unwrap_err().code.name,
            "rtdb/outbound-tls"
        );
        let tls = TransportSecurity::VerifiedTls {
            anchors: TrustAnchors::new(vec![vec![1, 2, 3]]).unwrap(),
            server_name: None,
            client_identity: None,
        };
        assert!(tls.require_tls_for_password(true).is_ok());
    }
}
