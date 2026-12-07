use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use rcgen::PublicKeyData;
use rtdb_crypto::PublicKey;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rustls::pki_types::CertificateSigningRequestDer;

use crate::{Certificate, NodeSubject};

pub const T_CERT: Duration = Duration::from_secs(24 * 60 * 60);

pub trait PlatformAttestation: Send + Sync {
    type Identity: ?Sized + Sync;

    fn subject(&self, identity: &Self::Identity) -> Result<NodeSubject>;
}

#[async_trait]
pub trait CertificateAuthority: Send + Sync {
    async fn issue(&self, csr: &[u8], subject: &NodeSubject, not_after: SystemTime) -> Result<Certificate>;
}

pub struct Issuance<A> {
    attestation: A,
}

impl<A: PlatformAttestation> Issuance<A> {
    pub fn new(attestation: A) -> Self {
        Self { attestation }
    }

    pub async fn issue(
        &self, ca: &dyn CertificateAuthority, identity: &A::Identity, csr: &[u8], now: SystemTime,
    ) -> Result<Certificate> {
        let subject = self.attestation.subject(identity)?;
        let request = rcgen::CertificateSigningRequestParams::from_der(&CertificateSigningRequestDer::from(csr))
            .map_err(|_| forbidden("The CSR is malformed or not signed by its key"))?;
        PublicKey::from_spki(&request.public_key.subject_public_key_info())
            .map_err(|_| forbidden("The CSR does not use a supported key"))?;
        let expires_at = now.checked_add(T_CERT).ok_or_else(|| forbidden("Certificate validity is outside the clock range"))?;
        ca.issue(csr, &subject, expires_at).await
    }
}

fn forbidden(message: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb.identity/issuance-refused", message)
}
