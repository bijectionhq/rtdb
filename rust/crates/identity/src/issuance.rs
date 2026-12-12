use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use rcgen::{PublicKeyData, SanType};
use rtdb_crypto::PublicKey;
use rtdb_value::{error::{Anomaly, Result}, names::{AvailabilityZoneId, NodeId}};
use rustls::pki_types::CertificateSigningRequestDer;
use x509_parser::{certification_request::X509CertificationRequest, prelude::FromDer};

use crate::{Certificate, NodeSubject, PoolAddress, SubjectCodec, subject::logkeeper::{KEEPERS_POOL, LogkeeperSubjectCodec, ZONE_SAN_PREFIX}};

pub const T_CERT: Duration = Duration::from_secs(24 * 60 * 60);

#[async_trait]
pub trait PlatformAttestation: Send + Sync {
    type Identity: ?Sized + Sync;

    async fn attest(&self, identity: &Self::Identity, requested_zone: Option<&AvailabilityZoneId>) -> Result<IssuableSubject>;
}

#[async_trait]
pub trait CertificateAuthority: Send + Sync {
    async fn issue(&self, csr: &[u8], subject: &IssuableSubject, not_after: SystemTime) -> Result<Certificate>;
}

/// The platform-established subject that a CA is allowed to sign.
pub struct IssuableSubject {
    subject: NodeSubject,
    keeper_zone: Option<AvailabilityZoneId>,
}

impl IssuableSubject {
    pub fn task(subject: NodeSubject) -> Result<Self> {
        if subject.scope.pool() == KEEPERS_POOL {
            return Err(forbidden("A keeper certificate requires exactly one attested AWS Availability Zone ID"));
        }
        Ok(Self { subject, keeper_zone: None })
    }

    pub fn keeper(node: NodeId, cell: &str, zone: AvailabilityZoneId) -> Result<Self> {
        let scope = PoolAddress::new(cell, KEEPERS_POOL)?;
        Ok(Self { subject: NodeSubject::member(node, scope), keeper_zone: Some(zone) })
    }

    pub fn subject(&self) -> &NodeSubject { &self.subject }

    pub fn uris(&self, codec: &dyn SubjectCodec) -> Result<Vec<String>> {
        match &self.keeper_zone {
            None => {
                let uris = codec.encode(&self.subject);
                if uris.iter().any(|uri| uri.starts_with(ZONE_SAN_PREFIX)) {
                    return Err(forbidden("Only keeper certificates may carry a zone URI"));
                }
                Ok(uris)
            }
            Some(zone) => {
                let mut uris = LogkeeperSubjectCodec.encode(&self.subject);
                uris.push(format!("{ZONE_SAN_PREFIX}{}", zone.as_str()));
                Ok(uris)
            }
        }
    }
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
        let (remaining, raw) = X509CertificationRequest::from_der(csr)
            .map_err(|_| forbidden("The CSR is malformed"))?;
        if !remaining.is_empty() || raw.certification_request_info.attributes_map().is_err() {
            return Err(forbidden("The CSR has trailing bytes or duplicate attributes"));
        }
        let request = rcgen::CertificateSigningRequestParams::from_der(&CertificateSigningRequestDer::from(csr))
            .map_err(|_| forbidden("The CSR is malformed or not signed by its key"))?;
        PublicKey::from_spki(&request.public_key.subject_public_key_info())
            .map_err(|_| forbidden("The CSR does not use a supported key"))?;
        let zone = requested_zone(&request.params.subject_alt_names)?;
        let expires_at = now.checked_add(T_CERT).ok_or_else(|| forbidden("Certificate validity is outside the clock range"))?;
        let subject = self.attestation.attest(identity, zone.as_ref()).await?;
        if subject.keeper_zone != zone {
            return Err(forbidden("Only a keeper may request exactly one zone, and it must equal its attested zone"));
        }
        ca.issue(csr, &subject, expires_at).await
    }
}

fn requested_zone(names: &[SanType]) -> Result<Option<AvailabilityZoneId>> {
    let mut zones = names.iter().filter_map(|name| match name {
        SanType::URI(uri) => uri.as_str().strip_prefix(ZONE_SAN_PREFIX),
        _ => None,
    });
    let Some(zone) = zones.next() else { return Ok(None); };
    if zones.next().is_some() {
        return Err(forbidden("The CSR repeats the keeper zone URI"));
    }
    AvailabilityZoneId::parse(zone).map(Some)
        .ok_or_else(|| forbidden("The keeper zone URI must name an AWS Availability Zone ID"))
}

fn forbidden(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::ISSUANCE_REFUSED, message)
}
