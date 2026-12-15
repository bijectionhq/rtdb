use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use rcgen::{PublicKeyData, SanType};
use rtdb_crypto::PublicKey;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::{AvailabilityZoneId, NodeId}};
use rustls::pki_types::CertificateSigningRequestDer;
use x509_parser::{certification_request::X509CertificationRequest, prelude::FromDer};

use crate::{Certificate, KEEPERS_POOL, NodeSubject, SubjectCodec};

const KEEPER_ZONE_CSR_PREFIX: &str = "urn:logkeeper:zone:";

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
#[derive(Clone)]
pub struct IssuableSubject(Subject);

#[derive(Clone)]
enum Subject {
    Process(NodeSubject),
    Operator(crate::OperatorSubject),
}

impl IssuableSubject {
    pub fn task(subject: NodeSubject) -> Result<Self> {
        if subject.scope.pool() == KEEPERS_POOL {
            return Err(forbidden("A keeper certificate requires exactly one attested AWS Availability Zone ID"));
        }
        Ok(Self(Subject::Process(subject)))
    }

    pub fn keeper(node: NodeId, cell: &str, zone: AvailabilityZoneId) -> Result<Self> {
        Ok(Self(Subject::Process(NodeSubject::keeper(node, cell, zone)?)))
    }

    pub fn operator(operator: crate::OperatorSubject) -> Self {
        Self(Subject::Operator(operator))
    }

    pub fn process(&self) -> Option<&NodeSubject> {
        match &self.0 {
            Subject::Process(subject) => Some(subject),
            Subject::Operator(_) => None,
        }
    }

    pub fn common_name(&self) -> String {
        match &self.0 {
            Subject::Process(subject) => subject.node.to_string(),
            Subject::Operator(operator) => operator.name().to_owned(),
        }
    }

    pub fn uris(&self, codec: &dyn SubjectCodec) -> Vec<String> {
        match &self.0 {
            Subject::Process(subject) => codec.encode(subject),
            Subject::Operator(operator) => vec![operator.uri()],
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
        if subject.process().and_then(NodeSubject::zone) != zone.as_ref() {
            return Err(forbidden("Only a keeper may request exactly one zone, and it must equal its attested zone"));
        }
        ca.issue(csr, &subject, expires_at).await
    }
}

fn requested_zone(names: &[SanType]) -> Result<Option<AvailabilityZoneId>> {
    let mut zones = names.iter().filter_map(|name| match name {
        SanType::URI(uri) => uri.as_str().strip_prefix(KEEPER_ZONE_CSR_PREFIX),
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
