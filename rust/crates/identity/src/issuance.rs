use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use rcgen::{PublicKeyData, SanType};
use rtdb_crypto::PublicKey;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::{AvailabilityZoneId, NodeId}};
use rustls::pki_types::CertificateSigningRequestDer;
use x509_parser::{certification_request::X509CertificationRequest, prelude::FromDer};

use crate::{Certificate, NodeSubject, SubjectCodec, names_step};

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
        // The zone of a keeper must come from the platform, so a subject that brings its own is no task.
        if subject.zone().is_some() || names_step::placement(subject.scope.pool.kind(), subject.domain().is_some(), false).is_none() {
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
        let attested = subject.process().and_then(NodeSubject::zone);
        if !names_step::both_or_neither(attested.map(|zone| zone.as_str().as_bytes()), zone.as_ref().map(|zone| zone.as_str().as_bytes())) {
            return Err(forbidden("Only a keeper may request exactly one zone, and it must equal its attested zone"));
        }
        ca.issue(csr, &subject, expires_at).await
    }
}

fn requested_zone(names: &[SanType]) -> Result<Option<AvailabilityZoneId>> {
    let uris: Vec<&[u8]> = names.iter().filter_map(|name| match name {
        SanType::URI(uri) => Some(uri.as_str().as_bytes()),
        _ => None,
    }).collect();
    let asked = names_step::asked_zone(&uris).map_err(|_| forbidden("The CSR repeats the keeper zone URI"))?;
    asked.map(|zone| std::str::from_utf8(zone).ok().and_then(AvailabilityZoneId::parse)
        .ok_or_else(|| forbidden("The keeper zone URI must name an AWS Availability Zone ID"))).transpose()
}

fn forbidden(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::ISSUANCE_REFUSED, message)
}
