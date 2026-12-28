use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use logkeeper_pki::Sans;
use rcgen::{PublicKeyData, SanType};
use rtdb_crypto::PublicKey;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::names::AvailabilityZoneId;
use rustls::pki_types::CertificateSigningRequestDer;
use x509_parser::{certification_request::X509CertificationRequest, prelude::FromDer};

use crate::Certificate;
use rtdb_identity_records::{NodeSubject, SubjectCodec, names_step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod issuance_step;

pub const T_CERT: Duration = Duration::from_secs(issuance_step::validity_seconds());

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

type Subject = issuance_step::Subject<NodeSubject, crate::OperatorSubject>;

impl IssuableSubject {
    pub fn task(subject: NodeSubject) -> Result<Self> {
        if !rtdb_identity_records::pool_role::held_in(subject.role, subject.scope.pool.kind()) {
            return Err(forbidden("The task role does not belong to its certified pool"));
        }
        let placed = names_step::placement(subject.scope.pool.kind(), subject.domain().is_some(), false);
        if placed.is_none() {
            return Err(forbidden("The task placement does not belong to its certified pool"));
        }
        Ok(Self(Subject::Process(subject)))
    }

    pub fn operator(operator: crate::OperatorSubject) -> Self {
        Self(Subject::Operator(operator))
    }

    pub fn process(&self) -> Option<&NodeSubject> {
        issuance_step::process_of(&self.0)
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
        if !issuance_step::is_whole(remaining.len(), raw.certification_request_info.attributes_map().is_ok()) {
            return Err(forbidden("The CSR has trailing bytes or duplicate attributes"));
        }
        let request = rcgen::CertificateSigningRequestParams::from_der(&CertificateSigningRequestDer::from(csr))
            .map_err(|_| forbidden("The CSR is malformed or not signed by its key"))?;
        PublicKey::from_spki(&request.public_key.subject_public_key_info())
            .map_err(|_| forbidden("The CSR does not use a supported key"))?;
        let zone = requested_zone(&request.params.subject_alt_names)?;
        let expires_at = now.checked_add(T_CERT).ok_or_else(|| forbidden("Certificate validity is outside the clock range"))?;
        let subject = self.attestation.attest(identity, zone.as_ref()).await?;
        let subject = issuance_step::signable(subject, zone)
            .ok_or_else(|| forbidden("Only a keeper may request exactly one zone, and it must equal its attested zone"))?;
        ca.issue(csr, &subject, expires_at).await
    }
}

fn requested_zone(names: &[SanType]) -> Result<Option<AvailabilityZoneId>> {
    let uris = names.iter().filter_map(|name| match name {
        SanType::URI(uri) => Some(uri.as_str()),
        _ => None,
    });
    let asked = Sans::read(uris).map_err(|_| forbidden("The CSR repeats or misspells a Logkeeper URI"))?;
    asked.zone.map(|zone| AvailabilityZoneId::parse(&zone.to_string())
        .ok_or_else(|| forbidden("The keeper zone URI must name an AWS Availability Zone ID"))).transpose()
}

fn forbidden(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::ISSUANCE_REFUSED, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OperatorSubject, UrnSubjectCodec, local::LocalAuthority};

    struct AttestOperator;

    #[async_trait]
    impl PlatformAttestation for AttestOperator {
        type Identity = OperatorSubject;

        async fn attest(&self, identity: &OperatorSubject, _: Option<&AvailabilityZoneId>) -> Result<IssuableSubject> {
            Ok(IssuableSubject::operator(identity.clone()))
        }
    }

    #[tokio::test]
    async fn a_zone_prevents_signing_even_when_attestation_succeeds() {
        let ca = LocalAuthority::new(
            rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::wall(), T_CERT, UrnSubjectCodec::logkeeper(),
        ).unwrap();
        let issuer = Issuance::new(AttestOperator);
        let identity = OperatorSubject::new("cell-a", "alice").unwrap();
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::default();
        let plain = params.serialize_request(&key).unwrap();
        let now = SystemTime::now();
        issuer.issue(ca.as_ref(), &identity, plain.der().as_ref(), now).await.unwrap();

        params.subject_alt_names.push(SanType::URI("urn:logkeeper:zone:euw1-az1".try_into().unwrap()));
        let zoned = params.serialize_request(&key).unwrap();
        let refused = issuer.issue(ca.as_ref(), &identity, zoned.der().as_ref(), now).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::ISSUANCE_REFUSED);
    }
}
