//! The calls of a hosted database whose answer is evidence. Each one verifies the answer before it returns, and gives the envelope
//! beside the conclusion for a caller that keeps it.
use bytes::Bytes;
use rtdb_adapter_api::v1::tables as proto;
use rtdb_client_api::{evidence::{ErasureCertificate, ErasureProof, ErasureStatus, EvidenceSettlement}, schema::SchemaHost};
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_value::error::{Anomaly, Kind, UnsupportedKind};
use prost::Message as _;

use super::{DatabaseAccess, HostedDatabase, database_w40_step};
use crate::{
    admin::{BirthReceipt, VerifiedLineage},
    answers::{self, malformed},
    evidence::{TrustBundle, EvidenceVerifier},
};

/// Read-only custody evidence for one database under the originating handle's authority.
/// Clones retain its credentials and trust anchors.
/// Each lookup still requires admission by the cell.
/// The view exposes neither row reads nor submissions.
///
/// ```compile_fail
/// use rtdb_client::{Database, DatabaseEvidence, api::Submit};
///
/// async fn submit(evidence: &DatabaseEvidence, request: &Submit) {
///     evidence.submit(request).await;
/// }
/// ```
#[derive(Clone)]
pub struct DatabaseEvidence(DatabaseAccess);

impl DatabaseEvidence {
    /// The only database this view can ask about.
    pub fn database_id(&self) -> DatabaseId { self.0.config.id }

    /// Verify a fresh pool-signed observation and the certified birth.
    /// Requires trust anchors, whole reads and footprint access.
    pub async fn attest_lineage(&self) -> Result<VerifiedLineage, Anomaly> {
        self.0.attest_lineage().await
    }

    /// Requires trust anchors and a capability.
    /// Only verified destruction settles the named erase.
    pub async fn erasure_settlement(&self, erasure: [u8; 16]) -> Result<EvidenceSettlement<ErasureCertificate>, Anomaly> {
        self.0.erasure_settlement(erasure).await
    }
}

impl HostedDatabase {
    /// Delegate lineage and erasure verification without sharing the writable handle.
    /// The view can outlive this handle and grants no additional authority.
    pub fn evidence(&self) -> DatabaseEvidence { DatabaseEvidence(self.access.clone()) }

    /// How far the erase is that a submission named `erasure` in its answer. The call needs a capability, because the pool seals
    /// nothing for a caller without one.
    pub async fn erase_progress(&self, erasure: [u8; 16]) -> Result<ErasureProof, Anomaly> {
        Ok(self.access.erasure_certificate(erasure).await?.proof)
    }

    /// Only a verified certificate of destruction settles an erasure.
    pub async fn erasure_settlement(&self, erasure: [u8; 16]) -> Result<EvidenceSettlement<ErasureCertificate>, Anomaly> {
        self.access.erasure_settlement(erasure).await
    }

    /// A fresh, pool-signed snapshot. Requires trust anchors, whole reads and footprint access.
    pub async fn attest_lineage(&self) -> Result<VerifiedLineage, Anomaly> {
        self.access.attest_lineage().await
    }
}

impl DatabaseAccess {
    fn anchors(&self) -> Result<&TrustBundle, Anomaly> {
        self.config.evidence.as_ref().map(|evidence| &evidence.anchors).ok_or_else(|| {
            Anomaly::from_code(Kind::Unsupported(UnsupportedKind::Unsupported).code(), "The client holds no trust anchors to verify evidence by")
        })
    }

    fn verifier(&self) -> Result<EvidenceVerifier, Anomaly> {
        Ok(EvidenceVerifier::new(self.anchors()?.clone()))
    }

    async fn erasure_settlement(&self, erasure: [u8; 16]) -> Result<EvidenceSettlement<ErasureCertificate>, Anomaly> {
        Ok(settlement(self.erasure_certificate(erasure).await?))
    }

    async fn erasure_certificate(&self, erasure: [u8; 16]) -> Result<ErasureCertificate, Anomaly> {
        use proto::erase_status_reply::Outcome;
        self.anchors()?;
        let message = proto::EraseStatusRequest {
            database_id: self.id_bytes(), erasure: Bytes::copy_from_slice(&erasure), database: self.config.name.clone(),
        };
        let reply = self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.read_lookup(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            if let Some(Outcome::Refusal(refusal)) = &reply.outcome { return Err(answers::rejection(refusal)); }
            Ok(reply)
        })).await?;
        let proof = ErasureProof::from_bytes(reply.encode_to_vec());
        self.verifier()?.erasure_certificate(self.config.id, erasure, &proof)
    }

    async fn attest_lineage(&self) -> Result<VerifiedLineage, Anomaly> {
        let trust = self.anchors()?;
        let challenge = self.connections.effects.draw()?;
        let retained = self.read_retained(Some(Bytes::copy_from_slice(&challenge))).await?;
        self.verifier()?.retained_floor(&retained)?;
        let database = self.config.id;
        let admitted = rtdb_adapter_api::evidence::floors::admit_retained(&database.0, &retained).map_err(|_| malformed())?;
        let observation = retained.lineage.ok_or_else(malformed)?;
        if !database_w40_step::lineage_challenge(&observation.challenge, &challenge) { return Err(malformed()); }
        let birth = BirthReceipt::verify(database, observation.birth, trust)?;
        VerifiedLineage::observed(database, birth, Version(admitted.floor.position), observation.writer_epoch, observation.head)
    }

    pub(super) async fn read_retained(&self, lineage_challenge: Option<Bytes>) -> Result<proto::RetainedFloor, Anomaly> {
        let message = proto::RetainedFloorRequest { database_id: self.id_bytes(), lineage_challenge };
        self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.read_lookup(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::retained_floor_reply::Outcome::Retained(retained) => Ok(retained),
                proto::retained_floor_reply::Outcome::Refusal(refusal) => Err(answers::rejection(&refusal)),
            }
        })).await
    }

    /// Whether an answer about the floor has to carry a seal. A pool seals it for a capability, and has no seal for a caller that
    /// its certificate alone admits.
    async fn hears_seals(&self) -> Result<bool, Anomaly> {
        Ok(self.config.evidence.is_some() && self.config.credentials.bearer().await?.is_some())
    }

    pub(super) async fn verify_retained(&self, retained: &proto::RetainedFloor) -> Result<(), Anomaly> {
        if !self.hears_seals().await? { return Ok(()); }
        self.verifier()?.retained_floor(retained)
    }

    /// The raise stands whether or not its seal holds, so an error tells that it can have had its effect.
    pub(super) async fn verify_raise(&self, raised: &proto::RaisedFloor) -> Result<(), Anomaly> {
        let verified = async {
            if !self.hears_seals().await? { return Ok(()); }
            self.verifier()?.raised_floor(self.config.id, raised)
        };
        verified.await.map_err(Anomaly::with_prior_use_unknown)
    }
}

fn settlement(certificate: ErasureCertificate) -> EvidenceSettlement<ErasureCertificate> {
    let destroyed = match certificate.status {
        ErasureStatus::Pending => false,
        ErasureStatus::Destroyed => true,
    };
    match database_w40_step::settled_erasure(destroyed, certificate) {
        None => EvidenceSettlement::Pending,
        Some(certificate) => EvidenceSettlement::Settled(certificate),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_destruction_delivers_the_erasure_certificate_and_its_proof() {
        let mut certificate = ErasureCertificate {
            erasure_id: [3; 16], erased_at_micros: 42, status: ErasureStatus::Pending, proof: ErasureProof::from_bytes(vec![5]),
        };
        assert_eq!(settlement(certificate.clone()), EvidenceSettlement::Pending);
        certificate.status = ErasureStatus::Destroyed;
        assert_eq!(settlement(certificate.clone()), EvidenceSettlement::Settled(certificate));
    }
}
