//! The calls of a hosted database whose answer is evidence. Each one verifies the answer before it returns, and gives the envelope
//! beside the conclusion for a caller that keeps it.
use bytes::Bytes;
use rtdb_adapter_api::v1::tables as proto;
use rtdb_client_api::evidence::ErasureProof;
use rtdb_value::error::{Anomaly, Kind, UnsupportedKind};
use prost::Message as _;

use super::HostedDatabase;
use crate::{
    answers,
    evidence::{CellTrustAnchors, EvidenceVerifier},
};

impl HostedDatabase {
    fn anchors(&self) -> Result<&CellTrustAnchors, Anomaly> {
        self.config.evidence.as_ref().map(|evidence| &evidence.anchors).ok_or_else(|| {
            Anomaly::from_code(Kind::Unsupported(UnsupportedKind::Unsupported).code(), "The client holds no trust anchors to verify evidence by")
        })
    }

    fn verifier(&self) -> Result<EvidenceVerifier, Anomaly> {
        Ok(EvidenceVerifier::new(self.anchors()?.clone()))
    }

    /// How far the erase is that a submission named `erasure` in its answer. The call needs a capability, because the pool seals
    /// nothing for a caller without one.
    pub async fn erase_progress(&self, erasure: [u8; 16]) -> Result<ErasureProof, Anomaly> {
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
        self.verifier()?.erasure_certificate(self.config.id, erasure, &proof)?;
        Ok(proof)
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
