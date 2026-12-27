//! The calls of a hosted database whose answer is evidence. Each one verifies the answer before it returns, and gives the envelope
//! beside the conclusion for a caller that keeps it.
use bytes::Bytes;
use rtdb_adapter_api::{
    admin::observation::v1 as cell, v1::tables as proto,
    evidence::lineage::LineageEvidence,
};
use rtdb_client_api::evidence::{
    FloorStatement, LineageEnvelope, ErasureProof, VerifiedFloorInventory, VerifiedLineage,
    ErasureCertificate,
};
use rtdb_frame_evidence::retained::PAGE_RESTORES;
use rtdb_value::{error::{Anomaly, Kind, UnsupportedKind}};
use prost::Message as _;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidenced_w40_step;

use evidenced_w40_step::{self as step, Told, Walked};

use super::HostedDatabase;
use crate::{
    answers::{self, malformed},
    evidence::{CellTrustAnchors, EvidenceVerifier},
};

/// A restore chain that was read from the server, before anything of it is verified.
struct Walk {
    restores: Vec<cell::SealedRestore>,
    floor: Option<u64>,
}

fn told(end: cell::restore_chain_page::End) -> Told {
    use cell::restore_chain_page::End;
    match end {
        End::NextMarker(marker) => Told::Marker(marker),
        End::Birth(_) => Told::Birth,
        End::Floor(floor) => Told::Floor(floor.cut.and_then(|cut| cut.position)),
    }
}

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
    pub async fn erase_progress(&self, erasure: [u8; 16]) -> Result<ErasureCertificate, Anomaly> {
        use proto::{erase_status_reply::Outcome, erase_status_request::Bound};
        self.anchors()?;
        let message = proto::EraseStatusRequest {
            database_id: self.id_bytes(), erasure: Bytes::copy_from_slice(&erasure), database: self.config.name.clone(),
            bound: Some(Bound::AnyEpoch(proto::Empty {})),
        };
        let reply = self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.read_lookup(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            if let Some(Outcome::Refusal(refusal)) = &reply.outcome { return Err(answers::rejection(refusal)); }
            Ok(reply)
        })).await?;
        self.verifier()?.erasure_certificate(self.config.id, erasure, &ErasureProof::from_bytes(reply.encode_to_vec()))
    }

    /// What a restore can still reach, in this history and in those that a restore undid. The call needs a capability, because the
    /// pool seals nothing for a caller without one.
    pub async fn floor_inventory(&self) -> Result<(VerifiedFloorInventory, FloorStatement), Anomaly> {
        self.anchors()?;
        let stated = self.repeated(|| self.in_time(async {
            let request = self.admitted(proto::RestorableFloorsRequest { database_id: self.id_bytes() }).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.read_lookup(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::restorable_floors_reply::Outcome::Floors(floors) => Ok(floors),
                proto::restorable_floors_reply::Outcome::Refusal(refusal) => Err(answers::rejection(&refusal)),
            }
        })).await?;
        let proven = self.verifier()?.floors(self.config.id, &stated)?;
        Ok((proven, FloorStatement::from_bytes(stated.encode_to_vec())))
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

    /// Where the database comes from and which restores it went through, back to its birth or as far as the server keeps them.
    pub async fn lineage(&self) -> Result<(VerifiedLineage, LineageEnvelope), Anomaly> {
        let verifier = self.verifier()?;
        let head = self.head().await?;
        let walk = match head.last_restore {
            Some(cell::LastRestoreEvidence { sealed, frame, opening, .. }) => {
                self.restores_before(cell::SealedRestore { sealed, frame, opening }).await?
            }
            None => Walk { restores: Vec::new(), floor: None },
        };
        let evidence = LineageEvidence { birth: head.birth, restores: walk.restores, floor: walk.floor };
        let proven = verifier.descent(self.config.id, &evidence)?;
        Ok((proven, LineageEnvelope::from_bytes(evidence.encode_to_vec())))
    }

    async fn head(&self) -> Result<cell::HeadEvidence, Anomaly> {
        let message = cell::HeadsRequest {
            databases: vec![proto::HeadQuery { database_id: self.id_bytes(), incarnation_name: None }],
            writer_epoch: None, challenge: None,
        };
        self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.admin(self.connections.turn());
            let mut read = match client.heads(request).await.map_err(answers::failed)?.into_inner().outcome.ok_or_else(malformed)? {
                cell::heads_reply::Outcome::Read(read) => read,
                cell::heads_reply::Outcome::Refusal(refusal) => return Err(answers::rejection(&refusal)),
            };
            if !step::is_single(read.heads.len()) { return Err(malformed()); }
            let head = read.heads.pop().ok_or_else(malformed)?;
            answers::from_database(self.config.id, &head.database_id)?;
            if let Some(cell::head_evidence::Head::Refusal(refusal)) = &head.head { return Err(answers::rejection(refusal)); }
            Ok(head)
        })).await
    }

    /// Follows the markers back from the newest one. The marker of each page lies below the last, so the walk ends.
    async fn restores_before(&self, newest: cell::SealedRestore) -> Result<Walk, Anomaly> {
        let mut next = newest.opening.as_ref().ok_or_else(malformed)?.previous_marker;
        let mut walk = Walk { restores: vec![newest], floor: None };
        while let Some(from) = next {
            let page = self.restore_page(from).await?;
            let end = told(page.end.ok_or_else(malformed)?);
            (next, walk.floor) = match step::walked(from, page.entries.len(), PAGE_RESTORES, end) {
                Walked::On(marker) => (Some(marker), None),
                Walked::Ended(floor) => (None, floor),
                Walked::Broken => return Err(malformed()),
            };
            walk.restores.extend(page.entries);
        }
        Ok(walk)
    }

    async fn restore_page(&self, from: u64) -> Result<cell::RestoreChainPage, Anomaly> {
        self.repeated(|| self.in_time(async {
            let request = self.admitted(cell::RestoreChainRequest {
                database_id: self.id_bytes(), from_marker: Some(from), writer_epoch: None,
            }).await?;
            let mut client = self.connections.admin(self.connections.turn());
            match client.restore_chain(request).await.map_err(answers::failed)?.into_inner().outcome.ok_or_else(malformed)? {
                cell::restore_chain_reply::Outcome::Page(page) => Ok(page),
                cell::restore_chain_reply::Outcome::Refusal(refusal) => Err(answers::rejection(&refusal)),
            }
        })).await
    }
}
