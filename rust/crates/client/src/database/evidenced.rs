//! The calls of a hosted database whose answer is evidence. Each one verifies the answer before it returns, and gives the envelope
//! beside the conclusion for a caller that keeps it.
use bytes::Bytes;
use rtdb_adapter_api::{
    cell::v1 as cell, data::v1 as proto,
    evidence::{lineage::LineageEvidence, pool_signer},
    status,
};
use rtdb_client_api::evidence::{
    DatabaseEnd, FloorStatement, LineageEnvelope, PurgeReceipt, VerifiedDatabaseEnd, VerifiedFloorInventory, VerifiedLineage,
    VerifiedPurgeReceipt,
};
use rtdb_domain::names::PoolName;
use rtdb_history::lineage::retained::PAGE_RESTORES;
use rtdb_value::{error::{Anomaly, Kind, UnavailableKind, UnsupportedKind}, timestamp::Timestamp};
use rtdb_wire::grpc::pool::target;
use prost::Message as _;
use tonic::Request;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidenced_w40_step;

use evidenced_w40_step::{self as step, Told, Walked};

use super::HostedDatabase;
use crate::{
    answers::{self, malformed}, credentials,
    evidence::{CellTrustAnchors, EvidenceVerifier, PoolKey},
};

/// How far an erase is, as the signer of the database's pool states it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EraseProgress {
    /// The rows are hidden and their bytes are still owed.
    Pending { erase_by: Timestamp },
    /// It is carried out. `receipt` is what a caller keeps to show that.
    Purged { proven: VerifiedPurgeReceipt, receipt: PurgeReceipt },
    /// It was carried out as far as RTDB can tell, and no receipt can follow. Do not count it as purged.
    Unproven,
}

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

    /// The key under which the pool of this database seals its statements now.
    ///
    /// The connection is all that vouches for it. Keep it beside the envelopes of this handle and give it to
    /// [`CellTrustAnchors::with_pool_key`] when they are read again: the pool changes its key, and nobody tells an old one.
    pub async fn pool_key(&self) -> Result<PoolKey, Anomaly> {
        let route = self.repeated(|| self.in_time(async {
            let request = self.admitted(cell::RouteRequest { database_id: self.id_bytes(), fork_reservation: None }).await?;
            let mut client = self.connections.cell(self.connections.turn());
            let reply = client.database_route(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                cell::route_reply::Outcome::Route(route) => Ok(route),
                cell::route_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
                cell::route_reply::Outcome::ForkReservation(_) => Err(malformed()),
            }
        })).await?;
        self.key_of(&PoolName::try_from(route.pool).map_err(|_| malformed())?).await
    }

    async fn key_of(&self, pool: &PoolName) -> Result<PoolKey, Anomaly> {
        let cell_name = self.anchors()?.cell().clone();
        let signer = self.repeated(|| self.in_time(async {
            let mut request = Request::new(cell::GrantRootsRequest { pool: pool.as_str().to_owned() });
            target(&mut request, pool);
            let mut client = self.connections.cell(self.connections.turn());
            match client.grant_roots(request).await.map_err(answers::failed)?.into_inner().outcome.ok_or_else(malformed)? {
                cell::grant_roots_reply::Outcome::Roots(roots) => pool_signer::of_roots(&roots),
                cell::grant_roots_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        })).await?;
        let key = PoolKey::told(cell_name, pool.clone(), signer);
        *self.learned.lock() = Some(key.clone());
        Ok(key)
    }

    /// Judges a sealed answer under the anchors and the key that this handle learned last. The pool can have changed its key
    /// since, or the database its pool, so an answer that does not hold is judged once more under the key of now.
    async fn judged<T>(
        &self, pool: Option<&PoolName>, judge: impl Fn(&EvidenceVerifier) -> Result<T, Anomaly>,
    ) -> Result<T, Anomaly> {
        let anchors = self.anchors()?;
        let held = self.learned.lock().clone();
        let held = match held {
            Some(key) => anchors.clone().with_pool_key(key)?,
            None => anchors.clone(),
        };
        if let Ok(proven) = judge(&EvidenceVerifier::new(held)) { return Ok(proven); }
        let key = match pool {
            Some(pool) => self.key_of(pool).await?,
            None => self.pool_key().await?,
        };
        judge(&EvidenceVerifier::new(anchors.clone().with_pool_key(key)?))
    }

    /// How far the erase is that a submission named `erasure` in its answer. The call needs a capability, because the pool seals
    /// nothing for a caller without one.
    pub async fn erase_progress(&self, erasure: [u8; 16]) -> Result<EraseProgress, Anomaly> {
        use proto::{erase_status_reply::Outcome, erase_status_request::Bound};
        self.anchors()?;
        let message = proto::EraseStatusRequest {
            database_id: self.id_bytes(), erasure: Bytes::copy_from_slice(&erasure), database: self.config.name.clone(),
            bound: Some(match self.config.binding.writer_epoch {
                Some(epoch) => Bound::WriterEpoch(epoch),
                None => Bound::AnyEpoch(proto::Empty {}),
            }),
        };
        let reply = self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.erase_status(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            if let Some(Outcome::Refusal(refusal)) = &reply.outcome { return Err(status::refused(refusal)); }
            Ok(reply)
        })).await?;
        let id = self.config.id;
        match reply.outcome.as_ref().ok_or_else(malformed)? {
            Outcome::Purged(_) | Outcome::Retired(_) => {
                let proven = self.judged(None, |verifier| verifier.purged(id, erasure, &reply)).await?;
                Ok(EraseProgress::Purged { proven, receipt: PurgeReceipt::from_bytes(reply.encode_to_vec()) })
            }
            Outcome::Pending(pending) => {
                self.judged(None, |verifier| verifier.unfinished_erase(id, erasure, &reply)).await?;
                Ok(EraseProgress::Pending { erase_by: Timestamp(pending.erase_by_micros) })
            }
            Outcome::Unproven(_) => {
                self.judged(None, |verifier| verifier.unfinished_erase(id, erasure, &reply)).await?;
                Ok(EraseProgress::Unproven)
            }
            Outcome::Refusal(refusal) => Err(status::refused(refusal)),
        }
    }

    /// What a restore can still reach, in this history and in those that a restore undid. The call needs a capability, because the
    /// pool seals nothing for a caller without one.
    pub async fn floor_inventory(&self) -> Result<(VerifiedFloorInventory, FloorStatement), Anomaly> {
        self.anchors()?;
        let stated = self.repeated(|| self.in_time(async {
            let request = self.admitted(proto::RestorableFloorsRequest { database_id: self.id_bytes() }).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.restorable_floors(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::restorable_floors_reply::Outcome::Floors(floors) => Ok(floors),
                proto::restorable_floors_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        })).await?;
        let proven = self.judged(None, |verifier| verifier.floors(self.config.id, &stated)).await?;
        Ok((proven, FloorStatement::from_bytes(stated.encode_to_vec())))
    }

    /// Whether an answer about the floor has to carry a seal. A pool seals it for a capability, and has no seal for a caller that
    /// its certificate alone admits.
    async fn hears_seals(&self) -> Result<bool, Anomaly> {
        Ok(self.config.evidence.is_some() && self.config.credentials.chain().await?.is_some())
    }

    pub(super) async fn verify_retained(&self, retained: &proto::RetainedFloor) -> Result<(), Anomaly> {
        if !self.hears_seals().await? { return Ok(()); }
        self.judged(None, |verifier| verifier.retained_floor(retained)).await
    }

    /// The raise stands whether or not its seal holds, so an error tells that it can have had its effect.
    pub(super) async fn verify_raise(&self, raised: &proto::RaisedFloor) -> Result<(), Anomaly> {
        let verified = async {
            if !self.hears_seals().await? { return Ok(()); }
            self.judged(None, |verifier| verifier.raised_floor(self.config.id, raised)).await
        };
        verified.await.map_err(Anomaly::with_prior_use_unknown)
    }

    /// Where the database comes from and which restores it went through, back to its birth or as far as the server keeps them.
    pub async fn lineage(&self) -> Result<(VerifiedLineage, LineageEnvelope), Anomaly> {
        let verifier = EvidenceVerifier::new(self.anchors()?.clone());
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
            writer_epoch: self.config.binding.writer_epoch, challenge: None,
        };
        self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.cell(self.connections.turn());
            let mut read = match client.heads(request).await.map_err(answers::failed)?.into_inner().outcome.ok_or_else(malformed)? {
                cell::heads_reply::Outcome::Read(read) => read,
                cell::heads_reply::Outcome::Refusal(refusal) => return Err(status::refused(&refusal)),
            };
            if !step::is_single(read.heads.len()) { return Err(malformed()); }
            let head = read.heads.pop().ok_or_else(malformed)?;
            answers::from_database(self.config.id, &head.database_id)?;
            if let Some(cell::head_evidence::Head::Refusal(refusal)) = &head.head { return Err(status::refused(refusal)); }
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
                database_id: self.id_bytes(), from_marker: Some(from), writer_epoch: self.config.binding.writer_epoch,
            }).await?;
            let mut client = self.connections.cell(self.connections.turn());
            match client.restore_chain(request).await.map_err(answers::failed)?.into_inner().outcome.ok_or_else(malformed)? {
                cell::restore_chain_reply::Outcome::Page(page) => Ok(page),
                cell::restore_chain_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        })).await
    }

    /// How the database ended, or `None` where the pool says that it lives. Only the end is signed.
    ///
    /// `pool` answers. Any pool of the cell can, and the one that served the database can be gone. `birth_key` is the feed key of
    /// the birth, where its creator named one. The statement answers this call: it carries a challenge that was drawn for it.
    pub async fn database_end(
        &self, birth_key: Option<&[u8]>, pool: &PoolName,
    ) -> Result<Option<(VerifiedDatabaseEnd, DatabaseEnd)>, Anomaly> {
        use cell::database_end_reply::Outcome;
        self.anchors()?;
        let answer = self.repeated(|| self.in_time(async {
            let mut challenge = [0; 32];
            self.connections.effects.entropy.fill_bytes(&mut challenge).map_err(|_| {
                Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "The host has no randomness")
            })?;
            let mut request = Request::new(cell::DatabaseEndRequest {
                database_id: self.id_bytes(), birth_key: Bytes::copy_from_slice(birth_key.unwrap_or_default()),
                challenge: Bytes::copy_from_slice(&challenge),
            });
            credentials::admit(&mut request, self.config.credentials.chain().await?.as_ref());
            target(&mut request, pool);
            let mut client = self.connections.cell(self.connections.turn());
            let reply = client.database_end(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                Outcome::Statement(statement) => Ok(Some((statement, challenge))),
                Outcome::NotEnded(_) => Ok(None),
                Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        })).await?;
        let Some((statement, challenge)) = answer else { return Ok(None) };
        let proven = self.judged(Some(pool), |verifier| {
            verifier.ended(self.config.id, birth_key, &statement, Some(challenge))
        }).await?;
        Ok(Some((proven, DatabaseEnd::from_bytes(statement.to_vec()))))
    }
}
