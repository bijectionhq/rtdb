//! The archive of a hosted database, for the custodian of a copy.
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_adapter_api::{data::v1 as proto, evidence::answer};
use rtdb_client_api::archive::{ArchiveError, ArchiveReply, ArchiveRequest, ArchiveSource, Delivery, ReleaseAuthority, provider};
use rtdb_trust::capability::PoolSignerSlot;
use rtdb_value::{coord::DatabaseId, error::{Anomaly, BusyKind, ConflictKind, Kind, RouteRefusal}};

use crate::{answers, database::HostedDatabase};

/// The pool whose signature a custodian accepts, as the installation admitted it.
pub struct StatingPool {
    pub cell: String,
    pub pool: String,
    pub signer: PoolSignerSlot,
}

impl StatingPool {
    /// Nothing of a reply is decoded before the pool has signed it for this very request.
    fn read(
        &self, id: DatabaseId, asked: &ArchiveRequest, sent: &proto::ObserveTransitionsRequest, reply: &proto::ObserveTransitionsReply,
    ) -> Result<ArchiveReply, ArchiveError> {
        let origin = answer::Origin { cell: &self.cell, pool: &self.pool };
        answer::verify_transitions(reply, sent, origin, &self.signer).map_err(|_| ArchiveError::Corrupt)?;
        let answered = provider::decode(asked, &reply.observation)?;
        if answered.head().basis.database_id() != id.0 { return Err(ArchiveError::Corrupt); }
        Ok(answered)
    }
}

/// The private observations of one hosted database. Its credentials grant Read, ReadProtected and Export without a scope.
///
/// The cell holds nothing for the caller after its reply, so `authority` holds the release instead.
pub struct HostedArchive {
    database: Arc<HostedDatabase>,
    pool: StatingPool,
    authority: Arc<dyn ReleaseAuthority>,
}

impl HostedArchive {
    pub fn new(database: Arc<HostedDatabase>, pool: StatingPool, authority: Arc<dyn ReleaseAuthority>) -> Self {
        Self { database, pool, authority }
    }

    /// Each send has a challenge of its own, so the reply to one never answers another.
    async fn observed(&self, asked: &ArchiveRequest, writer_epoch: u64) -> Result<ArchiveReply, ArchiveError> {
        let database = &*self.database;
        let selection = bytes::Bytes::from(provider::encode(asked)?);
        database.repeated(|| database.in_time(async {
            let mut nonce = [0; 32];
            // Without a challenge nothing is sent. The same reply could come again.
            if database.connections.effects.entropy.fill_bytes(&mut nonce).is_err() { return Ok(Err(ArchiveError::Unavailable)); }
            let sent = proto::ObserveTransitionsRequest {
                database: database.config.name.clone(), database_id: database.id_bytes(), writer_epoch: Some(writer_epoch),
                selection: selection.clone(), nonce: nonce.to_vec().into(),
            };
            let request = database.admitted(sent.clone()).await?;
            let mut client = database.connections.call(database.connections.turn());
            let reply = client.observe_transitions(request).await.map_err(answers::failed)?.into_inner();
            // A reply that is not what it says is no reason to ask again.
            Ok(self.pool.read(database.config.id, asked, &sent, &reply))
        })).await.map_err(|anomaly| refused(&anomaly))?
    }
}

#[async_trait]
impl ArchiveSource for HostedArchive {
    async fn capture(&self, request: ArchiveRequest, deliver: Delivery<'_>) -> Result<(), ArchiveError> {
        let writer_epoch = self.authority.admit(&request).await?;
        let reply = self.observed(&request, writer_epoch).await?;
        let _release = self.authority.hold(&request, &reply).await?;
        deliver(reply);
        Ok(())
    }
}

/// What a refusal of the cell means for a copy. None of these lets the copy advance.
fn refused(anomaly: &Anomaly) -> ArchiveError {
    match anomaly.kind {
        Kind::Busy(BusyKind::ErasureBehind) => ArchiveError::ClosurePending,
        Kind::Busy(BusyKind::ResourceExhausted) => ArchiveError::TooLarge,
        Kind::Forbidden(_) => ArchiveError::GrantRevoked,
        Kind::Incorrect(_) => ArchiveError::InvalidHistory,
        // Another writer answers for the database now, or another database for the address.
        Kind::Conflict(ConflictKind::WriterEpochStale) | Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. }) => {
            ArchiveError::SourceChanged
        }
        _ => ArchiveError::Unavailable,
    }
}

#[cfg(test)]
mod tests;
