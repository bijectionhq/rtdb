//! Passive RTDB adapter for a scoped hosted or embedded log.
//! The caller owns the recovery position and any pending append claim.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

use std::sync::Arc;

use futures::{StreamExt, stream::BoxStream};
use logkeeper::{Clock as _, LogBackend, ReadConsistency};
use rtdb_domain::placement::Scope;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_value::timestamp::Timestamp;

mod admin;
pub mod errors;
mod frame;
mod log_address;
mod proof;
mod refusal;
mod stream;
mod writer;

pub use admin::{Admin, Operator, OperatorError, SourceId, StoreId};
pub use frame::{AppendBatch, Frame, FRAME_HEADER_BYTES};
pub use proof::{DurableRoot, LogCursor, LostCut, root_digest};
pub use refusal::{MutationError, StorageRefusal};
pub use rtdb_frame_evidence::commit_proof::{CommitProof, ProofKind};
pub use stream::{CommitHint, CommitPage, CommitStream, FeedCursor};
pub use writer::{AppendOutcome, Claim, Generation, RollReason, Settlement, VerifiedAppend, Writer};

/// A conservative lower bound in microseconds. Only the authenticated clock may issue it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct TrustedTime(Timestamp);

impl TrustedTime {
    pub fn lower(self) -> Timestamp { self.0 }

    fn from_reading(reading: i64, max_ahead_us: u64) -> Result<Self, StorageRefusal> {
        let lower = reading.checked_sub_unsigned(max_ahead_us).ok_or(StorageRefusal::Invalid)?;
        Ok(Self(Timestamp(lower)))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum State {
    Writing(Generation),
    Parked { through: Lsn, digest: [u8; 32] },
    Closed { through: Lsn },
    Lost { through: Lsn },
}

pub struct WriteReadiness {
    pub keepers: Result<(), StorageRefusal>,
    pub heads: Result<(), StorageRefusal>,
    pub keys: Result<(), StorageRefusal>,
}

pub type Frames = BoxStream<'static, Result<(Lsn, Frame), StorageRefusal>>;

#[async_trait::async_trait]
pub trait RtdbLog: Send + Sync {
    async fn readiness(&self) -> WriteReadiness;
    async fn birth(&self, database: DatabaseId, digest: [u8; 32]) -> Result<(), MutationError>;
    async fn open_writer(&self, database: DatabaseId) -> Result<Writer, MutationError>;
    async fn adopt(&self, database: DatabaseId) -> Result<Writer, MutationError>;
    async fn state(&self, database: DatabaseId) -> Result<Option<State>, StorageRefusal>;
    async fn tip(&self, database: DatabaseId) -> Result<Lsn, StorageRefusal>;
    async fn durable_root(&self, database: DatabaseId) -> Result<Option<DurableRoot>, StorageRefusal>;
    async fn trusted_time(&self) -> Result<TrustedTime, StorageRefusal>;
    async fn settle(&self, claim: &Claim) -> Result<Settlement, StorageRefusal>;
    fn read(&self, database: DatabaseId, first: Lsn, through: Lsn) -> Result<Frames, StorageRefusal>;
    fn verify_commit_proof(&self, database: DatabaseId, proof: &CommitProof) -> Result<LogCursor, StorageRefusal>;
    fn verify_payloads(&self, batch: &AppendBatch, proof: &CommitProof) -> Result<LogCursor, StorageRefusal>;
    fn verify_loss(&self, database: DatabaseId, proof: &CommitProof) -> Result<LostCut, StorageRefusal>;
    fn commits(&self, source: SourceId) -> CommitStream;
    fn admin(&self) -> Admin;
}

/// The backend and immutable deployment policy are the only inputs retained across calls.
pub struct Adapter {
    backend: Arc<dyn LogBackend>,
    max_ahead_us: u64,
}

impl Adapter {
    pub fn hosted(client: logkeeper::Log, scope: &Scope, max_ahead_us: u64) -> Result<Self, StorageRefusal> {
        let actual = client.log_ref_of(logkeeper::LogId(0));
        let expected = log_address::group_ref(scope);
        if actual.cluster != expected.cluster || actual.owner != expected.owner {
            return Err(StorageRefusal::Unauthorized);
        }
        Ok(Self::bind(client, max_ahead_us))
    }

    pub fn bind(backend: impl LogBackend + 'static, max_ahead_us: u64) -> Self {
        Self { backend: Arc::new(backend), max_ahead_us }
    }

    fn address(&self, database: DatabaseId) -> logkeeper::LogRef {
        self.backend.log_ref_of(log_address::log_id(database.uuid()))
    }
}

#[async_trait::async_trait]
impl RtdbLog for Adapter {
    async fn readiness(&self) -> WriteReadiness {
        let result = self.backend.reader().health_probe().await;
        WriteReadiness {
            keepers: result.keepers.map_err(Into::into),
            heads: result.heads.map_err(Into::into),
            keys: result.keys.map_err(Into::into),
        }
    }

    async fn birth(&self, database: DatabaseId, digest: [u8; 32]) -> Result<(), MutationError> {
        self.backend.writer().birth(&self.address(database), logkeeper::Birth::empty(digest)).await?;
        Ok(())
    }

    async fn open_writer(&self, database: DatabaseId) -> Result<Writer, MutationError> {
        self.backend.open_writer(log_address::log_id(database.uuid())).await.map(Writer).map_err(Into::into)
    }

    async fn adopt(&self, database: DatabaseId) -> Result<Writer, MutationError> {
        self.backend.writer().adopt(&self.address(database)).await.map(Writer).map_err(Into::into)
    }

    async fn state(&self, database: DatabaseId) -> Result<Option<State>, StorageRefusal> {
        let observed = self.backend.reader().state(&self.address(database)).await?;
        let Some(state) = observed else { return Ok(None) };
        if state.owner != self.address(database).owner { return Ok(None); }
        Ok(Some(match state.phase {
            logkeeper::Phase::Open { generation } => State::Writing(Generation(generation)),
            logkeeper::Phase::Sealed { through, root } => State::Parked { through: Lsn(through.0), digest: root },
            logkeeper::Phase::Ended { through, by: logkeeper::EndedBy::Close { .. }, .. } => State::Closed { through: Lsn(through.0) },
            logkeeper::Phase::Ended { through, by: logkeeper::EndedBy::Loss, .. } => State::Lost { through: Lsn(through.0) },
        }))
    }

    async fn tip(&self, database: DatabaseId) -> Result<Lsn, StorageRefusal> {
        Ok(Lsn(self.backend.reader().tip(&self.address(database)).await?.0))
    }

    async fn durable_root(&self, database: DatabaseId) -> Result<Option<DurableRoot>, StorageRefusal> {
        Ok(self.backend.durable_root(log_address::log_id(database.uuid())).await?.map(Into::into))
    }

    async fn trusted_time(&self) -> Result<TrustedTime, StorageRefusal> {
        let address = self.backend.log_ref_of(logkeeper::LogId(0));
        let group = logkeeper::GroupRef { cluster: address.cluster, owner: address.owner };
        let round = self.backend.client().witness(&group).await
            .map_err(|error| error.refusal(logkeeper::Lsn(0)))?;
        TrustedTime::from_reading(round.time.lo, self.max_ahead_us)
    }

    async fn settle(&self, claim: &Claim) -> Result<Settlement, StorageRefusal> {
        Ok(self.backend.reader().settle(&claim.0).await?.into())
    }

    fn read(&self, database: DatabaseId, first: Lsn, through: Lsn) -> Result<Frames, StorageRefusal> {
        if first.0 == 0 || first > through { return Err(StorageRefusal::Invalid); }
        let end = logkeeper::Lsn(through.0);
        let records = self.backend.reader().read_range(
            &self.address(database), logkeeper::Lsn(first.0)..=end, ReadConsistency::AtLeast(end),
        );
        Ok(records.map(move |item| {
            let (position, record) = item?;
            let at = Lsn(position.0);
            Ok((at, Frame::decode(database, at, record.bytes)?))
        }).boxed())
    }

    fn verify_commit_proof(&self, database: DatabaseId, proof: &CommitProof) -> Result<LogCursor, StorageRefusal> {
        proof::verify(self.backend.as_ref(), database, proof, ProofKind::Append)
    }

    fn verify_payloads(&self, batch: &AppendBatch, proof: &CommitProof) -> Result<LogCursor, StorageRefusal> {
        proof::verify_payloads(self.backend.as_ref(), batch, proof)
    }

    fn verify_loss(&self, database: DatabaseId, proof: &CommitProof) -> Result<LostCut, StorageRefusal> {
        let cursor = proof::verify(self.backend.as_ref(), database, proof, ProofKind::Loss)?;
        Ok(LostCut { cursor, proof: proof.clone() })
    }

    fn commits(&self, source: SourceId) -> CommitStream {
        CommitStream { source, reader: self.backend.commits(logkeeper::KeeperId(source.0)) }
    }

    fn admin(&self) -> Admin { Admin(self.backend.admin()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clock_margin_is_applied_once_and_never_wraps() {
        assert_eq!(TrustedTime::from_reading(20, 7).unwrap().lower(), Timestamp(13));
        assert_eq!(TrustedTime::from_reading(i64::MIN, 1), Err(StorageRefusal::Invalid));
    }
}
