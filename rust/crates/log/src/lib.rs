//! Passive RTDB adapter for a scoped hosted or embedded log.
//! The caller owns the recovery position and any pending append claim.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

use std::sync::Arc;

use futures::{StreamExt, stream::BoxStream};
use logkeeper::{LogBackend, ReadConsistency};
use rtdb_domain::placement::Scope;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_domain::time::{TimeOracle, TimeWindow};

mod admin;
pub mod errors;
mod frame;
mod log_address;
mod proof;
mod refusal;
mod stream;
mod writer;

pub use admin::{Admin, Operator, OperatorError, SourceId, StoreId, destruction_message};
pub use frame::{AppendBatch, Frame, FRAME_HEADER_BYTES};
pub use proof::{DurableRoot, LogCursor, LostCut, root_digest};
pub use refusal::{MutationError, StorageRefusal};
pub use rtdb_frame_evidence::commit_proof::{CommitProof, ProofKind};
pub use stream::{CommitHint, CommitPage, CommitStream, FeedCursor};
pub use writer::{AppendOutcome, Claim, Generation, RollReason, Settlement, VerifiedAppend, Writer};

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
pub trait RtdbLog: TimeOracle {
    async fn readiness(&self) -> WriteReadiness;
    async fn birth(&self, database: DatabaseId, digest: [u8; 32]) -> Result<(), MutationError>;
    async fn open_writer(&self, database: DatabaseId) -> Result<Writer, MutationError>;
    async fn adopt(&self, database: DatabaseId) -> Result<Writer, MutationError>;
    async fn state(&self, database: DatabaseId) -> Result<Option<State>, StorageRefusal>;
    async fn tip(&self, database: DatabaseId) -> Result<Lsn, StorageRefusal>;
    async fn durable_root(&self, database: DatabaseId) -> Result<Option<DurableRoot>, StorageRefusal>;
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
    max_skew_us: u64,
}

impl Adapter {
    pub fn hosted(client: logkeeper::Log, scope: &Scope, max_skew_us: u64) -> Result<Self, StorageRefusal> {
        let actual = client.log_ref_of(logkeeper::LogId(0));
        let expected = log_address::group_ref(scope);
        if actual.cluster != expected.cluster || actual.owner != expected.owner {
            return Err(StorageRefusal::Unauthorized);
        }
        Ok(Self::bind(client, max_skew_us))
    }

    pub fn bind(backend: impl LogBackend + 'static, max_skew_us: u64) -> Self {
        Self { backend: Arc::new(backend), max_skew_us }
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

impl Adapter {
    async fn sample(&self) -> Result<TimeWindow, StorageRefusal> {
        let address = self.backend.log_ref_of(logkeeper::LogId(0));
        let group = logkeeper::GroupRef { cluster: address.cluster, owner: address.owner };
        let round = self.backend.client().witness(&group).await
            .map_err(|error| error.refusal(logkeeper::Lsn(0)))?;
        let mut ahead = self.max_skew_us;
        let mut behind = self.max_skew_us;
        if round.answers.is_empty() || round.time.lo > round.time.hi {
            return Err(StorageRefusal::IntegrityFault);
        }
        for answer in round.answers {
            if !answer.clock_bounds.is_valid() { return Err(StorageRefusal::IntegrityFault); }
            ahead = ahead.max(answer.clock_bounds.max_ahead_us);
            behind = behind.max(answer.clock_bounds.max_behind_us);
        }
        TimeWindow::from_readings(round.time.lo, round.time.hi, ahead, behind).ok_or(StorageRefusal::Invalid)
    }
}

impl TimeOracle for Adapter {
    fn time_window(&self) -> futures::future::BoxFuture<'_, rtdb_value::error::Result<TimeWindow>> {
        Box::pin(async move { self.sample().await.map_err(StorageRefusal::anomaly) })
    }
}

/// Process-owned cluster configuration and renewable credentials for one owner.
/// Logkeeper supervises connections and renewal for the lifetime of the client.
#[cfg(feature = "stream")]
pub struct ClusterConnection {
    pub bootstrap: Arc<logkeeper::ClusterBootstrap>,
    pub credentials: logkeeper::NodeCredentials,
}

#[cfg(feature = "stream")]
impl ClusterConnection {
    pub async fn connect(&self, scope: &Scope, max_skew_us: u64) -> Result<Adapter, StorageRefusal> {
        let client = logkeeper::Log::connect(&self.bootstrap, self.credentials.clone()).await
            .map_err(|why| match why {
                logkeeper::ConnectError::Identity(_) => StorageRefusal::Unauthorized,
                logkeeper::ConnectError::Config(_) => StorageRefusal::Invalid,
                logkeeper::ConnectError::NoExecutor => StorageRefusal::Transient,
            })?;
        Adapter::hosted(client, scope, max_skew_us)
    }
}
