//! Passive RTDB adapter for a scoped hosted or embedded log.
//! The caller owns the recovery position and any pending append claim.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

use std::sync::Arc;

use adapter_step::Standing;
use futures::{StreamExt, stream::BoxStream};
use logkeeper::{LogBackend, ReadConsistency};
use port::Port;
use rtdb_domain::placement::Scope;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_domain::time::{TimeOracle, TimeWindow};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adapter_step;
mod admin;
pub mod errors;
mod frame;
mod log_address;
mod packet;
mod port;
mod proof;
mod refusal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_step;
mod stream;
#[cfg(feature = "test-support")]
pub mod test_support;
mod writer;

pub use admin::{Admin, Operator, OperatorError, SourceId, StoreAdmin, StoreId, destruction_message};
pub use errors::no_head;
pub use frame::{AppendBatch, Frame, FRAME_HEADER_BYTES};
pub use logkeeper_contract::{MAX_APPEND_BYTES, MAX_APPEND_RECORDS, SegmentId};
pub use packet::CommittedPacket;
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

/// The scoped backend supplies already bounded time, including the round trip.
/// Every request that changes a log is refused with [`StorageRefusal::Unauthorized`] unless the process is a member of the
/// pool (X-23).
pub struct Adapter {
    port: Port,
    reader: logkeeper::LogReader,
}

/// Reusable state probe bound to one database's [`logkeeper::LogReader`] and [`logkeeper::LogRef`].
/// Avoids rebuilding a reader handle and cloning cluster/owner identifiers on every state check.
#[derive(Clone)]
pub struct StateProbe {
    reader: logkeeper::LogReader,
    address: Arc<logkeeper::LogRef>,
}

fn translate_state(observed: Option<logkeeper::LogState>, expected_owner: &logkeeper::GroupId) -> Option<State> {
    let state = observed?;
    adapter_step::owned_phase(state.owner == *expected_owner, state.phase).map(public_phase)
}

fn public_phase(phase: logkeeper::Phase) -> State {
    match phase {
        logkeeper::Phase::Open { generation } => State::Writing(Generation::observed(generation.seen_at().0, generation.bytes())),
        logkeeper::Phase::Sealed { through, root } => State::Parked { through: Lsn(through.0), digest: root },
        logkeeper::Phase::Ended { through, by: logkeeper::EndedBy::Close { .. }, .. } => State::Closed { through: Lsn(through.0) },
        logkeeper::Phase::Ended { through, by: logkeeper::EndedBy::Loss, .. } => State::Lost { through: Lsn(through.0) },
    }
}

impl StateProbe {
    pub async fn state(&self) -> Result<Option<State>, StorageRefusal> {
        let observed = self.reader.state(self.address.as_ref()).await?;
        Ok(translate_state(observed, &self.address.owner))
    }
}

impl Adapter {
    /// The logs of `scope` behind keepers, for a process whose certificate states the writer's access or does not.
    #[cfg_attr(not(any(feature = "stream", feature = "test-support")), allow(dead_code, reason = "An embedded build has no keepers."))]
    fn certified(
        client: logkeeper::Log, reader: logkeeper::LogReader, scope: &Scope, states_writer: bool,
    ) -> Result<Self, StorageRefusal> {
        let actual = client.log_ref_of(logkeeper::LogId(0));
        let expected = log_address::group_ref(scope);
        if !adapter_step::serves_scope(actual.cluster == expected.cluster, actual.owner == expected.owner) {
            return Err(StorageRefusal::Unauthorized);
        }
        Ok(Self { port: Port::new(Arc::new(client), adapter_step::certified(states_writer)), reader })
    }

    /// The logs of a backend that runs in this process and that this process alone holds.
    /// A hosted client comes from [`ClusterConnection::connect`], which reads the certificate.
    pub fn bind(backend: impl LogBackend + 'static) -> Self {
        let reader = backend.reader();
        Self { port: Port::new(Arc::new(backend), Standing::InProcess), reader }
    }

    pub fn state_probe(&self, database: DatabaseId) -> StateProbe {
        StateProbe { reader: self.reader.clone(), address: Arc::new(self.address(database)) }
    }

    fn address(&self, database: DatabaseId) -> logkeeper::LogRef {
        self.port.reading().log_ref_of(log_address::log_id(database.uuid()))
    }
}

#[async_trait::async_trait]
impl RtdbLog for Adapter {
    async fn readiness(&self) -> WriteReadiness {
        let result = self.reader.health_probe().await;
        WriteReadiness {
            keepers: result.keepers.map_err(Into::into),
            heads: result.heads.map_err(Into::into),
            keys: result.keys.map_err(Into::into),
        }
    }

    async fn birth(&self, database: DatabaseId, digest: [u8; 32]) -> Result<(), MutationError> {
        self.port.changing()?.writer().birth(&self.address(database), digest).await?;
        Ok(())
    }

    async fn open_writer(&self, database: DatabaseId) -> Result<Writer, MutationError> {
        self.port.changing()?.open_writer(log_address::log_id(database.uuid())).await.map(Writer).map_err(Into::into)
    }

    async fn adopt(&self, database: DatabaseId) -> Result<Writer, MutationError> {
        self.port.changing()?.writer().adopt(&self.address(database)).await.map(Writer).map_err(Into::into)
    }

    async fn state(&self, database: DatabaseId) -> Result<Option<State>, StorageRefusal> {
        let address = self.address(database);
        let observed = self.reader.state(&address).await?;
        Ok(translate_state(observed, &address.owner))
    }

    async fn tip(&self, database: DatabaseId) -> Result<Lsn, StorageRefusal> {
        Ok(Lsn(self.reader.tip(&self.address(database)).await?.0))
    }

    async fn durable_root(&self, database: DatabaseId) -> Result<Option<DurableRoot>, StorageRefusal> {
        Ok(self.port.reading().durable_root(log_address::log_id(database.uuid())).await?.map(Into::into))
    }

    async fn settle(&self, claim: &Claim) -> Result<Settlement, StorageRefusal> {
        Ok(self.reader.settle(&claim.0).await?.into())
    }

    fn read(&self, database: DatabaseId, first: Lsn, through: Lsn) -> Result<Frames, StorageRefusal> {
        if !adapter_step::readable(first.0, through.0) { return Err(StorageRefusal::Invalid); }
        let end = logkeeper::Lsn(through.0);
        let records = self.reader.read_range(
            &self.address(database), logkeeper::Lsn(first.0)..=end, ReadConsistency::AtLeast(end),
        );
        Ok(records.map(move |item| {
            let (position, record) = item?;
            let at = Lsn(position.0);
            Ok((at, Frame::decode(database, at, record.bytes)?))
        }).boxed())
    }

    fn verify_commit_proof(&self, database: DatabaseId, proof: &CommitProof) -> Result<LogCursor, StorageRefusal> {
        proof::verify(self.port.reading(), database, proof, ProofKind::Append)
    }

    fn verify_payloads(&self, batch: &AppendBatch, proof: &CommitProof) -> Result<LogCursor, StorageRefusal> {
        proof::verify_payloads(self.port.reading(), batch, proof)
    }

    fn verify_loss(&self, database: DatabaseId, proof: &CommitProof) -> Result<LostCut, StorageRefusal> {
        let cursor = proof::verify(self.port.reading(), database, proof, ProofKind::Loss)?;
        Ok(LostCut { cursor, proof: proof.clone() })
    }

    fn commits(&self, source: SourceId) -> CommitStream {
        CommitStream { source, reader: self.port.reading().commits(logkeeper::KeeperId(source.0)) }
    }

    fn admin(&self) -> Admin { Admin(self.port.clone()) }
}

impl Adapter {
    async fn sample(&self) -> Result<TimeWindow, StorageRefusal> {
        let time = self.port.reading().trusted_time().await?;
        public_window(time)
    }
}

fn public_window(time: logkeeper::TrustedTime) -> Result<TimeWindow, StorageRefusal> {
    TimeWindow::from_bound(time.bound_us, time.skew_us).ok_or(StorageRefusal::Invalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_refused_identity_retries_as_reader() {
        use refusal_step::writer_access;
        assert_eq!(writer_access(Ok(7)), Ok(Some(7)));
        assert_eq!(writer_access::<u8>(Err(StorageRefusal::Unauthorized)), Ok(None));
        for cause in [StorageRefusal::Transient, StorageRefusal::Invalid] {
            assert_eq!(writer_access::<u8>(Err(cause)), Err(cause));
        }
    }

    #[test]
    fn a_payload_needs_both_space_and_a_representable_position() {
        use adapter_step::payload_extent;
        assert_eq!(payload_extent(u64::MAX, 0, 3, 3), Some((u64::MAX, 3)));
        assert_eq!(payload_extent(u64::MAX, 1, 3, 3), None);
        assert_eq!(payload_extent(1, 0, 3, 2), None);
    }

    #[test]
    fn a_backend_bound_is_already_adjusted_for_clock_error() {
        let window = public_window(logkeeper::TrustedTime { bound_us: 100, skew_us: 9 }).unwrap();
        assert_eq!(window.lower().bound_us(), 100);
        assert_eq!(window.lower().skew_us(), 9);
        assert_eq!(window.upper().0, 109);
        assert!(public_window(logkeeper::TrustedTime { bound_us: u64::MAX, skew_us: 0 }).is_err());
        assert!(public_window(logkeeper::TrustedTime { bound_us: 1, skew_us: u64::MAX }).is_err());
    }
}

impl TimeOracle for Adapter {
    fn time_window(&self) -> futures::future::BoxFuture<'_, rtdb_value::error::Result<TimeWindow>> {
        Box::pin(async move { self.sample().await.map_err(StorageRefusal::anomaly) })
    }
}

/// Process-owned cluster configuration and renewable credentials for one owner.
/// The deployment reloads the credentials after renewal. Logkeeper refreshes connections.
#[cfg(feature = "stream")]
pub struct ClusterConnection {
    pub bootstrap: Arc<logkeeper::ClusterBootstrap>,
    pub credentials: logkeeper::NodeCredentials,
}

#[cfg(feature = "stream")]
impl ClusterConnection {
    /// The logs of `scope`, with the right to change them only if the certificate states the writer's access (X-23).
    ///
    /// Logkeeper reads the certificate: it connects a [`logkeeper::LogWriter`] under no other role. It names the cause of a
    /// refused identity only in words. A certificate of another cluster or domain is refused again when the process connects to read.
    pub async fn connect(&self, scope: &Scope) -> Result<Adapter, StorageRefusal> {
        let probe = logkeeper::LogWriter::connect(&self.bootstrap, self.credentials.clone()).await
            .map_err(connection_error);
        if let Some(_writer) = refusal_step::writer_access(probe)? {
            let client = self.client().await?;
            let reader = client.reader();
            Adapter::certified(client, reader, scope, true)
        } else {
            self.connect_reader(scope).await
        }
    }

    async fn connect_reader(&self, scope: &Scope) -> Result<Adapter, StorageRefusal> {
        let reader = logkeeper::LogReader::connect(&self.bootstrap, self.credentials.clone()).await
            .map_err(connection_error)?;
        Adapter::certified(self.client().await?.without_maintenance(), reader, scope, false)
    }

    async fn client(&self) -> Result<logkeeper::Log, StorageRefusal> {
        logkeeper::Log::connect(&self.bootstrap, self.credentials.clone()).await.map_err(connection_error)
    }

    pub async fn admin(&self) -> Result<StoreAdmin, StorageRefusal> {
        logkeeper::Admin::connect(&self.bootstrap, self.credentials.clone()).await.map(StoreAdmin).map_err(connection_error)
    }
}

#[cfg(feature = "stream")]
fn connection_error(why: logkeeper::ConnectError) -> StorageRefusal {
    match why {
        logkeeper::ConnectError::Identity(_) => StorageRefusal::Unauthorized,
        logkeeper::ConnectError::Config(_) => StorageRefusal::Invalid,
        logkeeper::ConnectError::NoExecutor => StorageRefusal::Transient,
    }
}
