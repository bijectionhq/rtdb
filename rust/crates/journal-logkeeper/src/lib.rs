use std::{io, sync::Arc, time::Duration};

use bytes::Bytes;
pub use journal_contract::reference;
pub use journal_contract::{
    BoxFuture, Epoch, Genesis, Identity, Journal, JournalError, Lsn, Page, Result, StreamId, StreamKey,
};
use signed_logkeeper::stream::{
    transport::{self, TcpTransport},
    wire::KeeperId,
    writer::{GrantCut, HistoricalPublishedCut as WitnessedCut, ObservedHead, Writer},
};

pub use journal_history::{GrantChange, ReleasedGrant, WriterGrant, WriterRoster, funding_identity};
pub use signed_logkeeper::stream::{transport::Credentials, wire::ReplayBookmark, writer::GrantOutcome};

/// Upper bound on a keeper's record payload on the installed transport.
pub const RECORD_FRAME_BYTES: u64 = signed_logkeeper::stream::codec::MAX_FRAME_BYTES as u64;

pub mod history;
pub mod text;
pub use history::{
    AuthenticatedCut, ClockBound, HistoryArchive, HistoryFrontier, HistoryInclusion, HistorySuffix, InvalidProof, JournalBinding, JournalId,
    JournalTrustAnchor, KeeperRef, QuorumClock, Survivor, Timing, VerifiedClosure, VerifiedLeaf,
};

pub fn validate_named_url(url: &str) -> io::Result<()> {
    transport::journal_url_entries(url).map(|_| ())
}

/// The writer-driven journal: the seven-verb contract over a `Writer`, with
/// signed history (`history`) and timed originals.
#[derive(Clone)]
pub struct StreamJournal {
    writer: Writer,
    anchor: JournalTrustAnchor,
    stream_quota_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetainedPrefix {
    pub head: Lsn,
    pub floor: Lsn,
    pub checkpoint: Option<Lsn>,
    pub replay: Option<ReplayBookmark>,
    pub retained_bytes: Option<u64>,
}

impl From<ObservedHead> for RetainedPrefix {
    fn from(view: ObservedHead) -> Self {
        Self { head: view.through, floor: view.first_retained, checkpoint: view.bookmark, replay: view.replay, retained_bytes: view.retained_bytes }
    }
}

/// The authenticated historical cut and an observed retention view.
/// The highest promise is an election hint and grants no serving authority.
#[derive(Clone, Debug)]
pub struct HistoricalPublishedCut {
    pub proof: AuthenticatedCut,
    pub prefix: RetainedPrefix,
    pub highest_observed_promise: Option<Epoch>,
}

impl From<WitnessedCut> for HistoricalPublishedCut {
    fn from(cut: WitnessedCut) -> Self {
        Self {
            proof: AuthenticatedCut(cut.proof),
            prefix: cut.prefix.into(),
            highest_observed_promise: cut.highest_observed_promise,
        }
    }
}

pub struct OrderedWriterCut(GrantCut);

impl OrderedWriterCut {
    pub fn historical(&self) -> HistoricalPublishedCut {
        HistoricalPublishedCut {
            proof: AuthenticatedCut(self.0.proof().clone()),
            prefix: self.0.prefix().into(),
            highest_observed_promise: None,
        }
    }

    pub fn grant(&self) -> WriterGrant { self.0.grant() }
}

impl StreamJournal {
    /// Installs named routes and verifies each keeper's identity when it connects.
    /// Call within a Tokio runtime for background proximity probes.
    pub fn connect(binding: &JournalBinding, deadline: Duration) -> io::Result<Self> {
        if binding.root_genesis.stream_id() != binding.root {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the journal binding's root stream is not the ID of its root genesis",
            ));
        }
        let credentials = Credentials::from_directory(&binding.tls_dir);
        let (transport, keepers) = TcpTransport::open(&binding.url, &credentials, deadline)?;
        Self::from_transport(transport, keepers, binding.anchor.clone()).map(|journal| journal.with_quota(binding))
    }

    fn with_quota(mut self, binding: &JournalBinding) -> Self {
        if let Some(quota) = binding.stream_quota_bytes {
            self.stream_quota_bytes = quota.get();
        }
        self
    }

    /// Opens a writer before the deployment has a root stream, which is only
    /// `rtdb multi-journal init`'s case: it mints the root genesis with this
    /// writer. Everything else connects through its binding.
    pub async fn open(
        url: &str,
        credentials: &Credentials,
        anchor: JournalTrustAnchor,
        deadline: Duration,
    ) -> io::Result<Self> {
        let entries = transport::discover(url, credentials, deadline).await?;
        let keepers = entries
            .iter()
            .map(|(keeper, _)| *keeper)
            .collect::<Vec<_>>();
        let transport = TcpTransport::new(credentials, entries, deadline)?;
        Self::from_transport(transport, keepers, anchor)
    }

    fn from_transport(
        transport: TcpTransport,
        keepers: Vec<KeeperId>,
        anchor: JournalTrustAnchor,
    ) -> io::Result<Self> {
        let writer = Writer::new(Arc::new(transport), keepers, anchor.0.clone())
            .map_err(io::Error::other)?
            // The writer clamps this to what the keepers' wire carries.
            .with_timed_original(usize::MAX);
        Ok(Self { writer, anchor, stream_quota_bytes: signed_logkeeper::stream::keeper::Limits::default().stream_quota_bytes })
    }

    /// A journal on a testing cluster, acting as `principal`.
    #[cfg(any(test, feature = "testing"))]
    pub fn for_cluster(
        cluster: &testing::Cluster,
        principal: &str,
    ) -> io::Result<Self> {
        Ok(Self {
            writer: cluster.journal(principal)?,
            anchor: JournalTrustAnchor(cluster.anchor().clone()),
            stream_quota_bytes: signed_logkeeper::stream::keeper::Limits::default().stream_quota_bytes,
        })
    }

    /// Create a new journal proposer for a distinct application residence.
    pub fn new_proposer(&self) -> Result<Self> {
        Ok(Self { writer: self.writer.new_proposer()?, ..self.clone() })
    }

    pub fn grant_actor(&self) -> [u8; 32] { self.writer.grant_actor() }

    pub fn funding_authority(&self) -> [u8; 32] { self.writer.funding_authority() }

    pub async fn stabilize_writer_grant(&self, stream: StreamId) -> Result<OrderedWriterCut> {
        self.writer.stabilize(stream).await.map(OrderedWriterCut)
    }

    pub async fn ordered_writer_cut(&self, stream: StreamId) -> Result<OrderedWriterCut> {
        self.writer.grant_cut(stream).await.map(OrderedWriterCut)
    }

    pub async fn change_writer_grant(&self, cut: &OrderedWriterCut, operation: u128, change: GrantChange) -> Result<GrantOutcome> {
        self.writer.change_grant(&cut.0, operation, change).await
    }

    pub async fn verified_writer_grant(&self, stream: StreamId) -> Result<Option<WriterGrant>> {
        self.writer.verified_grant(stream).await
    }

    pub fn stream_quota_bytes(&self) -> u64 { self.stream_quota_bytes }

    /// The anchor every proof this journal returns was verified against.
    pub fn anchor(&self) -> &JournalTrustAnchor {
        &self.anchor
    }

    pub async fn verified_failure_domains(&self, stream: StreamId) -> Result<[String; 3]> {
        self.writer.verified_failure_domains(stream).await
    }

    /// A fresh genesis for a new stream, on the newest verified roster. Its
    /// stream ID is known before any I/O. Record it before `create`.
    pub async fn genesis(&self) -> Result<Genesis> {
        self.writer.genesis().await
    }

    pub async fn namespace_genesis(&self) -> Result<Genesis> {
        self.writer.namespace_genesis().await
    }

    pub fn is_opening_namespace(genesis: &Genesis) -> bool {
        journal_history::StreamGenesis::is_namespace(genesis)
    }

    pub fn open_keyed(&self, key: StreamKey) -> BoxFuture<'_, Result<StreamId>> {
        Box::pin(self.writer.open_keyed(key))
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn fixture_namespace(cluster: &testing::Cluster, nonce: u128) -> Genesis {
        let anchor = cluster.anchor();
        journal_history::namespace_genesis(
            anchor.journal(), &Identity::from_static("urn:logkeeper:client:namespace-fixture"),
            nonce, journal_history::LinkIndex(0), &anchor.ensemble(),
        )
    }

    pub async fn release_finished_writer(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> bool {
        self.writer.release_finished_writer(stream, epoch, through).await
    }

    /// Establishes a fresh head under this writer's own sealed epoch.
    pub async fn confirm_writer_head(&self, stream: StreamId, epoch: Epoch) -> Result<Lsn> {
        self.writer.confirm_writer_head(stream, epoch).await
    }

    pub async fn settle(&self, stream: StreamId) -> Result<Lsn> {
        self.writer.settle(stream).await
    }

    /// The published head, retained floor and checkpoint from one quorum view.
    pub async fn retained_prefix(&self, stream: StreamId) -> Result<RetainedPrefix> {
        self.writer.observed_head(stream).await.map(Into::into)
    }

    /// Reads a published recovery cut and its retention metadata in one quorum view.
    pub async fn published_prefix(&self, stream: StreamId) -> Result<RetainedPrefix> {
        self.writer.published_prefix(stream).await.map(Into::into)
    }

    /// Recovers a quorum-confirmed prefix without changing the writer epoch.
    pub async fn recover_published_prefix(&self, stream: StreamId) -> Result<RetainedPrefix> {
        self.writer.recover_published_prefix(stream).await.map(Into::into)
    }

    /// Inspect an exact published cut even if current keeper promises disagree.
    pub async fn historical_published_cut(&self, stream: StreamId) -> Result<HistoricalPublishedCut> {
        self.writer.historical_published_cut(stream).await.map(Into::into)
    }

    /// Certify the read-only published prefix below an unresolved accepted tail.
    pub async fn historical_read_cut(&self, stream: StreamId) -> Result<HistoricalPublishedCut> {
        self.writer.historical_read_cut(stream).await.map(Into::into)
    }

    pub async fn grant_admission_cut(&self, stream: StreamId) -> Result<HistoricalPublishedCut> {
        self.writer.grant_admission_cut(stream).await.map(Into::into)
    }

    /// Verify a retained record against the supplied historical cut.
    pub async fn read_historical_record(&self, cut: &AuthenticatedCut, at: Lsn) -> Result<(Bytes, VerifiedLeaf)> {
        let (bytes, leaf) = self.writer.read_historical_record(&cut.0, at).await?;
        Ok((bytes, VerifiedLeaf::from(&leaf)))
    }

    pub async fn mark_replay(
        &self, stream: StreamId, epoch: Epoch, through: Lsn, announced: Lsn,
    ) -> Result<()> {
        self.writer.mark_replay(stream, epoch, through, announced).await
    }

    pub async fn trim_with_checkpoint(
        &self, stream: StreamId, epoch: Epoch, through: Lsn, announced: Lsn,
    ) -> Result<()> {
        self.writer.trim_with_bookmark(stream, epoch, through, announced).await
    }
}

impl Journal for StreamJournal {
    fn create(&self, genesis: Genesis) -> BoxFuture<'_, Result<StreamId>> {
        self.writer.create(genesis)
    }

    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, Result<Lsn>> {
        self.writer.seal(stream, epoch)
    }

    fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, Result<Lsn>> {
        self.writer.append(stream, epoch, at, records)
    }

    fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> BoxFuture<'_, Result<Page>> {
        self.writer.read(stream, from, max, wait)
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, Result<Lsn>> {
        self.writer.head(stream)
    }

    fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, Result<()>> {
        self.writer.trim(stream, epoch, through)
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, Result<()>> {
        self.writer.delete(stream)
    }
}

/// More of Logkeeper's public harness for RTDB tests, beside
/// `StreamJournal::for_cluster`.
#[cfg(any(test, feature = "testing"))]
pub mod testing {
    #[cfg(feature = "dst")]
    pub use signed_logkeeper::stream::{testing::dst, wire::KeeperId};
    pub use journal_contract::StreamId;
    pub use signed_logkeeper::stream::{
        testing::{Call, Cluster, Fault, FaultJournal, Options},
        transport::Config,
    };

    use super::JournalTrustAnchor;

    /// An anchor of another, independent journal.
    pub fn foreign_anchor(cluster: &Cluster) -> JournalTrustAnchor {
        JournalTrustAnchor(cluster.foreign_anchor())
    }

    pub fn genesis(cluster: &Cluster, nonce: u128) -> crate::Genesis {
        cluster.genesis(nonce)
    }
}

#[cfg(test)]
mod tests;
