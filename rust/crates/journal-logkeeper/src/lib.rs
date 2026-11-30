use std::{io, sync::Arc, time::Duration};

use bytes::Bytes;
pub use journal_contract::reference;
pub use journal_contract::{
    BoxFuture, Epoch, Genesis, Identity, Journal, JournalError, Lsn, Page, Result, StreamId,
};
use signed_logkeeper::stream::{
    transport::{self, TcpTransport},
    wire::KeeperId,
    writer::Writer,
};

pub use signed_logkeeper::stream::transport::Credentials;

pub mod history;
pub mod text;
pub use history::{
    AuthenticatedCut, HistoryArchive, HistoryInclusion, InvalidProof, JournalBinding, JournalId,
    JournalTrustAnchor, KeeperRef, Survivor, Timing, VerifiedLeaf,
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

impl StreamJournal {
    /// Opens a writer on the keepers `binding.url` names with the client
    /// identity in `binding.tls_dir`, verifying everything it acts on against
    /// `binding.anchor`. The root stream is the binding's: `RootStream` owns it.
    pub async fn connect(binding: &JournalBinding, deadline: Duration) -> io::Result<Self> {
        Self::check_root(binding)?;
        let credentials = Credentials::from_directory(&binding.tls_dir);
        let journal = Self::open(&binding.url, &credentials, binding.anchor.clone(), deadline).await?;
        Ok(journal.with_quota(binding))
    }

    /// Opens known keeper routes without waiting for every keeper to answer.
    /// The transport checks each connected keeper's identity against its route,
    /// and the anchor governs the writer's verification of certified history.
    pub async fn connect_for_recovery(binding: &JournalBinding, deadline: Duration) -> io::Result<Self> {
        Self::check_root(binding)?;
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

    fn check_root(binding: &JournalBinding) -> io::Result<()> {
        if binding.root_genesis.stream_id() != binding.root {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the journal binding's root stream is not the ID of its root genesis",
            ));
        }
        validate_named_url(&binding.url)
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

    pub fn stream_quota_bytes(&self) -> u64 { self.stream_quota_bytes }

    /// The anchor every proof this journal returns was verified against.
    pub fn anchor(&self) -> &JournalTrustAnchor {
        &self.anchor
    }

    /// A fresh genesis for a new stream, on the newest verified roster. Its
    /// stream ID is known before any I/O. Record it before `create`.
    pub async fn genesis(&self) -> Result<Genesis> {
        self.writer.genesis().await
    }

    /// Establishes a fresh head under this writer's own sealed epoch.
    pub async fn confirm_writer_head(&self, stream: StreamId, epoch: Epoch) -> Result<Lsn> {
        self.writer.confirm_writer_head(stream, epoch).await
    }

    pub async fn retained_checkpoint(&self, stream: StreamId) -> Result<(Lsn, Option<Lsn>)> {
        let head = self.writer.observed_head(stream).await?;
        Ok((head.first_retained, head.bookmark))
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
