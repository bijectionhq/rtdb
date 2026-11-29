use std::{io, sync::Arc, time::Duration};

use bytes::Bytes;
use journal_history::LinkIndex;
use legacy_journal::ContractAsLegacy;
pub use journal_contract::{
    BoxFuture, Epoch, Genesis, Identity, Journal, JournalError, Lsn, Page, Result, StreamId,
};
use stream_logkeeper::stream::{
    transport::{self, TcpTransport},
    writer::Writer,
};

pub use stream_logkeeper::stream::consensus::{ConsensusJournal, JournalConfig, authenticated};
pub use stream_logkeeper::stream::transport::Credentials;

pub mod history;
pub use history::{
    AuthenticatedCut, HistoryArchive, HistoryInclusion, InvalidProof, JournalBinding, JournalId,
    JournalTrustAnchor, KeeperRef, Survivor, Timing, VerifiedLeaf,
};

/// The URL scheme that selects keeper-hosted consensus streams. The rest of
/// the URL is the absolute path of a `JournalConfig` JSON file.
pub const CONSENSUS_SCHEME: &str = "logkeeper-consensus://";

/// Opens the consensus journal named by a `logkeeper-consensus://` URL.
/// Returns `None` for any other URL.
pub fn connect_consensus(
    url: &str,
    credentials: &Credentials,
) -> Option<io::Result<ConsensusJournal>> {
    let path = url.strip_prefix(CONSENSUS_SCHEME)?;
    Some((|| {
        let path = std::path::Path::new(path);
        if !path.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a consensus journal URL names an absolute configuration path",
            ));
        }
        ConsensusJournal::new(credentials, &JournalConfig::read(path)?)
    })())
}

// P0 shim: removed by P9. Timed originals on consensus streams; the
// writer-driven journal proves them by history inclusion (`history`).
pub use stream_logkeeper::stream::consensus::original::{
    TimedOriginal, TimedOriginalProof, TimedOriginalVerifier,
};
pub use stream_logkeeper::stream::wire::KeeperId;

/// The writer-driven journal: the seven-verb contract over a `Writer`, with
/// signed history (`history`) and timed originals.
#[derive(Clone)]
pub struct StreamJournal {
    writer: Writer,
    anchor: JournalTrustAnchor,
    root: StreamId,
}

impl StreamJournal {
    /// Opens a writer on the keepers `binding.url` names with the client
    /// identity in `binding.tls_dir`, verifying everything it acts on against
    /// `binding.anchor`.
    pub async fn connect(binding: &JournalBinding, deadline: Duration) -> io::Result<Self> {
        if binding.root_genesis.stream_id() != binding.root {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the journal binding's root stream is not the ID of its root genesis",
            ));
        }
        let credentials = Credentials::from_directory(&binding.tls_dir);
        Self::open(&binding.url, &credentials, binding.anchor.clone(), binding.root, deadline).await
    }

    /// P0 shim: removed by R1. The server's binding file has no `root` until
    /// `rtdb multi-journal init` writes it, so the anchor's own journal stream
    /// stands in for the root until then.
    pub async fn connect_unbound(
        url: &str,
        credentials: &Credentials,
        anchor: JournalTrustAnchor,
        deadline: Duration,
    ) -> io::Result<Self> {
        let root = anchor.0.stream();
        Self::open(url, credentials, anchor, root, deadline).await
    }

    async fn open(
        url: &str,
        credentials: &Credentials,
        anchor: JournalTrustAnchor,
        root: StreamId,
        deadline: Duration,
    ) -> io::Result<Self> {
        let entries = transport::discover(url, credentials, deadline).await?;
        let keepers = entries
            .iter()
            .map(|(keeper, _)| *keeper)
            .collect::<Vec<_>>();
        let transport = TcpTransport::new(credentials, entries, deadline)?;
        let writer = Writer::new(Arc::new(transport), keepers, anchor.0.clone())
            .map_err(io::Error::other)?
            // The writer clamps this to what the keepers' wire carries.
            .with_timed_original(usize::MAX);
        Ok(Self { writer, anchor, root })
    }

    /// The anchor every proof this journal returns was verified against.
    pub fn anchor(&self) -> &JournalTrustAnchor {
        &self.anchor
    }

    /// The deployment's root stream, from the binding.
    pub fn root(&self) -> StreamId {
        self.root
    }

    /// P0 shim: removed by R1. The consensus-era trait over this journal.
    /// Each RTDB stream name maps to a fixed genesis on the anchor's
    /// ensemble; R1 records a fresh genesis in the root stream before `create`.
    pub fn legacy(&self) -> LegacyStreamJournal {
        let anchor = self.anchor.0.clone();
        ContractAsLegacy::new(self.writer.clone(), move |name: StreamId| {
            journal_history::genesis(
                anchor.journal(),
                &Identity::from_static(LEGACY_CREATOR),
                name.0,
                LinkIndex(0),
                &anchor.ensemble(),
            )
        })
    }
}

/// P0 shim: removed by R1.
pub type LegacyStreamJournal = ContractAsLegacy<Writer>;

/// P0 shim: removed by R1. The creator named in a legacy stream genesis.
const LEGACY_CREATOR: &str = "urn:rtdb:legacy-stream";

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

#[cfg(test)]
mod tests;
