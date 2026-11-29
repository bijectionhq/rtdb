use std::{io, sync::Arc, time::Duration};

use bytes::Bytes;
use journal_contract::{BoxFuture, Epoch, Genesis, Identity, Journal, Lsn, Page, Result, StreamId};
use journal_history::{History, LinkIndex};
use legacy_journal::ContractAsLegacy;
use stream_logkeeper::stream::{
    transport::{self, TcpTransport},
    writer::Writer,
};

pub use stream_logkeeper::stream::consensus::{ConsensusJournal, JournalConfig, authenticated};
pub use stream_logkeeper::stream::transport::Credentials;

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
// writer-driven journal proves them by history inclusion (P2).
pub use journal_history::Anchor;
pub use stream_logkeeper::stream::consensus::original::{
    TimedOriginal, TimedOriginalProof, TimedOriginalVerifier,
};
pub use stream_logkeeper::stream::wire::KeeperId;

/// The writer-driven journal: the seven-verb contract over a `Writer`.
#[derive(Clone)]
pub struct StreamJournal(Writer);

impl StreamJournal {
    /// Opens a writer on the keepers `url` names, verifying everything it
    /// acts on against `anchor`.
    pub async fn connect(
        url: &str,
        credentials: &Credentials,
        anchor: Anchor,
        deadline: Duration,
    ) -> io::Result<Self> {
        let entries = transport::discover(url, credentials, deadline).await?;
        let keepers = entries
            .iter()
            .map(|(keeper, _)| *keeper)
            .collect::<Vec<_>>();
        let transport = TcpTransport::new(credentials, entries, deadline)?;
        let writer = Writer::new(Arc::new(transport), keepers, anchor).map_err(io::Error::other)?;
        Ok(Self(writer))
    }

    /// P0 shim: removed by R1. The consensus-era trait over this journal.
    /// Each RTDB stream name maps to a fixed genesis on the anchor's
    /// ensemble; R1 records a fresh genesis in the root stream before `create`.
    pub fn legacy(&self) -> LegacyStreamJournal {
        let anchor = History::anchor(&self.0).clone();
        ContractAsLegacy::new(self.0.clone(), move |name: StreamId| {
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
        self.0.create(genesis)
    }

    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, Result<Lsn>> {
        self.0.seal(stream, epoch)
    }

    fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, Result<Lsn>> {
        self.0.append(stream, epoch, at, records)
    }

    fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> BoxFuture<'_, Result<Page>> {
        self.0.read(stream, from, max, wait)
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, Result<Lsn>> {
        self.0.head(stream)
    }

    fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, Result<()>> {
        self.0.trim(stream, epoch, through)
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, Result<()>> {
        self.0.delete(stream)
    }
}

#[cfg(test)]
mod tests;
