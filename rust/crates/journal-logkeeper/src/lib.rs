use std::{io, sync::Arc, time::Duration};

use bytes::Bytes;
pub use journal_contract::reference;
pub use journal_contract::{
    BoxFuture, Epoch, Genesis, Identity, Journal, JournalError, Lsn, Page, Result, StreamId,
};
use signed_journal_contract::{self as signed, Journal as _};
use signed_logkeeper::stream::{
    transport::{self, Credentials as SignedCredentials, TcpTransport},
    wire::KeeperId as SignedKeeperId,
    writer::Writer,
};

pub use stream_logkeeper::stream::consensus::{ConsensusJournal, JournalConfig, authenticated};
pub use stream_logkeeper::stream::transport::Credentials;

mod bridge;
pub mod history;
pub mod text;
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
}

impl StreamJournal {
    /// Opens a writer on the keepers `binding.url` names with the client
    /// identity in `binding.tls_dir`, verifying everything it acts on against
    /// `binding.anchor`. The root stream is the binding's: `RootStream` owns it.
    pub async fn connect(binding: &JournalBinding, deadline: Duration) -> io::Result<Self> {
        Self::check_root(binding)?;
        let credentials = Credentials::from_directory(&binding.tls_dir);
        Self::open(&binding.url, &credentials, binding.anchor.clone(), deadline).await
    }

    /// Opens known keeper routes without waiting for every keeper to answer.
    /// The transport checks each connected keeper's identity against its route,
    /// and the anchor governs the writer's verification of certified history.
    pub async fn connect_for_recovery(binding: &JournalBinding, deadline: Duration) -> io::Result<Self> {
        if binding.url.split(',').any(|entry| !entry.contains('@')) {
            return Self::connect(binding, deadline).await;
        }
        Self::check_root(binding)?;
        let credentials = SignedCredentials::from_directory(&binding.tls_dir);
        let (transport, keepers) = TcpTransport::open(&binding.url, &credentials, deadline)?;
        Self::from_transport(transport, keepers, binding.anchor.clone())
    }

    fn check_root(binding: &JournalBinding) -> io::Result<()> {
        if binding.root_genesis.stream_id() != binding.root {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the journal binding's root stream is not the ID of its root genesis",
            ));
        }
        Ok(())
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
        let credentials = SignedCredentials {
            certificate: credentials.certificate.clone(),
            private_key: credentials.private_key.clone(),
            ca: credentials.ca.clone(),
        };
        let entries = transport::discover(url, &credentials, deadline).await?;
        let keepers = entries
            .iter()
            .map(|(keeper, _)| *keeper)
            .collect::<Vec<_>>();
        let transport = TcpTransport::new(&credentials, entries, deadline)?;
        Self::from_transport(transport, keepers, anchor)
    }

    fn from_transport(
        transport: TcpTransport,
        keepers: Vec<SignedKeeperId>,
        anchor: JournalTrustAnchor,
    ) -> io::Result<Self> {
        let writer = Writer::new(Arc::new(transport), keepers, anchor.0.clone())
            .map_err(io::Error::other)?
            // The writer clamps this to what the keepers' wire carries.
            .with_timed_original(usize::MAX);
        Ok(Self { writer, anchor })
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
        })
    }

    /// The anchor every proof this journal returns was verified against.
    pub fn anchor(&self) -> &JournalTrustAnchor {
        &self.anchor
    }

    /// A fresh genesis for a new stream, on the newest verified roster. Its
    /// stream ID is known before any I/O. Record it before `create`.
    pub async fn genesis(&self) -> Result<Genesis> {
        self.writer.genesis().await.map(bridge::genesis).map_err(bridge::error)
    }

    /// Establishes a fresh head under this writer's own sealed epoch.
    pub async fn confirm_writer_head(&self, stream: StreamId, epoch: Epoch) -> Result<Lsn> {
        self.writer
            .confirm_writer_head(signed::StreamId(stream.0), signed::Epoch(epoch.0))
            .await
            .map(|head| Lsn(head.0))
            .map_err(bridge::error)
    }
}

impl Journal for StreamJournal {
    fn create(&self, genesis: Genesis) -> BoxFuture<'_, Result<StreamId>> {
        bridge::call(
            self.writer.create(signed::Genesis::new(genesis.as_bytes().clone())),
            |stream| StreamId(stream.0),
        )
    }

    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, Result<Lsn>> {
        bridge::call(
            self.writer.seal(signed::StreamId(stream.0), signed::Epoch(epoch.0)),
            |head| Lsn(head.0),
        )
    }

    fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, Result<Lsn>> {
        bridge::call(
            self.writer.append(
                signed::StreamId(stream.0),
                signed::Epoch(epoch.0),
                signed::Lsn(at.0),
                records,
            ),
            |head| Lsn(head.0),
        )
    }

    fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> BoxFuture<'_, Result<Page>> {
        bridge::call(
            self.writer.read(signed::StreamId(stream.0), signed::Lsn(from.0), max, wait),
            bridge::page,
        )
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, Result<Lsn>> {
        bridge::call(self.writer.head(signed::StreamId(stream.0)), |head| Lsn(head.0))
    }

    fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, Result<()>> {
        bridge::call(
            self.writer.trim(signed::StreamId(stream.0), signed::Epoch(epoch.0), signed::Lsn(through.0)),
            |()| (),
        )
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, Result<()>> {
        bridge::call(self.writer.delete(signed::StreamId(stream.0)), |()| ())
    }
}

/// More of Logkeeper's public harness for RTDB tests, beside
/// `StreamJournal::for_cluster`.
#[cfg(any(test, feature = "testing"))]
pub mod testing {
    pub use signed_journal_contract::StreamId;
    pub use signed_logkeeper::stream::{testing::{Cluster, Options}, transport::Config};

    use super::JournalTrustAnchor;

    /// An anchor of another, independent journal.
    pub fn foreign_anchor(cluster: &Cluster) -> JournalTrustAnchor {
        JournalTrustAnchor(cluster.foreign_anchor())
    }

    pub fn genesis(cluster: &Cluster, nonce: u128) -> crate::Genesis {
        crate::bridge::genesis(cluster.genesis(nonce))
    }
}

#[cfg(test)]
mod tests;
