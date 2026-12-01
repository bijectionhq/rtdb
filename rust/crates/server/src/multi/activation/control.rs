//! The journal an activation authority's control streams live on.
//!
//! The commissioned namespace certifies the first placement of a keyed
//! control stream. Reads and proofs address that stream directly.

use std::{path::Path, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_stream_journal::{
    BoxFuture, Epoch, Genesis, HistoryInclusion, Identity, Journal, JournalError,
    JournalTrustAnchor, Lsn, Page, QuorumClock, StreamId, StreamJournal, StreamKey,
    reference::{FileJournal, Limits},
};

/// A journal that holds control streams.
pub trait ControlJournal: Journal {
    fn open_keyed(&self, key: StreamKey) -> BoxFuture<'_, rtdb_stream_journal::Result<StreamId>>;

    /// The proof of the record at `at` under the cut of `size`, or `None`
    /// when the journal keeps no signed history (the local reference journal).
    fn inclusion(
        &self,
        stream: StreamId,
        at: Lsn,
        size: Lsn,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<Option<HistoryInclusion>>>;

    /// What verifies the proofs `inclusion` returns, when it returns any.
    fn anchor(&self) -> Option<&JournalTrustAnchor>;

    fn sample_clock(&self, _stream: StreamId) -> BoxFuture<'_, rtdb_stream_journal::Result<QuorumClock>> {
        Box::pin(async { Err(JournalError::Unavailable) })
    }
}

impl ControlJournal for StreamJournal {
    fn open_keyed(&self, key: StreamKey) -> BoxFuture<'_, rtdb_stream_journal::Result<StreamId>> {
        StreamJournal::open_keyed(self, key)
    }
    fn inclusion(
        &self,
        stream: StreamId,
        at: Lsn,
        size: Lsn,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<Option<HistoryInclusion>>> {
        Box::pin(async move {
            StreamJournal::inclusion(self, stream, at, size)
                .await
                .map(Some)
        })
    }

    fn anchor(&self) -> Option<&JournalTrustAnchor> {
        Some(StreamJournal::anchor(self))
    }

    fn sample_clock(&self, stream: StreamId) -> BoxFuture<'_, rtdb_stream_journal::Result<QuorumClock>> {
        Box::pin(StreamJournal::sample_clock(self, stream))
    }
}

/// The stable key namespace of a local authority file.
pub(super) fn local_root() -> Genesis {
    Genesis::new(Bytes::from_static(b"rtdb.activation.local-root"))
}

/// A single-file reference journal: the control journal of a local authority,
/// which has no keepers and so no signed history.
pub(super) struct LocalJournal(Arc<dyn Journal>);

impl LocalJournal {
    pub(super) fn open(path: &Path) -> std::io::Result<Self> {
        let file = FileJournal::open(path, Limits::default())?;
        Ok(Self(Arc::new(file.handle(Identity::from_static(
            "urn:rtdb:activation:local",
        )))))
    }
}

impl Journal for LocalJournal {
    fn create(&self, genesis: Genesis) -> BoxFuture<'_, rtdb_stream_journal::Result<StreamId>> {
        self.0.create(genesis)
    }

    fn seal(
        &self,
        stream: StreamId,
        epoch: Epoch,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<Lsn>> {
        self.0.seal(stream, epoch)
    }

    fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<Lsn>> {
        self.0.append(stream, epoch, at, records)
    }

    fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<Page>> {
        self.0.read(stream, from, max, wait)
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, rtdb_stream_journal::Result<Lsn>> {
        self.0.head(stream)
    }

    fn trim(
        &self,
        stream: StreamId,
        epoch: Epoch,
        through: Lsn,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<()>> {
        self.0.trim(stream, epoch, through)
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, rtdb_stream_journal::Result<()>> {
        self.0.delete(stream)
    }
}

impl ControlJournal for LocalJournal {
    fn open_keyed(&self, key: StreamKey) -> BoxFuture<'_, rtdb_stream_journal::Result<StreamId>> {
        let genesis = Genesis::from_opening(key, &local_root(), b"local reference journal").expect("local keyed genesis");
        self.create(genesis)
    }

    fn inclusion(
        &self,
        _: StreamId,
        _: Lsn,
        _: Lsn,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<Option<HistoryInclusion>>> {
        Box::pin(async { Ok(None) })
    }

    fn anchor(&self) -> Option<&JournalTrustAnchor> {
        None
    }
}

/// Reads the page of `[from, ...]` whose head covers `through`: the
/// contiguous page a record at `from` needs to be the committed record
/// (section 4.5). A trimmed floor is a fault for a stream nobody trims.
pub(super) async fn read_through(
    journal: &dyn Journal,
    stream: StreamId,
    from: Lsn,
    max: usize,
    through: Lsn,
    attempts: usize,
) -> rtdb_stream_journal::Result<Page> {
    for _ in 0..attempts {
        let page = journal
            .read(stream, from, max, Duration::from_millis(100))
            .await?;
        if page.head >= through && page.records.first().is_some_and(|(at, _)| *at == from) {
            return Ok(page);
        }
        if page.head >= through && from > through {
            return Ok(page);
        }
    }
    Err(JournalError::Unavailable)
}
