//! The journal an activation authority's control streams live on.
//!
//! A control stream is an ordinary stream of the writer-driven journal, bound
//! by the root stream (`BindingKey::Control`). The authority needs the seven
//! verbs, the root stream's minting and, to publish lineage, the signed
//! history of what it committed.

use std::{path::Path, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_stream_journal::{
    BoxFuture, Epoch, Genesis, HistoryInclusion, Identity, Journal, JournalError,
    JournalTrustAnchor, Lsn, Page, StreamId, StreamJournal,
    reference::{FileJournal, Limits},
};
use uuid::Uuid;

use super::super::root_stream::Minting;

/// A journal that holds control streams.
pub trait ControlJournal: Minting {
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
}

impl ControlJournal for StreamJournal {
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
}

/// The root stream of a local authority file. The file holds nothing else
/// that shares its name, so the genesis is fixed.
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

impl Minting for LocalJournal {
    fn mint(&self) -> BoxFuture<'_, rtdb_stream_journal::Result<Genesis>> {
        Box::pin(async {
            Ok(Genesis::new(Bytes::copy_from_slice(
                Uuid::new_v4().as_bytes(),
            )))
        })
    }

    fn verify_root_record(
        &self, _: StreamId, _: Lsn, _: [u8; 32],
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<()>> {
        // The local journal supplies the exact committed bytes from its own file.
        Box::pin(async { Ok(()) })
    }
}

impl ControlJournal for LocalJournal {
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
