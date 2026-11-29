//! P0 shim: removed by P11.
//!
//! Logkeeper cut `journal-contract` to seven verbs (`create(genesis)`, batch
//! `append`, `seal`, `read`, `head`, `trim`, `delete`) and moved the consensus
//! keeper's sessions, checkpoints, recovery fences, `Recovered` and
//! `Unsupported` to inherent methods on `ConsensusJournal`
//! (`logkeeper::stream::consensus::legacy`). RTDB still calls that surface
//! through one trait object, so this crate restores the trait RTDB was built
//! on, unchanged:
//!
//! - [`Journal`] is the consensus-era trait. Its consensus-only methods keep
//!   their defaults (`Unsupported`, or `Unavailable` for an acknowledgement).
//! - `ConsensusJournal` implements it with its inherent methods.
//! - [`ContractAsLegacy`] serves it over any seven-verb journal: the reference
//!   journals and the writer-driven `Writer`. The reference journals take
//!   a name and create the stream from a genesis derived from it. A bound
//!   journal is addressed by real stream IDs, which the root stream's
//!   record-then-create bindings created.
//!
//! Pieces P1–P10 move every caller to the seven-verb contract and records;
//! P11 deletes this crate with the consensus keeper.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
pub use journal_contract::{BoxFuture, Epoch, Genesis, Identity, Lsn, StreamId};
use stream_logkeeper::stream::consensus::ConsensusJournal;
pub use stream_logkeeper::stream::consensus::legacy::{
    CheckpointAnchor, CheckpointCustody, CheckpointHold, CheckpointInstallation, CheckpointReceipt,
    JournalError, Page, RecoveryEntry, RecoveryFence, RecoverySource, Result, SealReceipt,
    WriterFence, WriterSessionId,
};

/// The consensus-era journal trait, as `journal-contract` defined it before
/// the seven-verb cut.
pub trait Journal: Send + Sync {
    /// Creates an empty stream. Idempotent. Refused with `Deleted` after `delete`.
    fn create(&self, stream: StreamId) -> BoxFuture<'_, Result<()>>;
    /// Fences every append under a lower epoch and returns the head.
    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, Result<Lsn>>;
    /// Commits `payload` at `at` iff `epoch` is sealed by this caller and `at` is the next LSN.
    fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        payload: Bytes,
    ) -> BoxFuture<'_, Result<Lsn>>;
    /// Commits `records` at `at`, `at + 1`, ... as the contract's batch
    /// `append` does. An error may leave a committed prefix. The default
    /// appends one record at a time, which has the same prefix guarantee.
    fn append_records(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, Result<Lsn>> {
        Box::pin(async move {
            let mut head = None;
            for (offset, payload) in records.into_iter().enumerate() {
                let at = Lsn(at.0.checked_add(offset as u64).ok_or(JournalError::Unavailable)?);
                head = Some(self.append(stream, epoch, at, payload).await?);
            }
            head.ok_or(JournalError::Unavailable)
        })
    }
    /// Reads committed records from one snapshot in `[from, from + max)`.
    fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> BoxFuture<'_, Result<Page>>;
    /// A linearizable head.
    fn head(&self, stream: StreamId) -> BoxFuture<'_, Result<Lsn>>;
    /// Discards records up to and including `through`. Only the sealed epoch may trim.
    fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, Result<()>>;
    /// Deletes the stream permanently.
    fn delete(&self, stream: StreamId) -> BoxFuture<'_, Result<()>>;

    fn create_immutable(&self, _stream: StreamId) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn require_immutable(&self, _stream: StreamId) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn seal_session(
        &self,
        _stream: StreamId,
        _expected_writer_epoch: Epoch,
        _writer_session_id: WriterSessionId,
    ) -> BoxFuture<'_, Result<SealReceipt>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn append_session_batch(
        &self,
        _fence: WriterFence,
        _first_lsn: Lsn,
        _records: Vec<Bytes>,
    ) -> BoxFuture<'_, Result<Lsn>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn trim_session(&self, _fence: WriterFence, _through: Lsn) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn trim_checkpoint(
        &self,
        _fence: WriterFence,
        _anchor: CheckpointAnchor,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn install_checkpoint(
        &self,
        _fence: WriterFence,
        _checkpoint: CheckpointInstallation,
    ) -> BoxFuture<'_, Result<CheckpointReceipt>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn selected_checkpoint(
        &self,
        _stream: StreamId,
    ) -> BoxFuture<'_, Result<Option<CheckpointReceipt>>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn retain_checkpoint(
        &self,
        _stream: StreamId,
        _hold: CheckpointHold,
    ) -> BoxFuture<'_, Result<CheckpointCustody>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn checkpoint_custody(
        &self,
        _stream: StreamId,
    ) -> BoxFuture<'_, Result<Option<CheckpointCustody>>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn release_checkpoint(
        &self,
        _stream: StreamId,
        _hold: CheckpointHold,
    ) -> BoxFuture<'_, Result<CheckpointCustody>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn read_page(
        &self,
        _stream: StreamId,
        _from: Lsn,
        _minimum_head: Lsn,
        _limit: usize,
        _wait: Duration,
    ) -> BoxFuture<'_, Result<Page>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    /// Journals without operator recovery return `Unavailable`.
    fn acknowledge_recovery(&self, _stream: StreamId) -> BoxFuture<'_, Result<Lsn>> {
        Box::pin(async { Err(JournalError::Unavailable) })
    }

    fn recovery_fence(&self, _stream: StreamId) -> BoxFuture<'_, Result<Option<RecoveryFence>>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn acknowledge_recovery_with_marker(
        &self,
        _stream: StreamId,
        _fence: RecoveryFence,
        _marker: Bytes,
    ) -> BoxFuture<'_, Result<Lsn>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }
}

/// The consensus keeper serves the whole surface through its inherent methods.
impl Journal for ConsensusJournal {
    fn create(&self, stream: StreamId) -> BoxFuture<'_, Result<()>> {
        ConsensusJournal::create(self, stream)
    }

    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, Result<Lsn>> {
        ConsensusJournal::seal(self, stream, epoch)
    }

    fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        payload: Bytes,
    ) -> BoxFuture<'_, Result<Lsn>> {
        ConsensusJournal::append(self, stream, epoch, at, payload)
    }

    fn append_records(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, Result<Lsn>> {
        let positioned = records
            .into_iter()
            .enumerate()
            .map(|(offset, payload)| (Lsn(at.0.saturating_add(offset as u64)), payload))
            .collect::<Vec<_>>();
        Box::pin(async move {
            if positioned.is_empty() {
                return Err(JournalError::Unavailable);
            }
            ConsensusJournal::append_batch(self, stream, epoch, positioned).await
        })
    }

    fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> BoxFuture<'_, Result<Page>> {
        ConsensusJournal::read(self, stream, from, max, wait)
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, Result<Lsn>> {
        ConsensusJournal::head(self, stream)
    }

    fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, Result<()>> {
        ConsensusJournal::trim(self, stream, epoch, through)
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, Result<()>> {
        ConsensusJournal::delete(self, stream)
    }

    fn create_immutable(&self, stream: StreamId) -> BoxFuture<'_, Result<()>> {
        ConsensusJournal::create_immutable(self, stream)
    }

    fn require_immutable(&self, stream: StreamId) -> BoxFuture<'_, Result<()>> {
        ConsensusJournal::require_immutable(self, stream)
    }

    fn seal_session(
        &self,
        stream: StreamId,
        expected_writer_epoch: Epoch,
        writer_session_id: WriterSessionId,
    ) -> BoxFuture<'_, Result<SealReceipt>> {
        ConsensusJournal::seal_session(self, stream, expected_writer_epoch, writer_session_id)
    }

    fn append_session_batch(
        &self,
        fence: WriterFence,
        first_lsn: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, Result<Lsn>> {
        ConsensusJournal::append_session_batch(self, fence, first_lsn, records)
    }

    fn trim_session(&self, fence: WriterFence, through: Lsn) -> BoxFuture<'_, Result<()>> {
        ConsensusJournal::trim_session(self, fence, through)
    }

    fn trim_checkpoint(
        &self,
        fence: WriterFence,
        anchor: CheckpointAnchor,
    ) -> BoxFuture<'_, Result<()>> {
        ConsensusJournal::trim_checkpoint(self, fence, anchor)
    }

    fn install_checkpoint(
        &self,
        fence: WriterFence,
        checkpoint: CheckpointInstallation,
    ) -> BoxFuture<'_, Result<CheckpointReceipt>> {
        ConsensusJournal::install_checkpoint(self, fence, checkpoint)
    }

    fn selected_checkpoint(
        &self,
        stream: StreamId,
    ) -> BoxFuture<'_, Result<Option<CheckpointReceipt>>> {
        ConsensusJournal::selected_checkpoint(self, stream)
    }

    fn retain_checkpoint(
        &self,
        stream: StreamId,
        hold: CheckpointHold,
    ) -> BoxFuture<'_, Result<CheckpointCustody>> {
        ConsensusJournal::retain_checkpoint(self, stream, hold)
    }

    fn checkpoint_custody(
        &self,
        stream: StreamId,
    ) -> BoxFuture<'_, Result<Option<CheckpointCustody>>> {
        ConsensusJournal::checkpoint_custody(self, stream)
    }

    fn release_checkpoint(
        &self,
        stream: StreamId,
        hold: CheckpointHold,
    ) -> BoxFuture<'_, Result<CheckpointCustody>> {
        ConsensusJournal::release_checkpoint(self, stream, hold)
    }

    fn read_page(
        &self,
        stream: StreamId,
        from: Lsn,
        minimum_head: Lsn,
        limit: usize,
        wait: Duration,
    ) -> BoxFuture<'_, Result<Page>> {
        ConsensusJournal::read_page(self, stream, from, minimum_head, limit, wait)
    }

    fn acknowledge_recovery(&self, stream: StreamId) -> BoxFuture<'_, Result<Lsn>> {
        Box::pin(ConsensusJournal::acknowledge_recovery(self, stream))
    }

    fn recovery_fence(&self, stream: StreamId) -> BoxFuture<'_, Result<Option<RecoveryFence>>> {
        ConsensusJournal::recovery_fence(self, stream)
    }

    fn acknowledge_recovery_with_marker(
        &self,
        stream: StreamId,
        fence: RecoveryFence,
        marker: Bytes,
    ) -> BoxFuture<'_, Result<Lsn>> {
        ConsensusJournal::acknowledge_recovery_with_marker(self, stream, fence, marker)
    }
}

type GenesisOf = Arc<dyn Fn(StreamId) -> Genesis + Send + Sync>;

/// A seven-verb journal behind the consensus-era trait. The consensus-only
/// methods keep their defaults, as they did for every non-consensus journal.
///
/// Two ways to address streams:
/// - by name, for the reference journals: each name maps to a fixed genesis
///   and the journal stream is that genesis's digest;
/// - bound: the stream is the journal's own ID, created before RTDB writes to
///   it by its root-stream binding, so `create` only confirms it exists.
#[derive(Clone)]
pub struct ContractAsLegacy<J> {
    journal: J,
    genesis: Option<GenesisOf>,
}

impl<J> ContractAsLegacy<J> {
    /// For journals that accept any genesis bytes, such as the reference journals.
    pub fn with_name_genesis(journal: J) -> Self {
        Self {
            journal,
            genesis: Some(Arc::new(|stream: StreamId| {
                Genesis::new(Bytes::copy_from_slice(&stream.0.to_be_bytes()))
            })),
        }
    }

    /// A journal whose streams RTDB reaches through root-stream bindings.
    pub fn bound(journal: J) -> Self {
        Self {
            journal,
            genesis: None,
        }
    }

    pub fn inner(&self) -> &J {
        &self.journal
    }

    /// The journal stream behind the RTDB stream.
    pub fn stream(&self, name: StreamId) -> StreamId {
        self.genesis
            .as_ref()
            .map_or(name, |genesis| genesis(name).stream_id())
    }
}

impl<J: journal_contract::Journal> Journal for ContractAsLegacy<J> {
    fn create(&self, stream: StreamId) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            match &self.genesis {
                Some(genesis) => self.journal.create(genesis(stream)).await.map(|_| ()),
                None => self.journal.head(stream).await.map(|_| ()),
            }
            .map_err(legacy_error)
        })
    }

    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, Result<Lsn>> {
        Box::pin(async move {
            self.journal
                .seal(self.stream(stream), epoch)
                .await
                .map_err(legacy_error)
        })
    }

    fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        payload: Bytes,
    ) -> BoxFuture<'_, Result<Lsn>> {
        Box::pin(async move {
            self.journal
                .append(self.stream(stream), epoch, at, vec![payload])
                .await
                .map_err(legacy_error)
        })
    }

    fn append_records(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, Result<Lsn>> {
        Box::pin(async move {
            self.journal
                .append(self.stream(stream), epoch, at, records)
                .await
                .map_err(legacy_error)
        })
    }

    fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> BoxFuture<'_, Result<Page>> {
        Box::pin(async move {
            let page = self
                .journal
                .read(self.stream(stream), from, max, wait)
                .await
                .map_err(legacy_error)?;
            Ok(Page::new(page.floor, page.records, page.head))
        })
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, Result<Lsn>> {
        Box::pin(async move {
            self.journal
                .head(self.stream(stream))
                .await
                .map_err(legacy_error)
        })
    }

    fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.journal
                .trim(self.stream(stream), epoch, through)
                .await
                .map_err(legacy_error)
        })
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.journal
                .delete(self.stream(stream))
                .await
                .map_err(legacy_error)
        })
    }
}

pub fn legacy_error(error: journal_contract::JournalError) -> JournalError {
    use journal_contract::JournalError as Contract;
    match error {
        Contract::Fenced { current } => JournalError::Fenced { current },
        Contract::Conflict { head } => JournalError::Conflict { head },
        Contract::Trimmed { floor } => JournalError::Trimmed { floor },
        Contract::TooLarge { max } => JournalError::TooLarge { max },
        Contract::Full { floor } => JournalError::Full { floor },
        Contract::NotFound => JournalError::NotFound,
        Contract::Deleted => JournalError::Deleted,
        Contract::Unavailable => JournalError::Unavailable,
        Contract::Corrupted => JournalError::Corrupted,
    }
}

/// The reference journals behind the consensus-era trait.
pub mod reference {
    use std::{io, path::Path};

    pub use journal_contract::reference::Limits;

    use super::{ContractAsLegacy, Identity, Journal};

    #[derive(Clone, Default)]
    pub struct MemoryJournal(journal_contract::reference::MemoryJournal);

    impl MemoryJournal {
        pub fn new(limits: Limits) -> Self {
            Self(journal_contract::reference::MemoryJournal::new(limits))
        }

        pub fn handle(&self, identity: Identity) -> impl Journal + use<> {
            ContractAsLegacy::with_name_genesis(self.0.handle(identity))
        }
    }

    #[derive(Clone)]
    pub struct FileJournal(journal_contract::reference::FileJournal);

    impl FileJournal {
        pub fn open(path: impl AsRef<Path>, limits: Limits) -> io::Result<Self> {
            journal_contract::reference::FileJournal::open(path, limits).map(Self)
        }

        pub fn handle(&self, identity: Identity) -> impl Journal + use<> {
            ContractAsLegacy::with_name_genesis(self.0.handle(identity))
        }
    }
}
