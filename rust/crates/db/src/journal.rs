use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use legacy_journal::{BoxFuture, Epoch, Journal, JournalError, Lsn, Page, StreamId, WriterFence};
use rtdb_crypt::{Context, Generation, Kms};
use rtdb_format::journal::Record;
use rtdb_stream_journal::{HistoryInclusion, StreamJournal, VerifiedLeaf};
use rtdb_tx::transact::TransactionRecord;
use rtdb_types::{Anomaly, AnomalyCategory, Result, TimedJournalCutoff, Timestamp};
use sha2::{Digest, Sha256};
use stream_logkeeper::stream::consensus::ConsensusJournal;
use uuid::Uuid;

use crate::{ActivationScope, ServingPermit, commissioning};

mod immutable;

const PAGE_SIZE: usize = 128;
/// The most records and bytes one `append` carries.
const APPEND_RECORDS: usize = 4096;
const APPEND_BYTES: usize = 4 * 1024 * 1024;
/// How long a commissioner waits for the winner of a commissioning race.
const COMMISSIONING_WAIT: Duration = Duration::from_millis(25);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimedOriginal {
    pub stream: StreamId,
    pub epoch: Epoch,
    pub at: Lsn,
    pub payload_sha256: [u8; 32],
    pub cutoff: TimedJournalCutoff,
}

impl TimedOriginal {
    fn history_request(self) -> rtdb_stream_journal::history::TimedOriginal {
        rtdb_stream_journal::history::TimedOriginal {
            stream: self.stream,
            epoch: self.epoch,
            at: self.at,
            payload_sha256: self.payload_sha256,
            exclusive_cutoff_micros: self.cutoff.before().0,
            receiver_certificate_sha256: self.cutoff.certificate_sha256(),
        }
    }
}

/// How a database creates its stream on an authenticated journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NewStream {
    /// The database settles against its lineage, so its stream is authenticated.
    Authenticated,
    Immutable,
}

impl NewStream {
    pub fn settling_lineage(lineage: bool) -> Self {
        if lineage { Self::Authenticated } else { Self::Immutable }
    }
}

/// Whether a consensus journal holds one stream as authenticated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamAuthentication {
    Authenticated,
    Missing,
    Unsupported,
}

impl StreamAuthentication {
    pub async fn of(journal: &ConsensusJournal, stream: StreamId) -> legacy_journal::Result<Self> {
        match journal.require_authenticated(stream).await {
            Ok(()) => Ok(Self::Authenticated),
            Err(JournalError::NotFound) => Ok(Self::Missing),
            Err(JournalError::Unsupported) => Ok(Self::Unsupported),
            Err(error) => Err(error),
        }
    }
}

/// The immutable journal bytes named by a timed append commitment.
pub(crate) struct PreparedTimedAppend {
    original: TimedOriginal,
    payload: Bytes,
}

impl PreparedTimedAppend {
    pub(crate) fn commitment(&self) -> TimedOriginal {
        self.original
    }

    pub(crate) fn len(&self) -> usize {
        self.payload.len()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimedOriginalProof {
    pub original: TimedOriginal,
    pub quorum_sync_at: Timestamp,
    pub evidence_sha256: [u8; 32],
}

impl TimedOriginalProof {
    fn from_history(
        journal: &StreamJournal, inclusion: &HistoryInclusion, original: TimedOriginal,
    ) -> legacy_journal::Result<Self> {
        let leaf = inclusion.verify(journal.anchor()).map_err(|_| JournalError::Corrupted)?;
        Self::from_verified_leaf(leaf, original)
    }

    pub(crate) fn from_verified_leaf(leaf: VerifiedLeaf, original: TimedOriginal) -> legacy_journal::Result<Self> {
        let timing = leaf.timing.ok_or(JournalError::Corrupted)?;
        let actual = TimedOriginal {
            stream: leaf.stream,
            epoch: leaf.writer_epoch,
            at: leaf.at,
            payload_sha256: leaf.payload_sha256,
            cutoff: TimedJournalCutoff::new(Timestamp(timing.exclusive_cutoff_micros), timing.receiver_certificate_sha256)
                .map_err(|_| JournalError::Corrupted)?,
        };
        let proof = Self { original: actual, quorum_sync_at: Timestamp(timing.quorum_sync_upper_micros),
            evidence_sha256: timing.evidence_sha256 };
        proof.verify_exact(original).map_err(|_| JournalError::Corrupted)?;
        Ok(proof)
    }

    pub(crate) fn verify_exact(self, original: TimedOriginal) -> Result<()> {
        if self.original != original || self.evidence_sha256 == [0; 32]
            || self.quorum_sync_at.0 <= 0 || self.quorum_sync_at >= original.cutoff.before()
        {
            return Err(Anomaly::fault("rtdb/timed-original-proof", "The provider returned a different timed original quorum proof"));
        }
        Ok(())
    }
}

/// Timed originals on a journal that proves them. Group commit is the
/// journal's own batch `append`.
///
/// P0 shim: removed by P9, which returns timed originals as history
/// inclusions.
pub trait JournalBatchAppender: Send + Sync {
    fn maximum_timed_original_bytes(&self) -> Option<usize> { None }

    /// Returns verified original quorum evidence for the exact sealed bytes.
    fn append_timed_original(
        &self,
        _original: TimedOriginal,
        _payload: Bytes,
    ) -> BoxFuture<'_, legacy_journal::Result<TimedOriginalProof>> {
        Box::pin(async { Err(JournalError::Unavailable) })
    }

    /// P0 shim: removed by P9, with immutable consensus streams.
    fn append_session_timed_original(
        &self,
        _fence: WriterFence,
        _original: TimedOriginal,
        _payload: Bytes,
    ) -> BoxFuture<'_, legacy_journal::Result<TimedOriginalProof>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    /// Reopens retained proofs under the original keeper identities after writer replacement.
    fn prove_timed_original(
        &self,
        _original: TimedOriginal,
    ) -> BoxFuture<'_, legacy_journal::Result<TimedOriginalProof>> {
        Box::pin(async { Err(JournalError::Unavailable) })
    }
}

#[derive(Clone)]
pub(crate) struct Stream {
    pub(crate) database: Uuid,
    /// The journal stream holding the database, as its root-stream binding
    /// recorded it.
    pub(crate) id: StreamId,
    journal: Arc<dyn Journal>,
    pub(crate) history: Option<Arc<StreamJournal>>,
    pub(crate) authenticated_journal: Option<Arc<ConsensusJournal>>,
    new_stream: NewStream,
    pub(crate) serving_authority: Option<Arc<dyn crate::ServingAuthority>>,
    pub(crate) activation_scope: Option<ActivationScope>,
    pub(crate) batch: Option<Arc<dyn JournalBatchAppender>>,
    pub(crate) kms: Arc<dyn Kms>,
    pub(crate) manifests: Arc<crate::replay::ManifestCache>,
    tail: Arc<TailPoll>,
    /// P0 shim: removed by P9. The writer session of an immutable
    /// consensus stream, which lineage recovery still uses.
    session: Option<Arc<immutable::WriterSession>>,
}

pub(crate) struct JournalAck<T> {
    pub(crate) value: T,
    pub(crate) permit: Option<ServingPermit>,
}

/// A trim position that an exact committed checkpoint announcement covers.
pub(crate) struct CertifiedCheckpoint {
    stream_id: StreamId,
    through: Lsn,
    /// P0 shim: removed by P9.
    immutable: Option<immutable::Certification>,
}

/// One journal long poll shared by every waiter of a stream: the first waiter
/// polls, the others wait for what it finds, and one of them takes over when
/// it ends without news.
#[derive(Default)]
struct TailPoll {
    polling: tokio::sync::Mutex<()>,
    /// A position the last poll found committed, published to the waiters.
    found: tokio::sync::watch::Sender<u64>,
    ended: tokio::sync::Notify,
}

/// The running poll. Ending it, including by dropping its waiter, frees the
/// poll before waking the waiters, so a woken waiter can take it over.
struct Polling<'a> {
    guard: Option<tokio::sync::MutexGuard<'a, ()>>,
    ended: &'a tokio::sync::Notify,
}

impl Drop for Polling<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        self.ended.notify_waiters();
    }
}

pub(crate) struct Entry {
    pub(crate) epoch: Epoch,
    pub(crate) generation: u64,
    pub(crate) record: Record,
}

impl Stream {
    pub(crate) fn new(database: Uuid, id: StreamId, journal: Arc<dyn Journal>, kms: Arc<dyn Kms>) -> Self {
        Self {
            database,
            id,
            journal,
            history: None,
            authenticated_journal: None,
            new_stream: NewStream::Immutable,
            serving_authority: None,
            activation_scope: None,
            batch: None,
            kms,
            manifests: Arc::default(),
            tail: Arc::default(),
            session: None,
        }
    }

    pub(crate) fn with_authenticated_journal(mut self, journal: Arc<ConsensusJournal>, new_stream: NewStream) -> Self {
        self.journal = journal.clone();
        self.authenticated_journal = Some(journal);
        self.new_stream = new_stream;
        self
    }

    pub(crate) fn with_history(mut self, journal: Arc<StreamJournal>) -> Self {
        self.journal = Arc::new(legacy_journal::ContractAsLegacy::bound((*journal).clone()));
        self.history = Some(journal);
        self
    }

    pub(crate) fn configured_timed_original_capacity(&self) -> Option<usize> {
        match &self.history {
            Some(history) => history.maximum_timed_original_bytes(),
            None => self.batch.as_ref()?.maximum_timed_original_bytes(),
        }
    }

    pub(crate) async fn timed_original_capacity(&self) -> Result<Option<usize>> {
        if let Some(history) = &self.history {
            return history.timed_original_capacity(self.id).await.map_err(legacy_journal::legacy_error).map_err(journal_error);
        }
        Ok(self.configured_timed_original_capacity())
    }

    fn timed_original(&self, at: Lsn, epoch: Epoch, payload: &[u8], cutoff: TimedJournalCutoff) -> TimedOriginal {
        TimedOriginal { stream: self.id, epoch, at, payload_sha256: Sha256::digest(payload).into(), cutoff }
    }

    pub(crate) async fn create(&self) -> Result<()> {
        self.kms
            .create(Generation {
                database: self.database,
                number: 1,
            })
            .await?;
        if self.session.is_some() {
            return self.create_immutable().await;
        }
        self.journal.create(self.id).await.map_err(journal_error)
    }

    pub(crate) async fn head(&self) -> Result<Lsn> {
        self.verify_history().await.map_err(journal_error)?;
        self.journal.head(self.id).await.map_err(journal_error)
    }

    pub(crate) async fn check_commissioning(&self, head: Lsn) -> Result<()> {
        let mut head = head;
        for _ in 0..4 {
            let page = match self.page(head, head, 1, Duration::ZERO).await {
                Ok(page) => page,
                Err(JournalError::Trimmed { .. }) => {
                    head = self.head().await?;
                    continue;
                }
                Err(error) => return Err(journal_error(error)),
            };
            let Some((at, bytes)) = page.records.first().filter(|(at, _)| *at == head) else {
                return Err(journal_error(JournalError::Unavailable));
            };
            if page.recovery(*at).is_some() {
                return Err(journal_regressed("The journal holds a recovery entry"));
            }
            self.decode_unproven(*at, bytes).await?;
            return Ok(());
        }
        Err(journal_error(JournalError::Unavailable))
    }

    /// Commits the scope as LSN 1, under `seal(1)`, before a new incarnation
    /// can acquire an application writer. Racing commissioners seal epoch 1
    /// once: the loser is fenced and finds the winner's record.
    pub(crate) async fn commission(&self) -> Result<()> {
        if self.activation_scope.is_none() {
            return Ok(());
        }
        if self.session.is_some() {
            return self.commission_immutable().await;
        }
        let epoch = Epoch(1);
        for _ in 0..8 {
            let head = self.head().await?;
            if head != Lsn(0) {
                return self.check_commissioning(head).await;
            }
            match self.journal.seal(self.id, epoch).await {
                Ok(Lsn(0)) => (),
                Ok(sealed) => return self.check_commissioning(sealed).await,
                Err(JournalError::Fenced { .. }) => {
                    tokio::time::sleep(COMMISSIONING_WAIT).await;
                    continue;
                }
                Err(error) => return Err(journal_error(error)),
            }
            let first = Lsn(1);
            let entry = Entry { epoch, generation: 1, record: Record::Commissioned };
            let bytes = self.encode(first, &entry).await?;
            match self.journal.append(self.id, epoch, first, bytes).await {
                Ok(at) if at == first => return Ok(()),
                Ok(_) => return Err(journal_error(JournalError::Unavailable)),
                Err(JournalError::Fenced { .. }) => tokio::time::sleep(COMMISSIONING_WAIT).await,
                Err(JournalError::Conflict { head }) if head != Lsn(0) => {
                    return self.check_commissioning(head).await;
                }
                Err(error) => return Err(journal_error(error)),
            }
        }
        Err(journal_error(JournalError::Unavailable))
    }

    pub(crate) async fn require_serving(&self) -> Result<()> {
        self.serving_permit().await.map(drop)
    }

    async fn serving_permit(&self) -> Result<Option<ServingPermit>> {
        let Some(authority) = &self.serving_authority else { return Ok(None) };
        let permit = authority.acquire().await?;
        permit.check()?;
        Ok(Some(permit))
    }

    async fn mutation_permit(&self) -> legacy_journal::Result<Option<ServingPermit>> {
        self.serving_permit().await.map_err(|_| JournalError::Unavailable)
    }

    async fn authorize_mutation(&self) -> legacy_journal::Result<()> {
        self.mutation_permit().await.map(drop)
    }

    /// Fences every lower epoch and returns the sealed head.
    pub(crate) async fn seal(&self, epoch: Epoch) -> legacy_journal::Result<Lsn> {
        if self.session.is_some() {
            return self.seal_immutable(epoch).await;
        }
        self.authorize_mutation().await?;
        self.journal.seal(self.id, epoch).await
    }

    pub(crate) async fn read(&self, from: Lsn) -> legacy_journal::Result<Page> {
        self.read_through(from, Lsn(0)).await
    }

    pub(crate) async fn read_through(&self, from: Lsn, head: Lsn) -> legacy_journal::Result<Page> {
        self.page(from, head, PAGE_SIZE, Duration::ZERO).await
    }

    async fn page(&self, from: Lsn, head: Lsn, limit: usize, wait: Duration) -> legacy_journal::Result<Page> {
        if self.session.is_some() {
            return self.immutable_page(from, head, limit, wait).await;
        }
        self.journal.read(self.id, from, limit, wait).await
    }

    /// Waits until `until` for a committed record after `applied`, sharing one
    /// journal long poll among this stream's concurrent waiters.
    pub(crate) async fn wait_after(&self, applied: Lsn, until: tokio::time::Instant) -> Result<()> {
        let tail = &*self.tail;
        let mut found = tail.found.subscribe();
        // Only a poll that ends after this wait began counts.
        found.mark_unchanged();
        loop {
            let ended = tail.ended.notified();
            tokio::pin!(ended);
            ended.as_mut().enable();
            if let Ok(guard) = tail.polling.try_lock() {
                let _polling = Polling { guard: Some(guard), ended: &tail.ended };
                let wait = until.saturating_duration_since(tokio::time::Instant::now());
                if self.holds_after(applied, wait).await? {
                    tail.found.send_replace(applied.0 + 1);
                }
                return Ok(());
            }
            tokio::select! {
                _ = found.changed() => {
                    if *found.borrow_and_update() > applied.0 {
                        return Ok(());
                    }
                }
                _ = &mut ended => {}
                _ = tokio::time::sleep_until(until) => return Ok(()),
            }
        }
    }

    /// Waits up to `wait` for a committed record after `applied`.
    /// A reader below the retained floor also has a record to apply.
    async fn holds_after(&self, applied: Lsn, wait: Duration) -> Result<bool> {
        match self.page(next(applied)?, applied, 1, wait).await {
            Ok(page) => Ok(!page.records.is_empty()),
            Err(JournalError::Trimmed { .. }) => Ok(true),
            Err(error) => Err(journal_error(error)),
        }
    }

    /// The trim a committed `Checkpoint` record at `base.announced` allows,
    /// which `minimum_head` covers. A trim names a position only.
    pub(crate) async fn certify_checkpoint(
        &self,
        base: &crate::replay::ReplayBase,
        minimum_head: Lsn,
    ) -> Result<CertifiedCheckpoint> {
        let through = Lsn(base.checkpoint.through);
        if through >= base.announced
            || base.announced > minimum_head
            || base.checkpoint.manifest.database != self.database
        {
            return Err(Anomaly::fault(
                "rtdb/checkpoint-trim-proof",
                "The trim does not name an exact committed checkpoint",
            ));
        }
        let immutable = if self.session.is_some() {
            Some(self.certify_immutable(base, minimum_head).await?)
        } else {
            None
        };
        Ok(CertifiedCheckpoint { stream_id: self.id, through, immutable })
    }

    /// Discards records through the certified position. Only the sealed
    /// epoch may trim.
    pub(crate) async fn trim(
        &self,
        epoch: Epoch,
        checkpoint: CertifiedCheckpoint,
    ) -> legacy_journal::Result<()> {
        if checkpoint.stream_id != self.id {
            return Err(JournalError::Unsupported);
        }
        if self.session.is_some() {
            return self.trim_immutable(epoch, checkpoint).await;
        }
        if checkpoint.immutable.is_some() {
            return Err(JournalError::Unsupported);
        }
        self.authorize_mutation().await?;
        self.journal.trim(self.id, epoch, checkpoint.through).await
    }

    pub(crate) async fn encode(&self, lsn: Lsn, entry: &Entry) -> Result<Bytes> {
        let record = entry.record.encode()?;
        let plaintext = commissioning::encode_entry(self.activation_scope, entry.epoch.0, &record);
        let generation = Generation {
            database: self.database,
            number: entry.generation,
        };
        let context = Context::Journal { lsn: lsn.0 };
        Ok(
            rtdb_crypt::seal(self.kms.as_ref(), generation, context, &plaintext)
                .await?
                .into(),
        )
    }

    pub(crate) async fn prepare_timed_append(&self, lsn: Lsn, entry: &Entry, cutoff: TimedJournalCutoff) -> Result<PreparedTimedAppend> {
        let payload = self.encode(lsn, entry).await?;
        let original = self.timed_original(lsn, entry.epoch, &payload, cutoff);
        Ok(PreparedTimedAppend { original, payload })
    }

    pub(crate) async fn decode(&self, lsn: Lsn, bytes: &[u8]) -> Result<Entry> {
        let entry = self.decode_unproven(lsn, bytes).await?;
        if let Record::Tx { payload, .. } = &entry.record
            && let Some(cutoff) = TransactionRecord::timed_journal_cutoff(payload)?
        {
            let original = self.timed_original(lsn, entry.epoch, bytes, cutoff);
            if let Some(history) = &self.history {
                let inclusion = history.prove_timed_original(original.history_request()).await
                    .map_err(legacy_journal::legacy_error).map_err(journal_error)?;
                TimedOriginalProof::from_history(history, &inclusion, original).map_err(journal_error)?;
            } else {
                let batch = self.batch.as_ref().ok_or_else(rtdb_tx::transact::funding_unsupported)?;
                batch.prove_timed_original(original).await.map_err(journal_error)?.verify_exact(original)?;
            }
        }
        Ok(entry)
    }

    /// Decodes an entry without proving a funded transaction's timed
    /// original, for comparing it with an entry already applied.
    pub(crate) async fn decode_unproven(&self, lsn: Lsn, bytes: &[u8]) -> Result<Entry> {
        let context = Context::Journal { lsn: lsn.0 };
        let plaintext = rtdb_crypt::open(self.kms.as_ref(), self.database, context, bytes).await?;
        let (epoch, record) = commissioning::decode_entry(self.activation_scope, &plaintext.bytes)?;
        let record = Record::decode(record)?;
        if matches!(record, Record::Commissioned) && self.activation_scope.is_none() {
            return Err(commissioning::scope_mismatch());
        }
        Ok(Entry { epoch: Epoch(epoch), generation: plaintext.generation.number, record })
    }

    /// The one append path: `append(stream, epoch, at, records)` with `at`
    /// the position after the acknowledged head. A group is split only at the
    /// journal's record and byte limits. An error may leave a committed
    /// prefix: the caller reads the head, then resends the identical
    /// remainder or withdraws.
    pub(crate) async fn append(
        &self,
        epoch: Epoch,
        records: Vec<(Lsn, Bytes)>,
        dispatch_is_open: impl Fn() -> bool,
    ) -> legacy_journal::Result<JournalAck<Lsn>> {
        let fence = self.session_fence(epoch)?;
        let first = records.first().ok_or(JournalError::Unavailable)?.0;
        for (index, (lsn, payload)) in records.iter().enumerate() {
            if first.0.checked_add(index as u64) != Some(lsn.0) {
                return Err(JournalError::Unavailable);
            }
            if payload.len() > APPEND_BYTES {
                return Err(JournalError::TooLarge { max: APPEND_BYTES });
            }
        }
        let max_records = if fence.is_some() { immutable::KEEPER_BATCH_RECORDS } else { APPEND_RECORDS };
        let mut records = records.into_iter().peekable();
        let mut head = Lsn(0);
        let mut permit = None;
        while let Some(&(at, _)) = records.peek() {
            let mut bytes = 0;
            let mut group = Vec::new();
            while let Some((_, payload)) = records.peek() {
                if group.len() == max_records || bytes + payload.len() > APPEND_BYTES {
                    break;
                }
                bytes += payload.len();
                group.push(records.next().expect("peeked record").1);
            }
            let expected = Lsn(at.0 + (group.len() as u64 - 1));
            permit = self.mutation_permit().await?;
            if !dispatch_is_open() {
                return Err(JournalError::Unavailable);
            }
            head = match fence {
                Some(fence) => self.journal.append_session_batch(fence, at, group).await?,
                None => self.journal.append_records(self.id, epoch, at, group).await?,
            };
            if head != expected {
                return Err(JournalError::Unavailable);
            }
        }
        Ok(JournalAck { value: head, permit })
    }

    pub(crate) async fn append_timed_original(
        &self, prepared: PreparedTimedAppend, dispatch_is_open: impl FnOnce() -> bool,
    ) -> legacy_journal::Result<JournalAck<TimedOriginalProof>> {
        let PreparedTimedAppend { original, payload } = prepared;
        if original.stream != self.id {
            return Err(JournalError::Corrupted);
        }
        let permit = self.mutation_permit().await?;
        if !dispatch_is_open() {
            return Err(JournalError::Unavailable);
        }
        if let Some(history) = &self.history {
            let inclusion = history.append_timed_original(original.history_request(), payload).await
                .map_err(legacy_journal::legacy_error)?;
            let proof = TimedOriginalProof::from_history(history, &inclusion, original)?;
            return Ok(JournalAck { value: proof, permit });
        }
        let batch = self.batch.as_ref().ok_or(JournalError::Unsupported)?;
        let proof = match self.session_fence(original.epoch)? {
            Some(fence) => batch.append_session_timed_original(fence, original, payload).await,
            None => batch.append_timed_original(original, payload).await,
        }?;
        Ok(JournalAck { value: proof, permit })
    }
}

pub(crate) fn next(lsn: Lsn) -> Result<Lsn> {
    lsn.0
        .checked_add(1)
        .map(Lsn)
        .ok_or_else(|| Anomaly::fault("rtdb/journal-exhausted", "The journal has no next position"))
}

/// The journal moved backwards: its head is below what this process applied,
/// or a position it applied holds a different record. A journal never
/// rewinds, so nothing here repairs it: the caller withdraws its writer and
/// refuses until an operator investigates.
pub(crate) fn journal_regressed(detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb/journal-regressed", format!("The journal regressed: {detail}"))
}

/// The journal ends at `head`, below the `applied` position this process
/// already replayed.
pub(crate) fn journal_head_regressed(head: Lsn, applied: Lsn) -> Anomaly {
    journal_regressed(format!("it ends at {} but this process applied through {}", head.0, applied.0))
}

/// The journal holds a different record at `at` than the one this process
/// applied there.
pub(crate) fn journal_record_regressed(at: Lsn) -> Anomaly {
    journal_regressed(format!("position {} holds a different record than the one this process applied", at.0))
}

pub(crate) fn journal_error(error: JournalError) -> Anomaly {
    let (category, code) = match error {
        JournalError::Fenced { .. } => (AnomalyCategory::Unavailable, "rtdb/writer-fenced"),
        JournalError::Conflict { .. } => (AnomalyCategory::Conflict, "rtdb/journal-conflict"),
        JournalError::Trimmed { .. } => (AnomalyCategory::NotFound, "rtdb/cursor-expired"),
        JournalError::TooLarge { .. } => {
            (AnomalyCategory::Incorrect, "rtdb/journal-record-too-large")
        }
        JournalError::Full { .. } => (AnomalyCategory::Busy, "rtdb/journal-full"),
        JournalError::NotFound | JournalError::Deleted => {
            (AnomalyCategory::NotFound, "rtdb/unknown-database")
        }
        JournalError::Unavailable => (AnomalyCategory::Unavailable, "rtdb/journal-unavailable"),
        JournalError::Unsupported => (AnomalyCategory::Unsupported, "rtdb/journal-unsupported"),
        JournalError::Corrupted => (AnomalyCategory::Fault, "rtdb/journal-corrupted"),
        // A journal that reports a recovery has rewound.
        JournalError::Recovered { head } => return journal_regressed(format!("it was recovered back to {}", head.0)),
    };
    let anomaly = Anomaly::new(category, code, error.to_string());
    if matches!(error, JournalError::TooLarge { .. }) { anomaly.with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded) } else { anomaly }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_regressed_journal_is_one_fault() {
        let recovered = journal_error(JournalError::Recovered { head: Lsn(41) });
        assert_eq!(recovered.code, "rtdb/journal-regressed");
        assert!(recovered.message.unwrap().contains("back to 41"));
        let shortened = journal_head_regressed(Lsn(41), Lsn(50));
        assert_eq!(shortened.code, "rtdb/journal-regressed");
        assert!(shortened.message.unwrap().contains("ends at 41"));
        let rewritten = journal_record_regressed(Lsn(50));
        assert_eq!(rewritten.code, "rtdb/journal-regressed");
        assert!(rewritten.message.unwrap().contains("position 50"));
    }

    #[test]
    fn timed_original_proof_requires_exact_sealed_bytes_and_an_exclusive_quorum_sample() {
        let original = TimedOriginal {
            stream: StreamId(1), epoch: Epoch(2), at: Lsn(3), payload_sha256: [4; 32],
            cutoff: TimedJournalCutoff::new(Timestamp(20), [5; 32]).unwrap(),
        };
        let proof = TimedOriginalProof { original, quorum_sync_at: Timestamp(19), evidence_sha256: [6; 32] };
        assert!(proof.verify_exact(original).is_ok());
        assert!(proof.verify_exact(TimedOriginal { payload_sha256: [7; 32], ..original }).is_err());
        assert!(proof.verify_exact(TimedOriginal { epoch: Epoch(8), ..original }).is_err());
        assert!(TimedOriginalProof { quorum_sync_at: Timestamp(20), ..proof }.verify_exact(original).is_err());
    }

    mod append {
        use std::sync::atomic::{AtomicBool, Ordering};

        use legacy_journal::{Identity, StreamId, reference::MemoryJournal};
        use rtdb_crypt::LocalKms;

        use super::*;

        const DATABASE: Uuid = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);
        const EPOCH: Epoch = Epoch(1);

        fn stream(journal: &MemoryJournal, node: &'static str) -> Stream {
            stream_with(journal, node, Arc::new(LocalKms::new(|| 10)))
        }

        fn stream_with(journal: &MemoryJournal, node: &'static str, kms: Arc<LocalKms>) -> Stream {
            Stream::new(
                DATABASE, crate::legacy_stream(DATABASE),
                Arc::new(journal.handle(Identity::from_static(node))), kms,
            )
        }

        async fn record(stream: &Stream, at: u64) -> (Lsn, Bytes) {
            let entry = Entry { epoch: EPOCH, generation: 1, record: Record::Lease { until: at as i64 } };
            (Lsn(at), stream.encode(Lsn(at), &entry).await.unwrap())
        }

        #[tokio::test]
        async fn an_identical_append_retry_returns_the_same_head() {
            let journal = MemoryJournal::default();
            let stream = stream(&journal, "urn:rtdb:test:1");
            stream.create().await.unwrap();
            assert_eq!(stream.seal(EPOCH).await, Ok(Lsn(0)));
            let group = vec![record(&stream, 1).await, record(&stream, 2).await, record(&stream, 3).await];
            assert_eq!(stream.append(EPOCH, group.clone(), || true).await.unwrap().value, Lsn(3));
            // A reply lost to `Unavailable` makes the writer resend the identical remainder.
            assert_eq!(stream.append(EPOCH, group.clone(), || true).await.unwrap().value, Lsn(3));
            assert_eq!(stream.append(EPOCH, group[1..].to_vec(), || true).await.unwrap().value, Lsn(3));
            assert_eq!(stream.head().await, Ok(Lsn(3)));
            // The same positions with other bytes conflict, and commit nothing.
            let other = vec![(Lsn(3), record(&stream, 3).await.1)];
            assert_eq!(stream.append(EPOCH, other, || true).await.map(|ack| ack.value), Err(JournalError::Conflict { head: Lsn(3) }));
            assert_eq!(stream.head().await, Ok(Lsn(3)));
        }

        #[tokio::test]
        async fn an_append_is_one_group_up_to_the_record_limit() {
            let journal = MemoryJournal::default();
            let stream = stream(&journal, "urn:rtdb:test:1");
            stream.create().await.unwrap();
            assert_eq!(stream.seal(EPOCH).await, Ok(Lsn(0)));
            let mut group = Vec::new();
            for at in 1..=(APPEND_RECORDS as u64 + 1) {
                group.push(record(&stream, at).await);
            }
            assert_eq!(stream.append(EPOCH, group, || true).await.unwrap().value, Lsn(APPEND_RECORDS as u64 + 1));
            let gap = vec![record(&stream, 5000).await, record(&stream, 5002).await];
            assert_eq!(stream.append(EPOCH, gap, || true).await.map(|ack| ack.value), Err(JournalError::Unavailable));
        }

        struct CloseDispatchOnGrant(Arc<AtomicBool>);

        impl crate::ServingAuthority for CloseDispatchOnGrant {
            fn acquire(&self) -> BoxFuture<'_, Result<ServingPermit>> {
                Box::pin(async {
                    self.0.store(false, Ordering::SeqCst);
                    ServingPermit::bounded(Duration::ZERO, Duration::from_secs(1), Arc::new(|| Some(Duration::ZERO)))
                })
            }
        }

        #[tokio::test]
        async fn append_rechecks_dispatch_after_acquiring_the_serving_grant() {
            let journal = MemoryJournal::default();
            let mut stream = stream(&journal, "urn:rtdb:test:1");
            stream.create().await.unwrap();
            assert_eq!(stream.seal(EPOCH).await, Ok(Lsn(0)));
            let dispatch_open = Arc::new(AtomicBool::new(true));
            stream.serving_authority = Some(Arc::new(CloseDispatchOnGrant(dispatch_open.clone())));
            let entry = record(&stream, 1).await;

            assert!(matches!(stream.append(EPOCH, vec![entry], || dispatch_open.load(Ordering::SeqCst)).await,
                Err(JournalError::Unavailable)));
            assert_eq!(stream.head().await, Ok(Lsn(0)));
        }

        #[tokio::test]
        async fn racing_commissioners_commit_one_scope_at_lsn_one() {
            let journal = MemoryJournal::default();
            let scope = ActivationScope::new(Uuid::from_u128(7), "xtdb").unwrap();
            let kms = Arc::new(LocalKms::new(|| 10));
            let mut first = stream_with(&journal, "urn:rtdb:test:1", kms.clone());
            let mut second = stream_with(&journal, "urn:rtdb:test:2", kms);
            first.activation_scope = Some(scope);
            second.activation_scope = Some(scope);
            first.create().await.unwrap();
            let (left, right) = tokio::join!(first.commission(), second.commission());
            left.unwrap();
            right.unwrap();
            assert_eq!(first.head().await, Ok(Lsn(1)));
            first.check_commissioning(Lsn(1)).await.unwrap();
            let entry = first.decode_unproven(Lsn(1), &first.read(Lsn(1)).await.unwrap().records[0].1).await.unwrap();
            assert_eq!((entry.epoch, entry.record), (Epoch(1), Record::Commissioned));
            // A later commissioner finds the committed scope.
            second.commission().await.unwrap();
            assert_eq!(second.head().await, Ok(Lsn(1)));
            let _ = StreamId(0);
        }
    }
}
