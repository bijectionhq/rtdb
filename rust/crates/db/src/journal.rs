use std::{sync::{Arc, atomic::{AtomicBool, Ordering}}, time::Duration};

use bytes::Bytes;
use rtdb_crypt::{Context, Generation, Kms};
use rtdb_format::journal::Record;
use rtdb_stream_journal::{Epoch, Genesis, HistoryArchive, HistoryInclusion, Journal, JournalError, Lsn, OrderedWriterCut, Page, Result as JournalResult, RetainedPrefix, StreamId, StreamJournal, VerifiedLeaf, GrantChange, GrantOutcome};
use rtdb_tx::transact::TransactionRecord;
use rtdb_types::{Anomaly, AnomalyCategory, Result, TimedJournalCutoff, Timestamp};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{ActivationScope, ServingPermit, commissioning};

const PAGE_SIZE: usize = 128;
/// The most records and bytes one `append` carries.
const APPEND_RECORDS: usize = 4096;
const APPEND_BYTES: usize = 4 * 1024 * 1024;
const APPEND_ACK_TIMEOUT: Duration = Duration::from_secs(10);
mod record_frame;
pub(crate) mod replay_order;
use record_frame::{COMPRESSED_RECORD_HEADER, Frame, MAX_DECODED_RECORD_BYTES};
/// How long a commissioner waits for the winner of a commissioning race.
const COMMISSIONING_WAIT: Duration = Duration::from_millis(25);
/// Bounds Logkeeper's 280-byte timed evidence envelope, which ordinary reads strip.
const TIMED_EVIDENCE_CHARGE: u64 = 512;

pub const RETAINED_RECORD_CHARGE_UPPER_BOUND: u64 =
    rtdb_stream_journal::RECORD_FRAME_BYTES + TIMED_EVIDENCE_CHARGE;

pub(crate) fn retained_charge(payload_len: usize, timed: bool) -> u64 {
    (payload_len.max(1) as u64).saturating_add(if timed { TIMED_EVIDENCE_CHARGE } else { 0 })
}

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

    pub(crate) fn retained_charge(&self) -> u64 {
        retained_charge(self.len(), true)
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
    ) -> JournalResult<Self> {
        let leaf = inclusion.verify(journal.anchor()).map_err(|_| JournalError::Corrupted)?;
        Self::from_verified_leaf(leaf, original)
    }

    pub(crate) fn from_archive(archive: &HistoryArchive, original: TimedOriginal) -> JournalResult<Self> {
        let leaf = archive.leaf(original.at).map_err(|_| JournalError::Corrupted)?;
        Self::from_verified_leaf(leaf, original)
    }

    fn from_verified_leaf(leaf: VerifiedLeaf, original: TimedOriginal) -> JournalResult<Self> {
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

#[derive(Clone)]
pub(crate) struct Stream {
    pub(crate) database: Uuid,
    /// The journal stream holding the database, as its root-stream binding
    /// recorded it.
    pub(crate) id: StreamId,
    journal: Arc<dyn Journal>,
    genesis: Option<Genesis>,
    pub(crate) history: Option<Arc<StreamJournal>>,
    pub(crate) ordered_writer_grants: bool,
    pub(crate) writer_funding: Option<Arc<WriterFunding>>,
    protected_journal: Arc<tokio::sync::OnceCell<()>>,
    pub(crate) stream_quota_bytes: Option<u64>,
    /// Verified history supplied by offline salvage for replay.
    pub(crate) verified_archive: Option<Arc<HistoryArchive>>,
    pub(crate) serving_authority: Option<Arc<dyn crate::ServingAuthority>>,
    pub(crate) activation_scope: Option<ActivationScope>,
    pub(crate) kms: Arc<dyn Kms>,
    pub(crate) manifests: Arc<crate::replay::ManifestCache>,
    pub(crate) prepared_checkpoints: Option<Arc<crate::PreparedCheckpointCache>>,
    pub(crate) staging_prepared_restore: bool,
    tail: Arc<TailPoll>,
}

pub(crate) struct WriterFunding {
    pub(crate) commitment: [u8; 32],
    closed: AtomicBool,
}

impl WriterFunding {
    pub(crate) fn new(commitment: [u8; 32]) -> Self {
        Self { commitment, closed: AtomicBool::new(false) }
    }

    pub(crate) fn observe_close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

pub(crate) struct JournalAck<T> {
    pub(crate) value: T,
    pub(crate) permit: Option<ServingPermit>,
}

#[derive(Clone, Copy)]
pub(crate) enum AppendAdmission {
    Writer,
    ActivatedEffect,
}

/// A trim position that an exact committed checkpoint announcement covers.
pub(crate) struct CertifiedCheckpoint {
    stream_id: StreamId,
    through: Lsn,
    announced: Lsn,
    pub(crate) trace_payload: Option<[u8; 32]>,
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
            genesis: None,
            history: None,
            ordered_writer_grants: false,
            writer_funding: None,
            protected_journal: Arc::default(),
            stream_quota_bytes: None,
            verified_archive: None,
            serving_authority: None,
            activation_scope: None,
            kms,
            manifests: Arc::default(),
            prepared_checkpoints: None,
            staging_prepared_restore: false,
            tail: Arc::default(),
        }
    }

    pub(crate) fn with_genesis(mut self, genesis: Genesis) -> Result<Self> {
        if genesis.stream_id() != self.id {
            return Err(Anomaly::incorrect("rtdb/journal-stream-genesis", "The journal genesis names a different stream"));
        }
        self.genesis = Some(genesis);
        Ok(self)
    }

    pub(crate) fn with_history(mut self, journal: Arc<StreamJournal>) -> Self {
        self.journal = journal.clone();
        self.stream_quota_bytes = Some(journal.stream_quota_bytes());
        self.history = Some(journal);
        self.protected_journal = Arc::default();
        self
    }

    #[cfg(test)]
    pub(crate) fn replace_test_journal(&mut self, journal: Arc<dyn Journal>) {
        self.journal = journal;
    }

    pub(crate) async fn require_protected_journal(&self) -> Result<()> {
        self.protected_journal.get_or_try_init(|| async {
            let journal = self.history.as_ref().ok_or_else(|| Anomaly::incorrect(
                "rtdb/replay-custody", "Replicated replay requires signed journal placement",
            ))?;
            journal.verified_failure_domains(self.id).await.map_err(journal_error)?;
            Ok(())
        }).await.copied()
    }

    #[cfg(test)]
    pub(crate) fn set_test_journal(&mut self, journal: Arc<dyn Journal>) {
        self.journal = journal;
    }

    pub(crate) fn configured_timed_original_capacity(&self) -> Option<usize> {
        self.history.as_ref()?.maximum_timed_original_bytes()
    }

    pub(crate) async fn timed_original_capacity(&self) -> Result<Option<usize>> {
        if let Some(history) = &self.history {
            return history.timed_original_capacity(self.id).await.map_err(journal_error);
        }
        Ok(None)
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
        if let Some(genesis) = &self.genesis {
            if self.journal.create(genesis.clone()).await.map_err(journal_error)? != self.id {
                return Err(journal_error(JournalError::Corrupted));
            }
        } else {
            self.journal.head(self.id).await.map_err(journal_error)?;
        }
        Ok(())
    }

    pub(crate) async fn head(&self) -> Result<Lsn> {
        self.journal.head(self.id).await.map_err(journal_error)
    }

    pub(crate) async fn check_commissioning(&self, head: Lsn) -> Result<()> {
        let mut head = head;
        for _ in 0..4 {
            let page = match self.page(head, 1, Duration::ZERO).await {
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
            match self.journal.append(self.id, epoch, first, vec![bytes]).await {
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

    async fn mutation_permit(&self) -> JournalResult<Option<ServingPermit>> {
        if let Some(funding) = &self.writer_funding {
            return if funding.is_closed() { Err(JournalError::Unavailable) } else { Ok(None) };
        }
        let started = self.serving_authority.as_ref().map(|_| std::time::Instant::now());
        let acquired = self.serving_permit().await;
        if let Some(started) = started {
            tracing::debug!(database = %self.database, stream = ?self.id,
                elapsed_micros = started.elapsed().as_micros(),
                refusal = acquired.as_ref().err().map(|error| error.code.as_str()), "Acquired journal mutation serving permit");
        }
        acquired.map_err(|_| JournalError::Unavailable)
    }

    async fn authorize_mutation(&self) -> JournalResult<()> {
        self.mutation_permit().await.map(drop)
    }

    /// Fences every lower epoch and returns the sealed head.
    pub(crate) async fn seal(&self, epoch: Epoch) -> JournalResult<Lsn> {
        self.authorize_mutation().await?;
        self.journal.seal(self.id, epoch).await
    }

    pub(crate) async fn stabilize_writer_grant(&self) -> JournalResult<OrderedWriterCut> {
        let permit = self.mutation_permit().await?;
        let history = self.history.as_ref().ok_or(JournalError::Unavailable)?;
        let cut = history.stabilize_writer_grant(self.id).await?;
        if let Some(permit) = permit { permit.check().map_err(|_| JournalError::Unavailable)?; }
        Ok(cut)
    }

    pub(crate) async fn change_writer_grant(&self, cut: &OrderedWriterCut, operation: u128, change: GrantChange) -> JournalResult<GrantOutcome> {
        let permit = self.mutation_permit().await?;
        let history = self.history.as_ref().ok_or(JournalError::Unavailable)?;
        let outcome = history.change_writer_grant(cut, operation, change).await?;
        if let Some(permit) = permit { permit.check().map_err(|_| JournalError::Unavailable)?; }
        Ok(outcome)
    }

    pub(crate) async fn confirm_writer_head(&self, epoch: Epoch) -> JournalResult<Lsn> {
        self.authorize_mutation().await?;
        match &self.history {
            Some(history) => history.confirm_writer_head(self.id, epoch).await,
            None => self.journal.seal(self.id, epoch).await,
        }
    }

    pub(crate) async fn read(&self, from: Lsn) -> JournalResult<Page> {
        let page = self.page(from, PAGE_SIZE, Duration::ZERO).await?;
        // Materialized salvage pages have already been checked against the archive.
        if let (Some(_), Some(archive)) = (&self.history, &self.verified_archive) {
            if page.head != archive.end() {
                return Err(JournalError::Corrupted);
            }
            for (at, bytes) in &page.records {
                let leaf = archive.leaf(*at).map_err(|_| JournalError::Corrupted)?;
                if leaf.stream != self.id || leaf.at != *at || leaf.payload_sha256 != <[u8; 32]>::from(Sha256::digest(bytes)) {
                    return Err(JournalError::Corrupted);
                }
            }
        }
        Ok(page)
    }

    pub(crate) async fn retained_prefix(&self) -> JournalResult<Option<RetainedPrefix>> {
        if let Some(journal) = &self.history
            && self.verified_archive.is_none()
        {
            return journal.retained_prefix(self.id).await.map(Some);
        }
        Ok(None)
    }

    pub(crate) async fn published_prefix(&self) -> JournalResult<Option<RetainedPrefix>> {
        if let Some(journal) = &self.history
            && self.verified_archive.is_none()
        {
            return journal.published_prefix(self.id).await.map(Some);
        }
        Ok(None)
    }

    pub(crate) async fn read_checkpoint_record(&self, announced: Lsn) -> JournalResult<Page> {
        self.page(announced, 1, Duration::ZERO).await
    }

    async fn page(&self, from: Lsn, limit: usize, wait: Duration) -> JournalResult<Page> {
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
        match self.page(next(applied)?, 1, wait).await {
            Ok(page) => Ok(!page.records.is_empty()),
            Err(JournalError::Trimmed { .. }) => Ok(true),
            Err(error) => Err(journal_error(error)),
        }
    }

    pub(crate) async fn certify_checkpoint(
        &self,
        base: &crate::replay::ReplayBase,
        minimum_head: Lsn,
    ) -> Result<CertifiedCheckpoint> {
        let through = Lsn(base.checkpoint.through);
        let invalid = || Anomaly::fault(
            "rtdb/checkpoint-trim-proof",
            "The trim does not name an exact committed checkpoint",
        );
        if through >= base.announced
            || base.announced > minimum_head
            || base.checkpoint.manifest.database != self.database
        {
            return Err(invalid());
        }
        let page = self.page(base.announced, 1, Duration::ZERO).await.map_err(journal_error)?;
        if page.head < minimum_head {
            return Err(journal_error(JournalError::Unavailable));
        }
        let [(announced, bytes)] = page.records.as_slice() else { return Err(invalid()); };
        if *announced != base.announced || page.floor > *announced {
            return Err(invalid());
        }
        let entry = self.decode_unproven(*announced, bytes).await?;
        if entry.generation != base.checkpoint.key_generation
            || !matches!(entry.record, Record::Checkpoint(checkpoint) if checkpoint == base.checkpoint)
        {
            return Err(invalid());
        }
        let trace_payload = rtdb_types::dst_trace::enabled().then(|| Sha256::digest(bytes).into());
        Ok(CertifiedCheckpoint { stream_id: self.id, through, announced: base.announced, trace_payload })
    }

    pub(crate) async fn mark_replay(&self, epoch: Epoch, checkpoint: CertifiedCheckpoint) -> JournalResult<()> {
        if checkpoint.stream_id != self.id {
            return Err(JournalError::Corrupted);
        }
        if let Some(journal) = &self.history {
            self.authorize_mutation().await?;
            journal.mark_replay(self.id, epoch, checkpoint.through, checkpoint.announced).await?;
        }
        Ok(())
    }

    /// Discards records through the certified position. Only the sealed
    /// epoch may trim.
    pub(crate) async fn trim(
        &self,
        epoch: Epoch,
        checkpoint: CertifiedCheckpoint,
    ) -> JournalResult<()> {
        if checkpoint.stream_id != self.id {
            return Err(JournalError::Corrupted);
        }
        self.authorize_mutation().await?;
        if let Some(journal) = &self.history {
            return journal.trim_with_checkpoint(self.id, epoch, checkpoint.through, checkpoint.announced).await;
        }
        self.journal.trim(self.id, epoch, checkpoint.through).await
    }

    pub(crate) async fn encode(&self, lsn: Lsn, entry: &Entry) -> Result<Bytes> {
        let record = pack_record(&entry.record)?;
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
        self.decode_charged(lsn, bytes).await.map(|(entry, _)| entry)
    }

    pub(crate) async fn decode_charged(&self, lsn: Lsn, bytes: &[u8]) -> Result<(Entry, u64)> {
        let entry = self.decode_unproven(lsn, bytes).await?;
        let mut timed = false;
        if let Record::Tx { payload, .. } = &entry.record
            && let Some(cutoff) = TransactionRecord::timed_journal_cutoff(payload)?
        {
            timed = true;
            let original = self.timed_original(lsn, entry.epoch, bytes, cutoff);
            if let Some(archive) = &self.verified_archive {
                TimedOriginalProof::from_archive(archive, original).map_err(journal_error)?;
            } else if let Some(history) = &self.history {
                let inclusion = history.prove_timed_original(original.history_request()).await.map_err(journal_error)?;
                TimedOriginalProof::from_history(history, &inclusion, original).map_err(journal_error)?;
            } else {
                return Err(rtdb_tx::transact::funding_unsupported());
            }
        }
        Ok((entry, retained_charge(bytes.len(), timed)))
    }

    /// Decodes an entry without proving a funded transaction's timed
    /// original, for comparing it with an entry already applied.
    pub(crate) async fn decode_unproven(&self, lsn: Lsn, bytes: &[u8]) -> Result<Entry> {
        Self::decode_record(self.kms.as_ref(), self.database, self.activation_scope, lsn, bytes).await
    }

    pub(crate) async fn decode_record(
        kms: &dyn Kms, database: Uuid, scope: Option<ActivationScope>, lsn: Lsn, bytes: &[u8],
    ) -> Result<Entry> {
        let context = Context::Journal { lsn: lsn.0 };
        let plaintext = rtdb_crypt::open(kms, database, context, bytes).await?;
        let (epoch, record) = commissioning::decode_entry(scope, &plaintext.bytes)?;
        let record = unpack_record(record)?;
        if matches!(record, Record::Commissioned | Record::HoldingRelease { .. }) && scope.is_none() {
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
    ) -> JournalResult<JournalAck<Lsn>> {
        self.append_admitted(epoch, records, AppendAdmission::Writer, dispatch_is_open).await
    }

    pub(crate) async fn append_admitted(
        &self, epoch: Epoch, records: Vec<(Lsn, Bytes)>, admission: AppendAdmission,
        dispatch_is_open: impl Fn() -> bool,
    ) -> JournalResult<JournalAck<Lsn>> {
        let first = records.first().ok_or(JournalError::Unavailable)?.0;
        for (index, (lsn, payload)) in records.iter().enumerate() {
            if first.0.checked_add(index as u64) != Some(lsn.0) {
                return Err(JournalError::Unavailable);
            }
            if payload.len() > APPEND_BYTES {
                return Err(JournalError::TooLarge { max: APPEND_BYTES });
            }
        }
        let mut records = records.into_iter().peekable();
        let mut head = Lsn(0);
        let mut permit = None;
        while let Some(&(at, _)) = records.peek() {
            let mut bytes = 0;
            let mut group = Vec::new();
            while let Some((_, payload)) = records.peek() {
                if group.len() == APPEND_RECORDS || bytes + payload.len() > APPEND_BYTES {
                    break;
                }
                bytes += payload.len();
                group.push(records.next().expect("peeked record").1);
            }
            let expected = Lsn(at.0 + (group.len() as u64 - 1));
            permit = match admission {
                AppendAdmission::Writer => self.mutation_permit().await?,
                AppendAdmission::ActivatedEffect => self.serving_permit().await.map_err(|_| JournalError::Unavailable)?,
            };
            if !dispatch_is_open() {
                return Err(JournalError::Unavailable);
            }
            let started = std::time::Instant::now();
            let appended = tokio::time::timeout(APPEND_ACK_TIMEOUT, self.journal.append(self.id, epoch, at, group))
                .await.unwrap_or(Err(JournalError::Unavailable));
            tracing::debug!(database = %self.database, stream = ?self.id, ?epoch, ?at, ?expected,
                elapsed_micros = started.elapsed().as_micros(), refusal = ?appended.as_ref().err(),
                "Appended a journal quorum group");
            head = appended?;
            if head != expected {
                return Err(JournalError::Unavailable);
            }
        }
        Ok(JournalAck { value: head, permit })
    }

    pub(crate) async fn append_timed_original(
        &self, prepared: PreparedTimedAppend, dispatch_is_open: impl FnOnce() -> bool,
    ) -> JournalResult<JournalAck<TimedOriginalProof>> {
        let PreparedTimedAppend { original, payload } = prepared;
        if original.stream != self.id {
            return Err(JournalError::Corrupted);
        }
        let history = self.history.as_ref().ok_or(JournalError::Unavailable)?;
        let permit = self.serving_permit().await.map_err(|_| JournalError::Unavailable)?;
        if !dispatch_is_open() {
            return Err(JournalError::Unavailable);
        }
        let inclusion = history.append_timed_original(original.history_request(), payload).await?;
        let proof = TimedOriginalProof::from_history(history, &inclusion, original)?;
        Ok(JournalAck { value: proof, permit })
    }
}

fn pack_record(record: &Record) -> Result<Vec<u8>> {
    let bytes = record.encode()?;
    if bytes.len() < APPEND_BYTES / 2 {
        return Ok(bytes);
    }
    if bytes.len() > MAX_DECODED_RECORD_BYTES {
        return Err(journal_error(JournalError::TooLarge { max: MAX_DECODED_RECORD_BYTES }));
    }
    let compressed = zstd::bulk::compress(&bytes, 1)
        .map_err(|error| Anomaly::fault("rtdb/journal-record-compression", error.to_string()))?;
    let frame_length = COMPRESSED_RECORD_HEADER.len() + size_of::<u32>() + compressed.len();
    if frame_length >= bytes.len() {
        return Ok(bytes);
    }
    let mut frame = Vec::with_capacity(frame_length);
    frame.extend_from_slice(COMPRESSED_RECORD_HEADER);
    frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(&compressed);
    Ok(frame)
}

fn unpack_record(bytes: &[u8]) -> Result<Record> {
    let invalid = || Anomaly::fault("rtdb/journal-record-compression", "Invalid compressed journal record");
    match record_frame::split(bytes) {
        Frame::Plain(bytes) => Record::decode(bytes),
        Frame::Invalid => Err(invalid()),
        Frame::Compressed { bytes, length } => {
            let decoded = zstd::bulk::decompress(bytes, length).map_err(|_| invalid())?;
            if decoded.len() != length {
                return Err(invalid());
            }
            Record::decode(&decoded)
        }
    }
}

pub(crate) fn next(lsn: Lsn) -> Result<Lsn> {
    replay_order::following(lsn.0)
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
        JournalError::Corrupted => (AnomalyCategory::Fault, "rtdb/journal-corrupted"),
    };
    let anomaly = Anomaly::new(category, code, error.to_string());
    if matches!(error, JournalError::TooLarge { .. }) { anomaly.with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded) } else { anomaly }
}

#[cfg(test)]
mod tests {
    use rtdb_stream_journal::BoxFuture;

    use super::*;

    #[test]
    fn a_regressed_journal_is_one_fault() {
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

    #[test]
    fn compressed_journal_record_requires_a_bounded_exact_expanded_length() {
        let record = Record::Tx { payload: vec![42; APPEND_BYTES], objects: vec![] };
        let mut frame = pack_record(&record).unwrap();
        let start = COMPRESSED_RECORD_HEADER.len();
        frame[start..start + 4].copy_from_slice(&((MAX_DECODED_RECORD_BYTES + 1) as u32).to_be_bytes());
        assert_eq!(unpack_record(&frame).unwrap_err().code, "rtdb/journal-record-compression");
        frame[start..start + 4].copy_from_slice(&((record.encode().unwrap().len() + 1) as u32).to_be_bytes());
        assert_eq!(unpack_record(&frame).unwrap_err().code, "rtdb/journal-record-compression");
    }

    mod append {
        use std::sync::atomic::{AtomicBool, Ordering};

        use rtdb_crypt::LocalKms;
        use rtdb_stream_journal::{Identity, reference::MemoryJournal};

        use super::*;

        const DATABASE: Uuid = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);
        const EPOCH: Epoch = Epoch(1);

        fn stream(journal: &MemoryJournal, node: &'static str) -> Stream {
            stream_with(journal, node, Arc::new(LocalKms::new(|| 10)))
        }

        fn stream_with(journal: &MemoryJournal, node: &'static str, kms: Arc<LocalKms>) -> Stream {
            let genesis = crate::fixture_genesis(DATABASE);
            Stream::new(
                DATABASE, genesis.stream_id(),
                Arc::new(journal.handle(Identity::from_static(node))), kms,
            ).with_genesis(genesis).unwrap()
        }

        async fn record(stream: &Stream, at: u64) -> (Lsn, Bytes) {
            let entry = Entry { epoch: EPOCH, generation: 1, record: Record::Lease { until: at as i64 } };
            (Lsn(at), stream.encode(Lsn(at), &entry).await.unwrap())
        }

        #[tokio::test]
        async fn compressed_journal_record_commits_and_replays_at_one_position() {
            let journal = MemoryJournal::default();
            let stream = stream(&journal, "urn:rtdb:test:1");
            stream.create().await.unwrap();
            assert_eq!(stream.seal(EPOCH).await, Ok(Lsn(0)));
            let record = Record::Tx { payload: vec![42; APPEND_BYTES + 1], objects: vec![] };
            let entry = Entry { epoch: EPOCH, generation: 1, record: record.clone() };
            let at = Lsn(1);
            let encoded = stream.encode(at, &entry).await.unwrap();
            assert!(encoded.len() < APPEND_BYTES);
            assert_eq!(stream.append(EPOCH, vec![(at, encoded)], || true).await.unwrap().value, at);
            let page = stream.read(at).await.unwrap();
            assert_eq!(page.records.len(), 1);
            let (position, encoded) = &page.records[0];
            assert_eq!(*position, at);
            let replayed = stream.decode_unproven(*position, encoded).await.unwrap();
            assert_eq!(replayed.record, record);
            assert!(stream.decode_unproven(Lsn(2), encoded).await.is_err());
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
        async fn application_funding_preserves_activation_at_effect_dispatch() {
            let journal = MemoryJournal::default();
            let mut stream = stream(&journal, "urn:rtdb:test:1");
            stream.create().await.unwrap();
            assert_eq!(stream.seal(EPOCH).await, Ok(Lsn(0)));
            let dispatch_open = Arc::new(AtomicBool::new(true));
            stream.serving_authority = Some(Arc::new(CloseDispatchOnGrant(dispatch_open.clone())));
            stream.writer_funding = Some(Arc::new(WriterFunding::new([2; 32])));
            let entry = record(&stream, 1).await;
            let dispatch = || dispatch_open.load(Ordering::SeqCst);
            assert!(matches!(stream.append_admitted(EPOCH, vec![entry.clone()], AppendAdmission::ActivatedEffect, dispatch).await,
                Err(JournalError::Unavailable)));
            assert_eq!(stream.head().await, Ok(Lsn(0)));
            dispatch_open.store(true, Ordering::SeqCst);
            assert_eq!(stream.append(EPOCH, vec![entry], dispatch).await.unwrap().value, Lsn(1));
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
        }
    }
}
