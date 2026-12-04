use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use bytes::{Bytes, BytesMut};
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::{envelope::{chained::{self, ChainedBody, ChainedReplicaFrame}, ReplicaBody, ReplicaEnvelope, ReplicaFrame, ReplicaPeek, ReplicaPeekBody, SourceMessage}, log::proto};
use rtdb_storage::{Error as StorageError, IoRegion, ObjectKey, ObjectStore, cache::BufferPool, log::{AppendBuffer, AppendCapacity, AppendMode, AppendReceipt, GuardedAppend, LocalLogAttachment, Log, LogMetadata, LogOffset, LogRecord, LogReplayTail, LogTail, StoredAppendReceipt}};
use rtdb_storage::{log::RetainedReplayStart, object_store::ReadReservation};
use rtdb_types::{Anomaly, AnomalyCategory, ReplicaPosition, Result, SourcePosition, StorageEpoch, StorageVersion, Term, TermSequence, Timestamp, kernel::{Digest, Header, Pos}};

use crate::maintenance_class::is_maintenance;
use crate::readback_identity::{ReplicaFingerprint, fingerprint};

pub(crate) const LOCAL_INTERACTIVE_MARKER: &[u8] = b"\xffrtdb-local-interactive";
pub(crate) const APPEND_CAPACITY: &str = "rtdb.storage/append-capacity";
pub(crate) const STRICT_DISPATCH_CUTOFF: &str = "rtdb.replication/strict-dispatch-cutoff";
pub(crate) const STRICT_DISPATCH_UNAVAILABLE: &str = "rtdb.replication/strict-dispatch-unavailable";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaMetadata { pub position: ReplicaPosition, pub timestamp: Timestamp }

#[derive(Clone, Debug)]
pub struct ReplicaRecord {
    pub metadata: ReplicaMetadata,
    pub envelope: Arc<ReplicaEnvelope>,
    reservation: Arc<MemoryReservation>,
    pub(crate) fingerprint: Option<ReplicaFingerprint>,
    pub(crate) link: Option<(Header, Digest)>,
    oversized_delivery: Option<LogRecord>,
}
impl ReplicaRecord { pub fn retained_bytes(&self) -> usize { self.reservation.bytes() } }

pub(crate) enum DecodedReplica {
    Known(ReplicaRecord),
    Kernel(KernelRecord),
    Unrecognized { term: Term, sequence: Option<TermSequence> },
}

/// What the replica provider attests about the stored frame behind a replay delivery.
pub(crate) struct ReplicaFrameAttestation {
    pub digest: rtdb_types::kernel::Digest,
    pub authenticated: Option<rtdb_storage::log::AuthenticatedFrame>,
}

/// A chained kernel frame read back from the replica log: a `Publish`, `RootPublish` or `Removed`.
pub(crate) struct KernelRecord {
    pub metadata: ReplicaMetadata,
    pub frame: ChainedReplicaFrame,
    /// The digest of the frame's stored bytes, which the next kernel frame chains from.
    pub stored: rtdb_types::kernel::Digest,
    reservation: Arc<MemoryReservation>,
}

impl KernelRecord {
    pub(crate) fn retained_bytes(&self) -> usize { self.reservation.bytes() }
}

enum OversizedDecode {
    Retained(Option<ReplicaFingerprint>),
    Detached,
}

struct ChargedPayload {
    bytes: Bytes,
    _reservation: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for ChargedPayload {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

enum ReplicaCompletion {
    Legacy(AppendReceipt),
    Stored(StoredAppendReceipt),
}

impl ReplicaCompletion {
    async fn durable(self) -> Result<(LogMetadata, Option<Digest>)> {
        match self {
            Self::Legacy(receipt) => Ok((receipt.durable().await?, None)),
            Self::Stored(receipt) => {
                let written = receipt.durable().await?;
                Ok((written.metadata, Some(written.digest)))
            }
        }
    }
}

pub struct ReplicaReceipt { receipt: ReplicaCompletion, epoch: StorageEpoch, log: Arc<dyn Log> }
impl ReplicaReceipt {
    pub async fn durable(self) -> Result<ReplicaMetadata> {
        let (metadata, _) = self.receipt.durable().await?;
        Ok(ReplicaMetadata { position: ReplicaPosition::from_epoch_offset(self.epoch, metadata.offset.0)?, timestamp: metadata.timestamp })
    }

    /// The durable metadata and any stored digest of a record at the reserved position.
    pub(crate) async fn durable_at(self, reserved: Pos) -> Result<(ReplicaMetadata, Option<Digest>)> {
        let Self { receipt, epoch, log } = self;
        let (metadata, stored) = receipt.durable().await?;
        if log.position_at_offset(metadata.offset)? != reserved {
            return Err(Anomaly::fault("rtdb.replication/position-moved", "A replica record landed away from its reserved position"));
        }
        let position = ReplicaPosition::from_epoch_offset(epoch, metadata.offset.0)?;
        Ok((ReplicaMetadata { position, timestamp: metadata.timestamp }, stored))
    }
}

struct EncodedPayload { bytes: Vec<u8>, _reservation: Arc<MemoryReservation> }
impl AsRef<[u8]> for EncodedPayload { fn as_ref(&self) -> &[u8] { &self.bytes } }
impl EncodedPayload {
    fn encode(size: usize, memory: &Arc<MemoryBudget>, encode: impl FnOnce() -> Result<Vec<u8>>) -> Result<Bytes> {
        let mut reservation = memory.reserve(encoded_allocation(size)?)?;
        let bytes = encode()?;
        let retained = bytes.capacity().checked_add(256).ok_or_else(size_overflow)?;
        Arc::get_mut(&mut reservation).expect("payload encoding owns its reservation").shrink_to(retained)?;
        Ok(Bytes::from_owner(Self { bytes, _reservation: reservation }))
    }
}

pub(crate) type PartitionReplay = Box<dyn LogReplayTail>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ReplicaReplayStart {
    pub(crate) after: ReplicaPosition,
    pub(crate) first: LogOffset,
}

async fn open_replay(log: &dyn Log, after: LogOffset) -> rtdb_storage::Result<PartitionReplay> {
    match log.shared() {
        Some(shared) => shared.read_after(after).await,
        None => Ok(log.tail(after).await?),
    }
}

fn replica_body_bytes(frame: &[u8], chained: bool) -> Result<&[u8]> {
    if chained { Ok(chained::decode_header(frame)?.1) } else { Ok(frame) }
}

fn latest(log: &dyn Log) -> rtdb_storage::Result<LogOffset> {
    match log.shared() {
        Some(shared) => shared.latest(),
        None => log.latest(),
    }
}

pub struct PartitionLogs {
    source: Arc<dyn Log>, replica: Arc<dyn Log>,
    pub source_epoch: StorageEpoch, pub replica_epoch: StorageEpoch,
    pub storage_version: StorageVersion, pub storage_epoch: StorageEpoch,
    store: Arc<dyn ObjectStore>, cache: Arc<BufferPool>, memory: Arc<MemoryBudget>,
    data_suspended: AtomicBool,
    placed_transfer: Option<rtdb_types::PlacedTransfer>,
}
impl PartitionLogs {
    pub fn new(source: Arc<dyn Log>, replica: Arc<dyn Log>, source_epoch: StorageEpoch, replica_epoch: StorageEpoch,
        storage_version: StorageVersion, storage_epoch: StorageEpoch, store: Arc<dyn ObjectStore>, cache: Arc<BufferPool>, memory: Arc<MemoryBudget>) -> Result<Arc<Self>> {
        if Arc::ptr_eq(&source, &replica) { return Err(Anomaly::incorrect("rtdb.replication/aliased-logs", "Source and replica logs must be distinct")); }
        SourcePosition::from_epoch_offset(source_epoch, -1)?;
        ReplicaPosition::from_epoch_offset(replica_epoch, -1)?;
        Ok(Arc::new(Self { source, replica, source_epoch, replica_epoch, storage_version, storage_epoch, store, cache, memory, data_suspended: AtomicBool::new(false), placed_transfer: None }))
    }
    pub fn with_placed_transfer(mut self: Arc<Self>, transfer: Option<rtdb_types::PlacedTransfer>) -> Result<Arc<Self>> {
        if let Some(transfer) = transfer {
            let invalid = || Anomaly::fault("rtdb.replication/transfer-cut", "The placed transfer has another replica interval");
            if transfer.after > transfer.through
                || transfer.debt.as_ref().is_some_and(|debt| debt.reserved_at <= transfer.after || debt.reserved_at > transfer.through)
            {
                return Err(invalid());
            }
            ReplicaPosition::from_epoch_offset(self.replica_epoch, transfer.after)?;
            ReplicaPosition::from_epoch_offset(self.replica_epoch, transfer.through)?;
            Arc::get_mut(&mut self).ok_or_else(invalid)?.placed_transfer = Some(transfer);
        }
        Ok(self)
    }

    pub(crate) fn placed_transfer(&self) -> Option<&rtdb_types::PlacedTransfer> {
        self.placed_transfer.as_ref()
    }

    pub(crate) fn is_copied_replica_position(&self, position: ReplicaPosition) -> bool {
        let offset = position.after_offset(self.replica_epoch);
        self.placed_transfer().is_some_and(|transfer| transfer.after < offset && offset <= transfer.through)
    }

    pub(crate) fn source_log_lineage(&self) -> Option<uuid::Uuid> { self.source.log_lineage() }
    pub(crate) fn replica_log_lineage(&self) -> Option<uuid::Uuid> { self.replica.log_lineage() }

    pub fn source_floor(&self) -> Result<SourcePosition> { SourcePosition::from_epoch_offset(self.source_epoch, -1) }
    pub fn replica_floor(&self) -> Result<ReplicaPosition> { ReplicaPosition::from_epoch_offset(self.replica_epoch, -1) }
    pub(crate) async fn retained_replica_start(&self) -> Result<ReplicaReplayStart> {
        let RetainedReplayStart { after, first } = self
            .replica
            .retained_replay_start()
            .await?
            .unwrap_or(RetainedReplayStart {
                after: LogOffset(-1),
                first: LogOffset(0),
            });
        if first.0 < 0 {
            return Err(Anomaly::fault(
                "rtdb/log-regressed",
                "The provider reported a negative retained replica offset",
            ));
        }
        if after.0 < -1 || after >= first || (after.0 == -1) != (first.0 == 0) {
            return Err(Anomaly::fault(
                "rtdb/log-regressed",
                "The provider reported an invalid retained replica cursor",
            ));
        }
        Ok(ReplicaReplayStart {
            after: ReplicaPosition::from_epoch_offset(self.replica_epoch, after.0)?,
            first,
        })
    }
    pub(crate) fn storage(&self) -> &Arc<dyn ObjectStore> { &self.store }
    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    pub fn store(&self) -> &Arc<dyn ObjectStore> { &self.store }

    pub(crate) fn has_exclusive_local_writers(&self) -> bool {
        self.source.has_exclusive_file_writer() && self.replica.has_exclusive_file_writer()
    }
    pub fn retains_recovery_history(&self) -> bool {
        self.source.retains_synced_history() && self.replica.retains_synced_history() && self.store.syncs_checkpoints()
    }
    pub fn uses_volatile_intake(&self) -> bool { self.source.is_volatile_intake() }
    pub fn source_position(&self, metadata: LogMetadata) -> Result<SourcePosition> { SourcePosition::from_epoch_offset(self.source_epoch, metadata.offset.0) }
    pub(crate) fn kernel_position(&self, position: ReplicaPosition) -> Result<Pos> {
        let offset = LogOffset(position.after_offset(self.replica_epoch));
        Ok(self.replica.position_at_offset(offset)?)
    }
    pub(crate) fn replica_position(&self, at: Pos) -> Result<ReplicaPosition> {
        let offset = self.replica.offset_at_position(at)?;
        Ok(ReplicaPosition::from_epoch_offset(self.replica_epoch, offset.0)?)
    }
    pub fn latest_source_position(&self) -> Result<SourcePosition> { SourcePosition::from_epoch_offset(self.source_epoch, latest(self.source.as_ref())?.0) }
    pub fn latest_replica_position(&self) -> Result<ReplicaPosition> { ReplicaPosition::from_epoch_offset(self.replica_epoch, latest(self.replica.as_ref())?.0) }
    pub(crate) async fn replica_barrier(&self, seen: Term) -> Result<ReplicaMetadata> {
        let shared = self.replica.shared().ok_or_else(|| {
            Anomaly::unsupported(
                "rtdb.storage/barrier-unsupported",
                "The replica log provider does not expose a barrier port",
            )
        })?;
        let barrier = rtdb_format::envelope::barrier::Barrier::new(seen, *uuid::Uuid::new_v4().as_bytes())?;
        let observed = shared.read_back_barrier(barrier).await?;
        if observed.offset.0 < 0 {
            return Err(Anomaly::fault("rtdb/log-regressed", "The replica barrier has no position"));
        }
        Ok(ReplicaMetadata {
            position: ReplicaPosition::from_epoch_offset(self.replica_epoch, observed.offset.0)?,
            timestamp: observed.timestamp,
        })
    }

    pub(crate) async fn read_kafka_replica_at(
        &self,
        at: rtdb_types::kernel::Pos,
        timeout: std::time::Duration,
    ) -> Result<rtdb_storage::log::StoredLogRecord> {
        let requested = at.0.checked_sub(1).and_then(|offset| i64::try_from(offset).ok())
            .ok_or_else(|| Anomaly::incorrect("rtdb.replication/replay-position", "Invalid Kafka replica position"))?;
        let shared = self.replica.shared().ok_or_else(|| Anomaly::unsupported(
            "rtdb.storage/stored-replay-unsupported",
            "The replica log provider does not attest replayed frame bytes",
        ))?;
        let mut tail = shared.read_after(LogOffset(requested - 1)).await?;
        let head = tail.poll_head(timeout).await?.filter(|head| head.metadata.offset.0 == requested)
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.replication/missing-replay-frame", "Kafka did not return the exact replica position"))?;
        let allocation = self.memory.reserve(head.allocation_bound)?;
        let record = tail.read_stored_head(head, ReadReservation::new(head.allocation_bound, allocation)).await?;
        if record.record.metadata != head.metadata {
            return Err(Anomaly::fault("rtdb/log-regressed", "Kafka replaced the prepared replica frame"));
        }
        Ok(record)
    }

    pub(crate) async fn fresh_replica_target(
        &self,
        seen: Term,
        applied_at_request: rtdb_types::kernel::Pos,
        requested: rtdb_types::kernel::Pos,
    ) -> Result<rtdb_types::kernel::Pos> {
        let observed = self.replica_barrier(seen).await?;
        let barrier = LogOffset(observed.position.after_offset(self.replica_epoch));
        admit_fresh_replica_target(applied_at_request, requested, barrier)
    }

    pub(crate) async fn append_replica_claim(&self, header: rtdb_types::kernel::Header, term: Term, nonce: [u8; 16], now: Timestamp) -> Result<rtdb_storage::log::StoredAppend> {
        use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame};

        let shared = self.replica.shared().ok_or_else(|| Anomaly::unsupported(
            "rtdb.storage/stored-append-unsupported",
            "The replica log provider does not attest appended frame bytes",
        ))?;
        let frame = ChainedReplicaFrame { header, term, sequence: TermSequence(0), body: ChainedBody::Claim(nonce) };
        let payload = EncodedPayload::encode(128, &self.memory, || frame.encode())?;
        shared.append_stored(payload, now).await
    }

    /// A `Publish`, `RootPublish` or `Removed` frame, sequenced in the writer's term like any replica record.
    /// Durable on return, with the digest of the stored bytes the next kernel frame chains from.
    pub(crate) async fn append_kernel(&self, frame: ChainedReplicaFrame, now: Timestamp, memory: &Arc<MemoryBudget>) -> Result<(ReplicaMetadata, rtdb_types::kernel::Digest)> {
        let shared = self.replica.shared().ok_or_else(|| Anomaly::unsupported(
            "rtdb.storage/stored-append-unsupported",
            "The replica log provider does not attest appended frame bytes",
        ))?;
        let size = match &frame.body {
            ChainedBody::DropTables(batch) => batch.encoded_len_bound()
                .and_then(|length| length.checked_add(128))
                .ok_or_else(size_overflow)?,
            ChainedBody::SketchesDropped(tables) => chained::sketch_drop_encoded_len_bound(tables.len())
                .ok_or_else(size_overflow)?,
            ChainedBody::Removed(removed) => {
                chained::removal_encoded_len_bound(removed.names.len()).ok_or_else(size_overflow)?
            }
            _ => 4096,
        };
        let payload = EncodedPayload::encode(size, memory, || frame.encode())?;
        let stored = shared.append_stored(payload, now).await?;
        let position = ReplicaPosition::from_epoch_offset(self.replica_epoch, stored.metadata.offset.0)?;
        Ok((ReplicaMetadata { position, timestamp: stored.metadata.timestamp }, stored.digest))
    }

    /// An empty epoch has no replica position that startup must wait to read.
    pub fn startup_replica_target(&self) -> Result<Option<ReplicaPosition>> {
        let offset = latest(self.replica.as_ref())?.0;
        if offset < 0 { Ok(None) } else { Ok(Some(ReplicaPosition::from_epoch_offset(self.replica_epoch, offset)?)) }
    }
    pub async fn source_tail(&self, after: SourcePosition) -> Result<Box<dyn LogTail>> { self.source.tail(LogOffset(after.after_offset(self.source_epoch))).await.map_err(Into::into) }
    pub async fn replica_tail(&self, after: ReplicaPosition) -> Result<Box<dyn LogTail>> {
        Ok(self.replica.tail(LogOffset(after.after_offset(self.replica_epoch))).await?)
    }
    pub(crate) async fn source_replay(&self, after: SourcePosition) -> Result<PartitionReplay> {
        Ok(open_replay(self.source.as_ref(), LogOffset(after.after_offset(self.source_epoch))).await?)
    }
    pub(crate) async fn replica_replay(&self, after: ReplicaPosition) -> rtdb_storage::Result<PartitionReplay> {
        open_replay(self.replica.as_ref(), LogOffset(after.after_offset(self.replica_epoch))).await
    }
    pub(crate) async fn recovery_tail(&self, after: ReplicaPosition) -> rtdb_storage::Result<Option<PartitionReplay>> {
        let offset = after.after_offset(self.replica_epoch);
        let tail = if let Some(shared) = self.replica.shared() {
            Some(shared.read_after(LogOffset(offset)).await?)
        } else {
            self.replica.recovery_tail(LogOffset(offset)).await?.map(|tail| -> PartitionReplay { tail })
        };
        if tail.is_none()
            && let Some(LogOffset(first_retained)) = self.replica.retained_floor().await?
            && let Some(requested) = crate::replay_floor::missing_replay_offset(offset, first_retained)
        {
            return Err(StorageError::UnavailableLogRange { requested, first_retained });
        }
        Ok(tail)
    }
    pub(crate) fn is_recovery_prefix_gap(&self, after: ReplicaPosition, error: &StorageError) -> bool {
        match error {
            StorageError::UnavailableLogRange { requested, first_retained } =>
                crate::replay_floor::missing_replay_offset(after.after_offset(self.replica_epoch), *first_retained) == Some(*requested),
            _ => false,
        }
    }
    pub async fn source_range(&self, from: SourcePosition, to: SourcePosition) -> Result<Box<dyn rtdb_storage::log::LogRange>> {
        let (from, to) = inspection_offsets(from.0, to.0, self.source_epoch)?;
        self.source.range(from, to).await.map_err(Into::into)
    }
    pub async fn replica_range(&self, from: ReplicaPosition, to: ReplicaPosition) -> Result<Box<dyn rtdb_storage::log::LogRange>> {
        let (from, to) = inspection_offsets(from.0, to.0, self.replica_epoch)?;
        self.replica.range(from, to).await.map_err(Into::into)
    }

    pub fn validate_source_boundary(&self, database: &str, after: SourcePosition) -> Result<()> {
        let offset = after.after_offset(self.source_epoch);
        let future_epoch = after.0 >= 0 && after.epoch() > self.source_epoch;
        if !future_epoch {
            self.source.establish_source_checkpoint(LogOffset(offset));
        }
        let latest = latest(self.source.as_ref())?.0;
        if future_epoch || offset > latest {
            let log_state = if latest == -1 { "the log is empty".to_owned() } else { format!("epoch={}, offset={latest}", self.source_epoch.0) };
            let message = format!("Database '{database}' failed to start due to an invalid transaction log state ({log_state}) \
                that does not correspond with the latest processed message (epoch={} and offset={}).\n\n\
                Please see https://docs.xtdb.com/ops/backup-and-restore/out-of-sync-log.html for more information and next steps.", after.epoch().0, after.offset());
            return Err(Anomaly::fault("xtdb/out-of-sync-log", message)
                .with_context("persisted-position", after.0.into()).with_context("source-latest-offset", latest.into()));
        }
        Ok(())
    }
    pub async fn append_source(&self, message: &SourceMessage, now: Timestamp) -> Result<SourcePosition> {
        let payload = EncodedPayload::encode(message.encoded_len(), &self.memory, || message.encode())?;
        self.append_source_encoded(payload, now).await
    }
    pub async fn append_source_encoded(&self, payload: Bytes, now: Timestamp) -> Result<SourcePosition> {
        let receipt = match self.source.shared() {
            Some(shared) => shared.append(payload, now).await?,
            None => self.source.enqueue(payload, now).await?,
        };
        let metadata = receipt.durable().await?;
        self.source_position(metadata)
    }
    pub(crate) async fn append_source_interactive(&self, request: rtdb_tx::SourceTransaction, now: Timestamp) -> Result<SourcePosition> {
        let bytes = request.local_interactive_retained_bytes()
            .ok_or_else(|| Anomaly::fault("rtdb.replication/interactive-intake", "Local intake requires staged interactive effects"))?;
        let attachment = LocalLogAttachment::new(request, bytes);
        let receipt = self.source.enqueue_local_attachment(Bytes::from_static(LOCAL_INTERACTIVE_MARKER), attachment, now).await?;
        self.source_position(receipt.durable().await?)
    }

    pub async fn enqueue_replica(&self, envelope: &ReplicaEnvelope, now: Timestamp) -> Result<ReplicaReceipt> {
        if matches!(&envelope.message, ReplicaBody::ResolvedTx(tx) if tx.acceptance_stage.is_some()) {
            return Err(Anomaly::fault("rtdb.replication/strict-dispatch-clock", "Strict replica writes require the live writer clock"));
        }
        self.enqueue_replica_with(envelope.term, envelope.term_sequence, &envelope.message, || now, true, |_| Ok(())).await
    }
    pub(crate) fn data_suspended(&self) -> bool { self.data_suspended.load(Ordering::Acquire) }
    pub(crate) fn suspend_data(&self, suspend: bool) { self.data_suspended.store(suspend, Ordering::Release); }
    pub(crate) fn require_data_intake(&self) -> Result<()> {
        if self.data_suspended() {
            return Err(Anomaly::new(AnomalyCategory::Busy, APPEND_CAPACITY, "The replica log is freeing ordinary write capacity"));
        }
        Ok(())
    }
    pub(crate) async fn available_append_capacity(&self) -> Result<Option<AppendCapacity>> {
        Ok(self.replica.available_append_capacity().await?)
    }
    pub(crate) fn record_source_applied(&self, position: SourcePosition) {
        self.source.record_applied(LogOffset(position.after_offset(self.source_epoch)));
    }
    pub(crate) fn replica_guarded_append_limit(&self) -> Option<usize> { self.replica.maximum_guarded_append_bytes() }
    pub(crate) fn replica_timed_original_append_limit(&self) -> Option<usize> {
        self.replica.maximum_timed_original_append_bytes()
    }

    pub(crate) fn chains_replica(&self, body: &ReplicaBody) -> bool {
        self.replica.shared().is_some() && match body {
            ReplicaBody::ResolvedTx(tx) => tx.db_op.is_none() && tx.external_source_token.is_none() && tx.acceptance_stage.is_none(),
            ReplicaBody::NoOp(noop) => !crate::serving::is_funded_original(noop),
            _ => true,
        }
    }

    fn encode_replica(&self, term: Term, sequence: Option<TermSequence>, body: &ReplicaBody, header: Option<Header>, memory: &Arc<MemoryBudget>) -> Result<AppendBuffer> {
        let chained = header.map(|header| -> Result<_> {
            let sequence = sequence.ok_or_else(|| Anomaly::fault("rtdb/log-regressed", "The chained append has no sequence"))?;
            Ok((header, sequence))
        }).transpose()?;
        let length = match chained {
            Some((_, sequence)) => ChainedReplicaFrame::ordinary_encoded_len(term, sequence, body)?,
            None => ReplicaEnvelope::encoded_body_len(term, sequence, body),
        };
        let (prefix, suffix) = self.replica.append_headroom();
        let capacity = length.checked_add(prefix).and_then(|bytes| bytes.checked_add(suffix)).ok_or_else(size_overflow)?;
        let mut charge = memory.reserve(encoded_allocation(length)?)?;
        let mut output = BytesMut::with_capacity(capacity);
        output.resize(prefix, 0);
        match chained {
            Some((header, sequence)) => ChainedReplicaFrame::encode_ordinary(header, term, sequence, body, &mut output)?,
            None => ReplicaEnvelope::encode_body(term, sequence, body, &mut output),
        }
        let retained = output.capacity().max(length.checked_add(256).ok_or_else(size_overflow)?);
        Arc::get_mut(&mut charge).expect("payload encoding owns its reservation").shrink_to(retained)?;
        Ok(AppendBuffer::new(output, prefix, charge))
    }

    pub(crate) fn prepay_interactive_replica(&self, body: &ReplicaBody, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryBudget>> {
        let size = if self.chains_replica(body) {
            ChainedReplicaFrame::ordinary_encoded_len(Term(-1), TermSequence(-1), body)?
        } else {
            ReplicaEnvelope::maximum_encoded_len(body)
        };
        let maximum = self.replica.maximum_append_bytes().ok_or_else(|| Anomaly::unsupported(
            "rtdb/interactive-inline", "The standalone log must declare its inline capacity",
        ))?;
        if size > maximum {
            return Err(Anomaly::incorrect("rtdb/interactive-inline", "The prepared transaction exceeds the local log's inline capacity")
                .with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded));
        }
        let read = size.checked_add(1024).and_then(|bytes| bytes.checked_mul(2)).ok_or_else(size_overflow)?;
        let decode = replica_decode_bound(read)?;
        let encode = encoded_allocation(size)?;
        let reserved = encode.checked_add(read).and_then(|bytes| bytes.checked_add(decode))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_overflow)?;
        memory.prepay(reserved)
    }

    pub(crate) async fn enqueue_replica_with(&self, term: Term, sequence: Option<TermSequence>, body: &ReplicaBody, clock: impl Fn() -> Timestamp + Send + Sync,
        allow_offload: bool, before_enqueue: impl FnOnce(&[u8]) -> Result<()>) -> Result<ReplicaReceipt> {
        self.enqueue_replica_in(term, sequence, body, None, clock, allow_offload, before_enqueue, &self.memory).await
    }

    pub(crate) async fn enqueue_replica_in(&self, term: Term, sequence: Option<TermSequence>, body: &ReplicaBody, header: Option<Header>, clock: impl Fn() -> Timestamp + Send + Sync,
        allow_offload: bool, before_enqueue: impl FnOnce(&[u8]) -> Result<()>, memory: &Arc<MemoryBudget>) -> Result<ReplicaReceipt> {
        let stage = match body {
            ReplicaBody::ResolvedTx(tx) => tx.checked_acceptance_stage()?
                .map(|stage| (stage.clock_upper, stage.cutoff, stage.db_log)),
            ReplicaBody::NoOp(message) => crate::serving::funded_guard(message)?
                .map(|(upper, cutoff, db_log)| (upper, cutoff, Some(db_log))),
            _ => None,
        };
        let mut payload = self.encode_replica(term, sequence, body, header, memory)?;
        before_enqueue(replica_body_bytes(payload.payload(), header.is_some())?)?;
        if let Some((upper, cutoff, db_log)) = stage {
            let guard = GuardedAppend::new(&clock, upper, cutoff, db_log);
            let receipt = self.replica.enqueue_buffer(&mut payload, AppendMode::Guarded(guard)).await.map_err(|error| match error {
                error @ StorageError::GuardedAppendCutoff => Anomaly::new(AnomalyCategory::Unavailable, STRICT_DISPATCH_CUTOFF, error.to_string()),
                error @ StorageError::GuardedAppendUnavailable => Anomaly::new(AnomalyCategory::Unavailable, STRICT_DISPATCH_UNAVAILABLE, error.to_string()),
                error => error.into(),
            })?;
            return Ok(ReplicaReceipt { receipt: ReplicaCompletion::Legacy(receipt), epoch: self.replica_epoch, log: Arc::clone(&self.replica) });
        }
        let now = clock();
        // An offload reference is charged for the body it replaces.
        let fenced_terminal = match body {
            ReplicaBody::ResolvedTx(tx) => tx.placed_slot_terminal.as_deref()
                .map(rtdb_types::PlacedTerminal::decode).transpose()?.is_some_and(|terminal| terminal.fenced),
            _ => false,
        };
        let maintenance = is_maintenance(
            body, sequence.map(|sequence| sequence.0), false, fenced_terminal,
        );
        let receipt = match self.append_replica_buffer(&mut payload, now, maintenance, header.is_some()).await {
            Ok(receipt) => receipt,
            Err(StorageError::MessageTooLarge { .. }) if allow_offload => {
                let payload_id = uuid::Uuid::new_v4().to_string();
                let encoded = payload.into_bytes();
                let body = replica_body_bytes(&encoded, header.is_some())?;
                let mut proxy = ReplicaEnvelope::offloaded_body(term, sequence, self.storage_version, self.storage_epoch, payload_id, body);
                let payload = encoded.slice_ref(body);
                let key = proxy.oversized_payload(self.storage_version, self.storage_epoch)?
                    .ok_or_else(|| Anomaly::fault("rtdb.replication/offload", "An offloaded body names no payload"))?;
                let key = ObjectKey::new(key)?;
                if let Some(version) = self.replica.publish_replica_payload(self.store.as_ref(), &key, payload).await? {
                    proxy.bind_offload_publication(version)?;
                }
                let mut payload = self.encode_replica(proxy.term, proxy.term_sequence, &proxy.message, header, memory)?;
                self.append_replica_buffer(&mut payload, now, maintenance, header.is_some()).await?
            }
            Err(error) => return Err(error.into()),
        };
        Ok(ReplicaReceipt { receipt, epoch: self.replica_epoch, log: Arc::clone(&self.replica) })
    }
    async fn append_replica_buffer(&self, payload: &mut AppendBuffer, now: Timestamp, maintenance: bool, chained: bool) -> rtdb_storage::Result<ReplicaCompletion> {
        match self.replica.shared() {
            Some(shared) if chained => payload.append_stored(shared, now).await.map(ReplicaCompletion::Stored),
            Some(shared) => payload.append(shared, now).await.map(ReplicaCompletion::Legacy),
            None if chained => Err(StorageError::Task("The replica log cannot attest a chained append".into())),
            None => {
                let mode = if maintenance { AppendMode::Maintenance(now) } else { AppendMode::Ordinary(now) };
                self.replica.enqueue_buffer(payload, mode).await.map(ReplicaCompletion::Legacy)
            }
        }
    }
    pub fn decode_replica(&self, record: LogRecord) -> Result<Option<ReplicaRecord>> {
        self.decode_inspection(record, None)
    }

    fn decode_inspection(&self, mut record: LogRecord, reservation: Option<Arc<MemoryReservation>>) -> Result<Option<ReplicaRecord>> {
        if let Ok((_, body)) = chained::decode_header(&record.payload) {
            ReplicaPosition::from_epoch_offset(self.replica_epoch, record.metadata.offset.0)?;
            let budget = match &reservation {
                Some(reservation) => Arc::clone(reservation),
                None => self.memory.reserve(replica_decode_bound(record.payload.len())?)?,
            };
            if !matches!(ChainedReplicaFrame::decode(record.payload.clone())?.body, ChainedBody::Replica(_)) {
                return Ok(None);
            }
            record.payload = record.payload.slice_ref(body);
            return Ok(self.decode_readback(record, None, Some(budget), None, None)?.known());
        }
        Ok(self.decode_readback(record, None, reservation, None, None)?.known())
    }
    pub(crate) fn decode_detached_replica(&self, record: LogRecord) -> Result<Option<ReplicaRecord>> {
        let reservation = self.memory.reserve(replica_decode_bound(record.payload.len())?)?;
        Ok(self.decode_reserved_replica(record, reservation)?.map(|mut record| {
            charge_detached_tables(Arc::make_mut(&mut record.envelope), &record.reservation);
            record
        }))
    }
    pub(crate) fn decode_reserved_replica(&self, record: LogRecord, reservation: Arc<MemoryReservation>) -> Result<Option<ReplicaRecord>> {
        self.decode_inspection(record, Some(reservation))
    }
    pub(crate) fn decode_readback(&self, record: LogRecord, attestation: Option<ReplicaFrameAttestation>, reservation: Option<Arc<MemoryReservation>>, own_term: Option<Term>,
        pending_fingerprint: Option<&dyn Fn(Option<TermSequence>) -> Option<ReplicaFingerprint>>) -> Result<DecodedReplica> {
        let separately_charged_delivery = reservation.is_some();
        let reservation = match reservation {
            Some(reservation) => reservation,
            None => self.memory.reserve(replica_decode_bound(record.payload.len())?)?,
        };
        let metadata = ReplicaMetadata { position: ReplicaPosition::from_epoch_offset(self.replica_epoch, record.metadata.offset.0)?, timestamp: record.metadata.timestamp };
        let selector = attestation.as_ref().and_then(|frame| frame.authenticated).map(|frame| frame.header.coordinate);
        let check_selector = |term, sequence| {
            if selector.is_some_and(|selector| !selector.matches_replica(term, sequence)) {
                return Err(Anomaly::fault(
                    "rtdb/log-regressed",
                    "Replica record disagrees with its authenticated selector",
                ));
            }
            Ok(())
        };
        let mut observed = None;
        if let Some(pending_fingerprint) = pending_fingerprint
            && let Some(peek) = ReplicaPeek::read(&record.payload)
            && Some(peek.term) == own_term
            && let ReplicaPeekBody::Resolved { tx_id, search_delta, .. } = peek.body
            && let Some(expected) = pending_fingerprint(peek.term_sequence)
        {
            let digest = fingerprint(&record.payload);
            if expected == digest {
                check_selector(peek.term, peek.term_sequence)?;
                let envelope = ReplicaEnvelope { term: peek.term, term_sequence: peek.term_sequence,
                    message: ReplicaBody::ResolvedTx(proto::ResolvedTx {
                        tx_id, search_delta: search_delta.map(|delta| record.payload.slice_ref(delta)), ..Default::default()
                    }) };
                return Ok(DecodedReplica::Known(ReplicaRecord {
                    metadata, envelope: Arc::new(envelope), reservation, fingerprint: Some(digest), link: None, oversized_delivery: None,
                }));
            }
            observed = Some(digest);
        }
        let (frame, link) = if chained::decode_header(&record.payload).is_ok() {
            let attestation = attestation.ok_or_else(|| Anomaly::unsupported(
                "rtdb.storage/stored-replay-unsupported",
                "The replica delivery has no stored-frame attestation",
            ))?;
            let frame = ChainedReplicaFrame::decode(record.payload.clone())?;
            check_selector(frame.term, Some(frame.sequence))?;
            let ChainedBody::Replica(body) = frame.body else {
                return Ok(DecodedReplica::Kernel(KernelRecord {
                    metadata, frame, stored: attestation.digest, reservation,
                }));
            };
            let ordinary = ReplicaFrame { term: frame.term, term_sequence: Some(frame.sequence), message: Some(body) };
            (ordinary, Some((frame.header, attestation.digest)))
        } else {
            // A prepared replay delivery releases its separate read charge after decoding.
            let frame = if separately_charged_delivery { ReplicaFrame::decode(&record.payload)? }
                else { ReplicaFrame::decode_bytes(record.payload.clone())? };
            (frame, None)
        };
        let (term, sequence) = (frame.term, frame.term_sequence);
        check_selector(term, sequence)?;
        let Some(envelope) = frame.into_envelope() else { return Ok(DecodedReplica::Unrecognized { term, sequence }); };
        if let ReplicaBody::NoOp(message) = &envelope.message
            && let Some((_, _, cutoff)) = crate::serving::funded_guard(message)?
            && record.timed_original != Some(cutoff)
        {
            return Err(Anomaly::fault("rtdb/timed-original-proof",
                "The replica delivery does not attest the funded record's original log cutoff"));
        }
        let fingerprint = if Some(term) == own_term && matches!(&envelope.message, ReplicaBody::ResolvedTx(_) | ReplicaBody::OversizedMessage(_)) {
            let bytes = replica_body_bytes(&record.payload, link.is_some())?;
            Some(observed.unwrap_or_else(|| fingerprint(bytes)))
        } else { None };
        let oversized = matches!(&envelope.message, ReplicaBody::OversizedMessage(_));
        if oversized && self.replica.requires_replica_payload_permit() && record.replica_objects.is_none() {
            return Err(Anomaly::fault("rtdb.replication/oversized-delivery",
                "The hosted replica returned a pointer without its payload permit"));
        }
        let oversized_delivery = oversized.then_some(record);
        Ok(DecodedReplica::Known(ReplicaRecord { metadata, envelope: Arc::new(envelope), reservation, fingerprint, link, oversized_delivery }))
    }
    /// Admission runs on the outer envelope before this fetch; a held block receives the resolved body.
    pub async fn resolve_oversized(&self, record: ReplicaRecord) -> Result<ReplicaRecord> {
        self.resolve_oversized_for_readback(record, None).await
    }

    pub(crate) async fn resolve_oversized_for_readback(&self, mut record: ReplicaRecord, expected: Option<ReplicaFingerprint>) -> Result<ReplicaRecord> {
        let decode = OversizedDecode::Retained(expected);
        if record.oversized_delivery.as_ref().is_some_and(|delivery| delivery.replica_objects.is_some()) {
            return self.resolve_oversized_fresh_with(record, decode).await;
        }
        let Some(key) = record.envelope.oversized_payload(self.storage_version, self.storage_epoch)? else { return Ok(record); };
        let delivery = record.take_oversized_delivery()?;
        let key = ObjectKey::new(key)?;
        let lease = IoRegion::retaining(Arc::new(delivery), self.cache.get(&key)).await?;
        self.decode_oversized(record, lease, decode)
    }

    pub(crate) async fn resolve_oversized_fresh(&self, record: ReplicaRecord) -> Result<ReplicaRecord> {
        self.resolve_oversized_fresh_with(record, OversizedDecode::Retained(None)).await
    }

    pub(crate) async fn resolve_oversized_fresh_detached(&self, record: ReplicaRecord) -> Result<ReplicaRecord> {
        self.resolve_oversized_fresh_with(record, OversizedDecode::Detached).await
    }

    async fn resolve_oversized_fresh_with(&self, mut record: ReplicaRecord, decode: OversizedDecode) -> Result<ReplicaRecord> {
        let Some(key) = record.envelope.oversized_payload(self.storage_version, self.storage_epoch)? else { return Ok(record); };
        let delivery = record.take_oversized_delivery()?;
        let key = ObjectKey::new(key)?;
        if let Some(custody) = &delivery.replica_objects {
            if !custody.matches(delivery.metadata.offset, &key) {
                return Err(Anomaly::fault("rtdb.replication/oversized-delivery",
                    "The replica payload permit does not match this delivery"));
            }
            let payload = custody.redeem(self.store.as_ref(), &self.memory).await?;
            return self.decode_oversized(record, payload, decode);
        }
        IoRegion::retaining(Arc::new(delivery), async {
            let store = &self.store;
            let length = usize::try_from(store.head_fresh(&key).await?.size).map_err(|_| size_overflow())?;
            let allocation = store.exact_object_allocation(&key, length)?;
            let reservation = self.memory.reserve(allocation.retained_bytes)?;
            let scratch = (allocation.scratch_bytes > 0).then(|| self.memory.reserve(allocation.scratch_bytes)).transpose()?;
            let read = ReadReservation::funded(length, Arc::clone(&reservation), scratch);
            let bytes = read.retaining_io(store.get_fresh_exact(&key, length)).await?;
            drop(read);
            self.decode_oversized(record, ChargedPayload { bytes, _reservation: reservation }, decode)
        }).await
    }

    fn decode_oversized(
        &self, record: ReplicaRecord, payload: impl AsRef<[u8]> + Send + 'static, decode: OversizedDecode,
    ) -> Result<ReplicaRecord> {
        let reservation = self.memory.reserve(replica_decode_bound(payload.as_ref().len())?)?;
        let digest = (record.fingerprint.is_some() || matches!(decode, OversizedDecode::Retained(Some(_))))
            .then(|| fingerprint(payload.as_ref()));
        let envelope = match decode {
            OversizedDecode::Detached => {
                let mut envelope = record.envelope.unwrap_payload(payload.as_ref())?;
                charge_detached_tables(&mut envelope, &reservation);
                envelope
            }
            OversizedDecode::Retained(expected) => {
                let payload = Bytes::from_owner(payload);
                if let (Some(digest), ReplicaBody::OversizedMessage(reference)) = (digest, &record.envelope.message)
                    && Some(digest) == expected && reference.payload_sha256.as_deref() == Some(digest.as_slice())
                    && let Some(peek) = ReplicaPeek::read(&payload)
                    && (peek.term, peek.term_sequence) == (record.envelope.term, record.envelope.term_sequence)
                    && let ReplicaPeekBody::Resolved { tx_id, search_delta, .. } = peek.body
                {
                    ReplicaEnvelope { term: peek.term, term_sequence: peek.term_sequence, message: ReplicaBody::ResolvedTx(proto::ResolvedTx {
                        tx_id, search_delta: search_delta.map(|delta| payload.slice_ref(delta)), ..Default::default()
                    }) }
                } else { record.envelope.unwrap_payload_bytes(payload)? }
            }
        };
        if let ReplicaBody::NoOp(message) = &envelope.message
            && crate::serving::is_funded_original(message)
        {
            return Err(Anomaly::fault("rtdb/timed-original-proof", "A funded original must be an inline replica record"));
        }
        let fingerprint = record.fingerprint.and(digest);
        Ok(ReplicaRecord { metadata: record.metadata, envelope: Arc::new(envelope), reservation, fingerprint, link: record.link, oversized_delivery: None })
    }
}

fn charge_detached_tables(envelope: &mut ReplicaEnvelope, reservation: &Arc<MemoryReservation>) {
    // Arrow can retain the copied table bytes after the decoded record is dropped.
    if let ReplicaBody::ResolvedTx(tx) = &mut envelope.message {
        for bytes in tx.table_data.values_mut().filter(|bytes| !bytes.is_empty()) {
            *bytes = Bytes::from_owner(ChargedPayload {
                bytes: std::mem::take(bytes),
                _reservation: Arc::clone(reservation),
            });
        }
    }
}

impl ReplicaRecord {
    fn take_oversized_delivery(&mut self) -> Result<LogRecord> {
        self.oversized_delivery.take().ok_or_else(|| Anomaly::fault(
            "rtdb.replication/oversized-delivery", "An offloaded replica record has no admitted delivery",
        ))
    }
}

impl DecodedReplica {
    fn known(self) -> Option<ReplicaRecord> {
        match self { Self::Known(record) => Some(record), Self::Kernel(_) | Self::Unrecognized { .. } => None }
    }
}

fn inspection_offsets(from: i64, to: i64, epoch: StorageEpoch) -> Result<(LogOffset, LogOffset)> {
    if from >= to { return Ok((LogOffset(0), LogOffset(0))); }
    let base = SourcePosition::from_epoch_offset(epoch, 0)?.0;
    let from = from.checked_sub(base).filter(|offset| (0..(1_i64 << 48)).contains(offset));
    let to = to.checked_sub(base).filter(|offset| (0..=(1_i64 << 48)).contains(offset));
    match (from, to) {
        (Some(from), Some(to)) => Ok((LogOffset(from), LogOffset(to))),
        _ => Err(Anomaly::incorrect("xtdb/log-epoch-mismatch", "Inspection bounds must belong to the configured log epoch")),
    }
}

fn admit_fresh_replica_target(
    applied_at_request: rtdb_types::kernel::Pos,
    requested: rtdb_types::kernel::Pos,
    barrier: LogOffset,
) -> Result<rtdb_types::kernel::Pos> {
    use rtdb_types::kernel::Pos;

    let target = Pos::from_zero_based_offset(barrier.0).ok_or_else(|| {
        Anomaly::fault(
            "rtdb/log-regressed",
            "The replica barrier has no position",
        )
    })?;
    let predecessor = barrier.0.cast_unsigned();
    rtdb_fold::token::admit_fresh_token(applied_at_request.max(requested).0, predecessor).map_err(
        |error| {
            Anomaly::fault(
                "rtdb/log-regressed",
                format!(
                    "Replica barrier at {} is behind required cut {}",
                    error.head, error.requested
                ),
            )
        },
    )?;
    Ok(target)
}

#[cfg(test)]
mod fresh_target_tests {
    use super::{LogOffset, admit_fresh_replica_target};
    use rtdb_types::kernel::Pos;

    #[test]
    fn recovery_fresh_target_refuses_a_barrier_behind_the_token_or_invocation() {
        for (installed, requested) in [(Pos(2), Pos(3)), (Pos(3), Pos(2))] {
            let refused =
                admit_fresh_replica_target(installed, requested, LogOffset(2)).unwrap_err();
            assert_eq!(refused.code, "rtdb/log-regressed");
        }
        assert_eq!(
            admit_fresh_replica_target(Pos(2), Pos(3), LogOffset(3)).unwrap(),
            Pos(4)
        );
        assert_eq!(
            admit_fresh_replica_target(Pos(0), Pos(0), LogOffset(0)).unwrap(),
            Pos(1)
        );
        assert!(admit_fresh_replica_target(Pos(0), Pos(0), LogOffset(-1)).is_err());
    }
}

fn encoded_allocation(payload: usize) -> Result<usize> {
    payload.checked_add(64).and_then(|bytes| bytes.checked_mul(4)).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_overflow)
}
pub(crate) fn replica_decode_bound(payload_len: usize) -> Result<usize> {
    payload_len.checked_mul(4).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_overflow)
}
fn size_overflow() -> Anomaly { Anomaly::fault("rtdb.replication/payload-size", "Replica payload size overflow") }
