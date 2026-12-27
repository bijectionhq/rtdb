//! Prepares and acknowledges log appends under a single writer authority.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod append_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod append_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod append_w33_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod send_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stamped;

use std::convert::Infallible;

use self::send_step::{Timely, ends_claim, timely};
use super::*;
use super::commit_run::{self, Ask, Refusal, Told};
use super::stages::{Published, binding, publish_order};
use crate::acknowledged::Frame;
use rtdb_effects::plan::{drive, lent};
use rtdb_history::LogWork;
use rtdb_log::segment_log::{CapturedFrame, PreparedFrame};
use rtdb_unit_store::lineage::fork_fence::{FenceGate, GateCheck, GateTicket};
use rtdb_value::tighter_limit::tighter_limit;

impl Append {
    /// Compare the ordered request as the record keeps it: the arm it applied, and the commitments to its guards and its
    /// other arm, with operation order and client admission commitment. A scoped retry key alone can collide.
    pub(super) fn matches_request(&self, database: [u8; 16], request: &GuardedWrite, namespace: Option<[u8; 32]>) -> bool {
        let Some(tx) = self.transaction() else { return false };
        binding::matches(
            database, self.version.0,
            &binding::Request {
                source: tx.receipt(),
                namespace: tx.receipt_namespace(),
                body: tx.recorded_request(),
            },
            &binding::Request {
                source: &request.key,
                namespace,
                body: || tx.recorded_form(request),
            },
        )
    }

    /// The transaction this append records, read in memory rather than decoded from the entry.
    pub(super) fn transaction(&self) -> Option<&rtdb_tx::transact::ResolvedTransact> {
        self.decision.as_ref().map(crate::speculation::HeadDecision::transaction)
    }

    /// Whether this record can owe a ledger entry. The fold refuses an owed erase whose receipt has no deadline, so none is missed.
    fn records_erasure(&self) -> bool {
        self.transaction().is_some_and(|tx| tx.receipt().erasure.is_some())
    }

    /// The sections the frame carries. Empty while a decision's encoding is deferred.
    pub(super) fn sections(&self) -> &rtdb_history::Entry {
        append_step::sections(self.decision.as_ref().and_then(crate::speculation::HeadDecision::body), &self.entry.sections)
    }

    /// Encodes the decision's body if that was deferred off the writer actor.
    fn materialize_decision(&mut self) -> Result<()> {
        if let Some(decision) = self.decision.take() {
            self.decision = Some(decision.materialize()?);
        }
        Ok(())
    }

    /// Shows a test the sections the frame will carry before it is encoded.
    #[cfg(test)]
    pub(in crate::pipeline) fn materialize_entry(&mut self) -> Result<()> {
        self.materialize_decision()?;
        self.entry.sections = self.sections().clone();
        Ok(())
    }

    /// Whether this control records a client's command rather than work the writer owes: a history pin placed or
    /// renewed, or a turn reserved or redeemed. Such a command must not take the headroom its own release, a turn's end
    /// and the flush that trims the log need, so it is admitted under the client ceiling.
    /// Ending or lapsing a turn and releasing a pin settle earlier commands and keep their classes.
    fn records_client_command(&self) -> bool {
        use rtdb_value::schema::Schema;
        let turn = matches!(self.entry.record, Record::Reservation(ReservationRecord {
            event: ReservationEvent::Reserved { .. } | ReservationEvent::Redeemed { .. }, ..
        }));
        append_step::client_command(turn, self.entry.sections.section(rtdb_fold_persisted::sections::HistoryPin::NAME).is_some())
    }
}

pub(in crate::pipeline) struct Authority {
    pub(super) db_log: SegmentLog,
    /// What the seat admits, which stands as long as the seat does.
    pub(super) admission: crate::WriterAdmission,
    pub(super) leave: super::leave::LeaveAsks,
    pub(super) hold_gate: Option<Arc<FenceGate>>,
    pub(super) memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub(super) due_reporter: Option<Arc<dyn rtdb_fold_persisted::obligations::DueReporter>>,
    pub(super) row_expiry: super::super::expiry::OwnerExpiry,
    pub(super) wall: Arc<dyn logkeeper_effects::WallClock>,
    pub(in crate::pipeline) writer_epoch: AppendAuthority,
    pub(super) next: Lsn,
    /// The writer's stream map, which places each frame it appends on the version line.
    pub(super) stream: FrameCoordinates,
    pub(super) budget: LogBudget,
    /// Where the budget's count of erasures past the evidence limit outlives this authority.
    pub(super) erasures_past_limit: super::super::kept_evidence::ErasuresPastLimit,
    pub(super) wal_schemas: Arc<rtdb_format::batch_ipc::SchemaRegistry>,
    pub(super) wal_emitted: Arc<std::sync::RwLock<std::collections::BTreeSet<rtdb_format::batch_ipc::SchemaId>>>,
    /// The writer's runtime port: where a grouped append seals its frames. Sealing can await key assignment, so a
    /// large group is sealed by tasks the port runs beside the writer; a port without an executor (a paused
    /// current-thread runtime) runs none and the writer seals on its own task (RTDB #10).
    pub(super) runtime: Arc<dyn logkeeper_effects::Monotonic>,
    #[cfg(test)]
    pub(super) preparations: Arc<crate::pipeline::test_support::gated::Preparations>,
}

/// Keep the acknowledged packets through the Log → Apply handoff. Each names the physical writer that sent it and its
/// revocation state: an epoch alone cannot identify the capability that received the answer.
pub(in crate::pipeline) struct Accepted {
    batch: Acknowledged<Append>,
    packets: Vec<rtdb_log::segment_log::PacketSettlement>,
    records: Arc<rtdb_log::segment_log::SealedRows>,
}

impl Accepted {
    pub(super) fn confirms(&self, writer: AppendAuthority, through: Lsn, count: usize) -> bool {
        self.batch.confirms(writer.epoch, through, count)
    }

    #[cfg(test)]
    pub(super) fn for_stage(writes: Vec<Append>, epoch: u64, through: u64) -> Self {
        let frames = writes.into_iter().map(|write| Frame::new(write, &[0; 64], [1; 32], [2; 32])).collect();
        let through = Lsn(through);
        let cut = acknowledged::Cut { database: DatabaseId::from_log_number(1), epoch: WriterEpoch(epoch), through, offset: 0 };
        Self {
            batch: acknowledged::bind(cut, through, frames, [7; 32], Append::stamp).expect("valid acknowledged cut"),
            packets: Vec::new(),
            records: Arc::default(),
        }
    }
}

pub(in crate::pipeline) struct Appended {
    pub(super) accepted: Accepted,
    pub(super) restore_opening: Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>,
}

/// Keep the opened bytes local to the encoder. Only the group's last frame
/// contributes the read-back hash.
struct Sealed {
    write: Append,
    record: rtdb_log::segment_log::SealedRecord,
    digest: [u8; 32],
    restore_opening: Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>,
    tail: Option<[u8; 32]>,
}

struct SealedGroup {
    frames: Vec<Frame<Append>>,
    records: rtdb_log::segment_log::SealedRows,
    tail: [u8; 32],
    restore_opening: Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>,
}

impl Sealed {
    fn new(write: Append, frame: PreparedFrame, last: Lsn) -> Self {
        let tail = append_step::tail_frame(write.at.0, last.0).then(|| Sha256::digest(&frame.accepted).into());
        Self { write, record: frame.record, digest: frame.digest, restore_opening: frame.restore_opening, tail }
    }
}

/// Validate the input span before separating keeper records from their local frames.
fn sealed_tail(first: Lsn, count: usize, sealed: &[Sealed]) -> Result<[u8; 32]> {
    if !append_step::span_complete(count, sealed.len()) || sealed.iter().enumerate().any(|(offset, frame)| {
        !stamped::carries(first.0, offset as u64, frame.write.at.0)
    }) {
        return Err(order_error("The sealed group does not cover the prepared positions in order"));
    }
    append_step::tail_digest(sealed.last().map(|frame| frame.tail))
        .ok_or_else(|| order_error("The sealed group lacks its final read-back hash"))
}

/// Encodes one captured continuing frame. A recorded decision gives both the header's statement and the body.
async fn encode_one_captured(
    mut write: Append, capture: CapturedFrame, last: Lsn,
) -> Result<Sealed> {
    if !append_step::capture_matches(capture.at().0, write.at.0) {
        return Err(order_error("The captured frame belongs to another append position"));
    }
    let frame = match write.decision.take() {
        Some(decision) => {
            let (frame, decision) = decision.encode(capture, &mut write.entry).await?;
            write.decision = Some(decision);
            frame
        }
        None => rtdb_tx::log_entry::encode_captured(capture, &mut write.entry).await?,
    };
    Ok(Sealed::new(write, frame, last))
}

/// Join contiguous chunks in submission order, even when a later seal finishes first.
/// Record protection can await key assignment, so each chunk is a task the runtime port runs beside the writer.
async fn encode_group(
    runtime: &dyn logkeeper_effects::Monotonic, inputs: Vec<(Append, CapturedFrame)>, last: Lsn,
) -> Result<Vec<Sealed>> {
    let count = inputs.len();
    if append_step::empty_group(count) {
        return Ok(Vec::new());
    }
    if !append_step::offload(runtime.parallel(), count) {
        let mut sealed = Vec::with_capacity(count);
        for (write, capture) in inputs {
            sealed.push(encode_one_captured(write, capture, last).await?);
        }
        return Ok(sealed);
    }
    Box::pin(encode_group_parallel(runtime, inputs, last)).await
}

async fn encode_group_parallel(
    runtime: &dyn logkeeper_effects::Monotonic, inputs: Vec<(Append, CapturedFrame)>, last: Lsn,
) -> Result<Vec<Sealed>> {
    const MAX_WORKERS: usize = 8;
    let count = inputs.len();
    let available = std::thread::available_parallelism().map_or(1, |n| n.get().min(MAX_WORKERS));
    let chunk_size = count.div_ceil(append_w29_step::seal_tasks(count, available));
    let mut inputs = inputs.into_iter();
    let mut tasks = Vec::new();
    while !inputs.as_slice().is_empty() {
        let chunk = inputs.by_ref().take(chunk_size).collect::<Vec<_>>();
        tasks.push(logkeeper_effects::spawn_joined(runtime, async move {
            let mut sealed = Vec::with_capacity(chunk.len());
            for (write, capture) in chunk {
                sealed.push(encode_one_captured(write, capture, last).await?);
            }
            Ok::<_, Anomaly>(sealed)
        }));
    }
    let mut sealed = Vec::with_capacity(count);
    for chunk in logkeeper_effects::join_all(tasks).await {
        sealed.extend(chunk.ok_or_else(pipeline_closed)??);
    }
    tracing::debug!(target: "rtdb::writer::burst", encode_offloaded_frames = count as u64);
    Ok(sealed)
}

impl Authority {
    /// The newest already-widened true-time-safe keeper-witnessed lower bound on now:
    /// a before-T write is known late once it reaches T, with no clock of this node's read.
    /// `MIN` before anything was witnessed, which refuses nothing early.
    pub(in crate::pipeline) fn witnessed_lower(&self) -> Timestamp {
        let witness = self.db_log.seat().and_then(|seat| seat.witnessed.latest_safe_lower());
        Timestamp(append_step::safe_lower(witness.map(|time| time.as_micros()), Timestamp::MIN.0))
    }

    /// Compact Schema-ID WAL batch codec sharing this writer's schema registry and segment emission tracker.
    pub(in crate::pipeline) fn wal_batch_codec(&self) -> rtdb_tx::log_entry::WalBatchCodec {
        rtdb_tx::log_entry::WalBatchCodec::with_shared_state(
            Arc::clone(&self.wal_schemas),
            Arc::clone(&self.wal_emitted),
        )
    }

    /// One batch with nothing of this authority's in flight: [`Self::prepare`], [`Self::send`] (waiting in [`Self::room`]
    /// while the seat is full), then its outcome: the clock bound after the append and the digest of the last record's bytes.
    pub(in crate::pipeline) async fn append(
        &mut self,
        writes: Vec<Append>,
    ) -> std::result::Result<Appended, AttemptError> {
        let mut batch = self.prepare(writes).await?;
        loop {
            match self.send(batch, AppendKind::Other).await {
                Sending::Sent(sent) => return sent.await.map_err(AppendFailed::into_error),
                Sending::Busy(prepared) => {
                    batch = prepared;
                    self.room().await?;
                }
                Sending::Refused(error, _) => return Err(error),
            }
        }
    }

    /// Resolves once a send would claim (`SegmentLog::ready`), or refuses once the writer is asked to leave: only with
    /// nothing of this authority's in flight.
    pub(super) async fn room(&self) -> std::result::Result<(), AttemptError> {
        self.leave.room(self.db_log.ready()).await
    }

    /// Refreshes the published head coordinates and log budget when nothing of this authority's is in flight,
    /// keeping the interests across consecutive groups of the same burst.
    pub(in crate::pipeline) fn refresh_published(&mut self, view: WriteView<'_>) -> Result<()> {
        let writer_epoch = view.database.authority()?;
        if !append_step::same_epoch(self.writer_epoch.epoch.0, writer_epoch.epoch.0) {
            return Err(no_writer());
        }
        let writer = view.database.seat.phase.writer().ok_or_else(no_writer)?;
        self.writer_epoch = writer_epoch;
        self.hold_gate = writer.hold_gate.clone();
        self.next = next(writer.acknowledged)?;
        self.stream = view.database.require_prefix()?.stream;
        self.budget = view.log_budget()?;
        self.wal_schemas = Arc::clone(view.database.require_prefix()?.wal_schemas());
        self.wal_emitted = Arc::clone(view.database.require_prefix()?.wal_emitted());
        Ok(())
    }

    /// Encodes the next group without claiming positions and checks its clock and byte budget.
    pub(in crate::pipeline) async fn prepare(
        &mut self,
        writes: Vec<Append>,
    ) -> std::result::Result<Prepared, AttemptError> {
        #[cfg(test)]
        self.preparations.enter().await;
        let before_next = self.next;
        let result = self.prepare_inner(writes).await;
        if result.is_err() && let Some(seat) = self.db_log.seat() {
            seat.witnessed.discard_carried_above(Lsn(rtdb_value::counter::previous_or_first(before_next.0)));
        }
        result
    }

    async fn prepare_inner(
        &mut self,
        writes: Vec<Append>,
    ) -> std::result::Result<Prepared, AttemptError> {
        let expected = writes.last().ok_or_else(|| AttemptError::Local(order_error("The append group is empty")))?.at;
        if rtdb_buggify::buggify!("writer.append.yield_before_prepare", 80_000) {
            self.runtime.yield_now().await;
        }
        self.require_segment_start(&writes)?;
        let group_size = writes.len();
        let (sealed, application_batch) = self.seal_writes(writes, expected).await?;
        let SealedGroup { frames, records, tail, restore_opening } = self.admit_frames(group_size, sealed)?;
        let append = self.group_charge(&frames, application_batch)?;
        // A budget refusal is definite and unsent: nothing is claimed and the cursor and charge stay, so the writer may
        // reset locally instead of re-fencing.
        let budget = self.budget.admit(frames.iter().map(|frame| frame.charge), append).map_err(AttemptError::BeforeAppend)?;
        if let Some(row) = frames.iter().filter_map(|frame| frame.write.armed_expiry_micros).min() {
            Box::pin(self.invite_row_expiry(row)).await;
        }
        let cut = acknowledged::Cut {
            database: self.db_log.database_id(), epoch: self.writer_epoch.epoch, through: expected, offset: self.stream.offset,
        };
        // Commit the provisional charge with the cursor, after the last fallible preparation.
        self.next = next(expected).map_err(AttemptError::Local)?;
        self.budget = budget;
        self.erasures_past_limit.set(budget.erasures_past_limit);
        let witness_ceiling = frames.iter().filter_map(|frame| frame.write.witness_ceiling).min();
        let decided_wall_us = frames.iter().filter_map(|frame| frame.write.decided_wall_us).min();
        Ok(Prepared { witness_ceiling, member_ceiling: witness_ceiling, claim_ceiling: None, decided_wall_us, records: Arc::new(records), cut, frames, tail, restore_opening })
    }

    fn group_charge(&self, frames: &[Frame<Append>], application_batch: bool) -> std::result::Result<LogAppend, AttemptError> {
        let commands = frames.iter().any(|frame| frame.write.records_client_command());
        if append_w33_step::is_client_work(application_batch, commands) {
            self.client_append(frames)
        } else {
            Self::owed_append(frames)
        }
    }

    async fn seal_writes(
        &self, writes: Vec<Append>, expected: Lsn,
    ) -> std::result::Result<(Vec<Sealed>, bool), AttemptError> {
        let group_size = writes.len();
        let log = Arc::new(self.db_log.clone());
        let mut captures = Vec::with_capacity(group_size);
        let mut application_batch = false;
        for (offset, write) in writes.into_iter().enumerate() {
            application_batch |= self.inspect_member(offset, &write).await?;
            if let Some(frame) = self.capture_member(&log, group_size, write, expected, &mut captures).await? {
                return Ok((vec![*frame], application_batch));
            }
        }
        let runtime = Arc::clone(&self.runtime);
        let sealed = Box::pin(encode_group(runtime.as_ref(), captures, expected)).await.map_err(AttemptError::Local)?;
        Ok((sealed, application_batch))
    }

    async fn capture_member(
        &self, log: &Arc<SegmentLog>, group_size: usize, mut write: Append, expected: Lsn, captures: &mut Vec<(Append, CapturedFrame)>,
    ) -> std::result::Result<Option<Box<Sealed>>, AttemptError> {
        use append_w33_step::Encoding;
        match append_w33_step::encoding(group_size, write.idle_time.take(), write.genesis.is_some()) {
            Encoding::InvalidIdle => Err(AttemptError::Local(order_error("An idle Beacon occupies a singleton single-log batch"))),
            Encoding::InvalidGenesis => Err(AttemptError::Local(order_error("Genesis occupies a singleton batch"))),
            Encoding::Idle(sample) => Box::pin(Self::encode_idle_special(&self.db_log, self.stream, write, sample, expected)).await.map(Some),
            Encoding::Genesis => Box::pin(Self::encode_genesis_special(&self.db_log, self.stream, write, expected)).await.map(Some),
            Encoding::Continuing => {
                let capture = rtdb_tx::log_entry::capture_continuing(log, write.at, self.stream, &write.entry).map_err(AttemptError::Local)?;
                captures.push((write, capture));
                Ok(None)
            }
        }
    }

    fn check_member_order(&self, offset: usize, write: &Append) -> std::result::Result<(), AttemptError> {
        if !acknowledged::admits_entry(self.next, offset, write.at, self.writer_epoch.epoch, write.entry.epoch) {
            return Err(AttemptError::Local(order_error(
                "The append group must follow the acknowledged prefix under the active writer epoch",
            )));
        }
        if !places_version(self.stream, write) {
            return Err(AttemptError::Local(order_error("A frame's append position does not hold the version its grant gave it")));
        }
        Ok(())
    }

    async fn inspect_member(&self, offset: usize, write: &Append) -> std::result::Result<bool, AttemptError> {
        use rtdb_fold_persisted::sections::TxBatch;
        use rtdb_value::schema::Schema;

        self.check_member_order(offset, write)?;
        let is_deferred = write.decision.as_ref().is_some_and(crate::speculation::HeadDecision::is_deferred);
        let decided = write.decision.is_some();
        let has_tx_batch = append_w33_step::carries_batch(decided, write.entry.sections.section(TxBatch::NAME).is_some());
        let trust_only = append_w33_step::reads_trust(has_tx_batch, decided, false)
            && rtdb_tx::transact::is_trust_only_entry(&write.entry.sections).map_err(AttemptError::Local)?;
        if let Some(reporter) = &self.due_reporter
            && append_w33_step::arms_index(is_deferred, has_tx_batch, matches!(write.entry.record, Record::Beacon))
        {
            let reporter = Arc::clone(reporter);
            let db = self.db_log.database;
            let facts = self.db_log.record_facts();
            let (record, sections) = (&write.entry.record, write.sections());
            Box::pin(async {
                rtdb_writer_index::index_stages::arm_index_stages(reporter.as_ref(), db, record, sections, facts).await
            })
            .await
            .map_err(AttemptError::Local)?;
        }
        Ok(append_w33_step::is_application(has_tx_batch, trust_only))
    }

    fn admit_frames(&self, group_size: usize, sealed: Vec<Sealed>) -> std::result::Result<SealedGroup, AttemptError> {
        let tail = sealed_tail(self.next, group_size, &sealed).map_err(AttemptError::Local)?;
        let mut frames = Vec::with_capacity(group_size);
        let mut records = rtdb_log::segment_log::SealedRows::with_capacity(group_size);
        let mut restore_opening = None;
        for frame in sealed {
            if let Some(opening) = frame.restore_opening {
                restore_opening = Some(opening);
            }
            let at = frame.write.at;
            frames.push(Frame::new(frame.write, &frame.record.bytes, frame.digest, frame.record.plain_commit));
            records.push(at, frame.record);
        }
        // Read here, because the sections of a decided record are empty until its frame is sealed.
        for Frame { write, .. } in &frames {
            crate::pipeline::suspension::require_append_admitted(self.admission, &self.db_log, &write.entry.record, write.sections())
                .map_err(AttemptError::BeforeAppend)?;
        }
        let lower = self.witnessed_lower();
        let cutoff = frames.iter().filter_map(|frame| frame.write.admit_before.map(|end| end.0)).min();
        // A replay folds the witnesses of a frame before its record, so a decision must not follow a witness that settled its
        // key. `lower` was read after every frame took its witnesses, so it is at or above each of them, and at or above those
        // of every earlier frame. The other writes of the group are withdrawn with it, and each may be asked again.
        let fence = frames.iter().filter_map(|frame| frame.write.decision.as_ref()?.settles_before().map(|end| end.0)).min();
        let sends = timely(lower.0, cutoff, fence);
        Self::require_timely(sends, &frames)?;
        Ok(SealedGroup { frames, records, tail, restore_opening })
    }

    fn require_timely(sends: Timely, frames: &[Frame<Append>]) -> std::result::Result<(), AttemptError> {
        let ending = matches!(sends, Timely::Late) && frames.iter().any(|frame| matches!(frame.write.entry.record, Record::Reservation(ReservationRecord {
            event: ReservationEvent::Ended, ..
        })));
        match send_step::send_timing(sends, ending) {
            send_step::SendTiming::Ready => Ok(()),
            send_step::SendTiming::ExpiredReservation => Err(AttemptError::BeforeAppend(
                rtdb_tx_contract::reservation::reservation_refused(rtdb_typed_model::reservation::Refusal::Expired),
            )),
            send_step::SendTiming::MissedDeadline => Err(AttemptError::BeforeAppend(missed_deadline())),
            send_step::SendTiming::Withdrawn => Err(AttemptError::BeforeAppend(super::submission::withdrawn())),
        }
    }

    /// Refuses a group that begins a segment which continues a sealed one, unless its first record is one that may open it.
    fn require_segment_start(&self, writes: &[Append]) -> std::result::Result<(), AttemptError> {
        if let Some(seat) = self.db_log.seat() {
            let segment = seat.segment();
            if self.next == segment.genesis.base {
                let first = writes.first().ok_or_else(|| AttemptError::Local(order_error("The append group is empty")))?;
                // A fork's genesis opens it too: its birth root is the basis at the end of the sealed segment.
                let fork = matches!(first.genesis, Some(rtdb_tx::log_entry::GenesisAppend::Forked { .. }));
                let cut = first.entry.sections.decode_section::<rtdb_fold_persisted::sections::FlushCut>().map_err(AttemptError::Local)?;
                if !rtdb_tx::replay::SegmentStart::of(&segment.genesis).admits(rtdb_value::coord::Lsn(self.next.0), fork, cut) {
                    return Err(AttemptError::BeforeAppend(order_error(
                        "A segment that continues a sealed one must open with its boundary cut",
                    )));
                }
            }
        }
        Ok(())
    }

    /// Whether the client work of a group is only erasure, which has a reserve of its own.
    fn client_append(&self, frames: &[Frame<Append>]) -> std::result::Result<LogAppend, AttemptError> {
        // Only a full stock tells erasure apart from other client work, so only then is the group read for it.
        let mut erasure = !self.budget.evidence_has_room;
        for Frame { write, .. } in frames {
            if !erasure { break; }
            let (record, sections, facts) = (&write.entry.record, write.sections(), self.db_log.record_facts());
            let beyond = rtdb_tx::log_entry::commits_beyond_erasure(record, sections, facts).map_err(AttemptError::BeforeAppend)?;
            let erases = rtdb_tx::log_entry::erases_stored_versions(record, sections, facts).map_err(AttemptError::BeforeAppend)?;
            erasure = append_w33_step::is_erasure_work(
                write.records_client_command(), crate::pipeline::cut_evidence::takes_reserve(beyond, erases),
            );
        }
        Ok(if erasure { LogAppend::Erasure { records: frames.len() as u64 } } else { LogAppend::Client })
    }

    /// The class of a group without client work, by what its first record holds.
    fn owed_append(frames: &[Frame<Append>]) -> std::result::Result<LogAppend, AttemptError> {
        let Some(first) = frames.first() else {
            return Err(AttemptError::BeforeAppend(order_error("An append group holds no write")));
        };
        let sections = &first.write.entry.sections;
        Ok(LogAppend::owed(
            sections.any_in(|family| family.log_work() == LogWork::Flush),
            sections.any_in(|family| family.log_work() == LogWork::Settlement),
            sections.any_in(|family| family.log_work() == LogWork::Deferrable),
        ))
    }

    /// Arms the row expiry due before the first row that expires is durable, so a writer that dies right after it leaves the
    /// due behind. An arm that fails refuses no write: the next visit of the seat arms it.
    async fn invite_row_expiry(&self, row: i64) {
        let Some(reporter) = &self.due_reporter else { return };
        let Some(arming) = self.row_expiry.claim_invitation(row, self.wall.now().as_micros()) else { return };
        match reporter.arm_row_expiry(self.db_log.database, arming.at()).await {
            Ok(()) => arming.answered(),
            Err(error) => tracing::warn!(database = %self.db_log.database, code = %error.code.name, "Could not arm the first row expiry of a database"),
        }
    }

    #[cold]
    async fn encode_idle_special(
        db_log: &SegmentLog,
        stream: FrameCoordinates,
        mut write: Append,
        sample: rtdb_log::segment_log::IdleTimeSample,
        expected: Lsn,
    ) -> std::result::Result<Box<Sealed>, AttemptError> {
        let frame = rtdb_tx::log_entry::encode_idle_beacon(db_log, write.at, stream, &mut write.entry, sample)
            .await
            .map_err(|error| {
                if error.code == rtdb_log::errors::IDLE_BEACON_SUPERSEDED {
                    AttemptError::BeforeAppend(error)
                } else {
                    AttemptError::Local(error)
                }
            })?;
        Ok(Box::new(Sealed::new(write, frame, expected)))
    }

    #[cold]
    async fn encode_genesis_special(
        db_log: &SegmentLog,
        stream: FrameCoordinates,
        mut write: Append,
        expected: Lsn,
    ) -> std::result::Result<Box<Sealed>, AttemptError> {
        let Some(genesis) = write.genesis.as_ref() else {
            return Err(AttemptError::Local(order_error("A genesis frame carries its genesis")));
        };
        let frame = db_log.encode_genesis(write.at, stream, &mut write.entry, genesis).await.map_err(AttemptError::Local)?;
        Ok(Box::new(Sealed::new(write, frame, expected)))
    }

    /// Claims the next unguarded group immediately (Logkeeper API-v1 §5.4).
    /// A due renewal first drains any sends whose acknowledgements this task is holding.
    pub(in crate::pipeline) async fn send(&self, batch: Prepared, kind: AppendKind) -> Sending {
        let ticket = match self.gate_ticket(&batch).await {
            Ok(ticket) => ticket,
            Err(error) => return Sending::Refused(AttemptError::BeforeAppend(error), batch),
        };
        let Some(seat) = self.db_log.seat() else {
            if let Some(ticket) = ticket { ticket.unsent(); }
            return Sending::Refused(AttemptError::BeforeAppend(no_writer()), batch);
        };
        let sending = seat.clone();
        // Read before the seat's own check. A batch sent again takes the bound of its new send.
        let mut batch = batch;
        batch.refresh_ceilings(seat);
        let reply = self.claim_batch(&batch, kind).await;
        match send_step::ticket_action(reply) {
            send_step::TicketAction::Release(reason) => {
                if let Some(ticket) = ticket { ticket.unsent(); }
                Self::unsent_batch(reason, batch)
            }
            send_step::TicketAction::Unknown(error) => Sending::Refused(AttemptError::MayHold(error), batch),
            send_step::TicketAction::Observe(pending) => {
                drop(ticket);
                self.observe_claim(pending, sending, batch, kind)
            }
        }
    }

    async fn gate_ticket(&self, batch: &Prepared) -> Result<Option<GateTicket>> {
        let Some(gate) = &self.hold_gate else { return Ok(None) };
        let gated = FenceGate::classify(batch.frames.iter().map(|Frame { write, .. }| {
            rtdb_tx::log_entry::HoldFrame(self.stream.stream, &write.entry.record, &write.entry.sections, self.db_log.record_facts())
        }))?;
        match gate.check(&gated, |index, ancestor| batch.frames.get(index)?.write.family_mask_read.newest(ancestor.into_bytes()), batch.cut.through).await {
            Ok(GateCheck::Exempt) => Ok(None),
            Ok(GateCheck::Admitted(ticket)) => Ok(Some(ticket)),
            Err(error) => {
                if let Some((issuer, stood)) = gate.long_standing().await {
                    tracing::warn!(database = %self.db_log.database, %issuer, seconds = stood.as_secs(), code = %error.code.name,
                        "A retention-hold fence of an ancestor has stood for more than a minute, and a write of this fork was refused, as is every restore of it. It ends once the ancestor has a writer. If the ancestor was lost or dropped, it ends once RTDB has settled the end of the ancestor's log");
                }
                Err(error)
            }
        }
    }

    async fn claim_batch(
        &self, batch: &Prepared, kind: AppendKind,
    ) -> send_step::ClaimReply<rtdb_log::segment_log::SegmentPending, SegmentLogError> {
        use send_step::ClaimReply;
        match self.db_log.send_shared_until(Arc::clone(&batch.records), kind, batch.witness_ceiling, self.leave.asked()).await {
            Ok(Claim::Sent(pending)) => ClaimReply::Sent(pending),
            Ok(Claim::Busy) => ClaimReply::Busy,
            Err(AppendFailure::Definite(error @ SegmentLogError::WallAhead { .. })) => ClaimReply::WallAhead(error),
            Err(AppendFailure::Definite(error)) => ClaimReply::Definite(error),
            Err(AppendFailure::Unknown(error)) => ClaimReply::Unknown(error),
        }
    }

    fn unsent_batch(reason: send_step::Unsent<SegmentLogError>, batch: Prepared) -> Sending {
        match reason {
            send_step::Unsent::Busy => Sending::Busy(batch),
            send_step::Unsent::Refused(error) => Sending::Refused(AttemptError::SegmentLog(error), batch),
            send_step::Unsent::Ordered(error) => {
                // Order an immediate refusal behind any earlier claims, just like a pending refusal.
                let landed = async move {
                    Err(AppendFailed::Definite { error: AttemptError::SegmentLog(error), batch: Box::new(batch) })
                };
                Sending::Sent(Sent { holds: true, landed: Box::pin(landed) })
            }
        }
    }

    fn observe_claim(
        &self, pending: rtdb_log::segment_log::SegmentPending, sending: rtdb_log::segment_log::SeatedLog,
        batch: Prepared, kind: AppendKind,
    ) -> Sending {
        let holds = pending.holds();
        let pending = match kind {
            AppendKind::Other => futures::future::Either::Left(pending),
            AppendKind::Submits => futures::future::Either::Right(Self::drive_submit(self.db_log.database, pending)),
        };
        let landed = async move {
            let observed = match pending.await {
                Ok(landed) => landed,
                Err(AppendFailure::Definite(error)) => {
                    return Err(AppendFailed::Definite { error: AttemptError::SegmentLog(error), batch: Box::new(batch) });
                }
                Err(AppendFailure::Unknown(error)) => return Err(AppendFailed::Unknown(AttemptError::MayHold(error))),
            };
            batch.acknowledge(observed.packets, &sending)
        };
        Sending::Sent(Sent { holds, landed: Box::pin(landed) })
    }

    fn drive_submit(
        database: uuid::Uuid, pending: rtdb_log::segment_log::SegmentPending,
    ) -> impl std::future::Future<Output = std::result::Result<rtdb_log::segment_log::ObservedAppend, AppendFailure>> + Send + 'static {
        let through = pending.last().0;
        let mut cancel_guard = CancelUnknownGuard { stand: Some(pending.sending_stand()) };
        let task = drive_claim(pending.complete());
        async move {
            let completed = match task.await {
                Ok(completed) => {
                    cancel_guard.settle();
                    completed
                }
                Err(error) => {
                    drop(cancel_guard);
                    return Err(error);
                }
            };
            tracing::debug!(target: "rtdb::writer::burst", %database, through,
                completion_to_observation_us = completed.observation_delay().as_secs_f64() * 1_000_000.0);
            completed.observe()
        }
    }
}

/// Synchronously marks the sending stand unknown if a driven submit claim is dropped before completion,
/// without waiting for the aborted child task to unwind asynchronously.
pub(super) struct CancelUnknownGuard {
    pub(super) stand: Option<Arc<rtdb_log::seat::Stand>>,
}

impl CancelUnknownGuard {
    pub(super) fn settle(&mut self) {
        self.stand = None;
    }
}

impl Drop for CancelUnknownGuard {
    fn drop(&mut self) {
        if let Some(stand) = self.stand.take() {
            stand.mark_unknown();
        }
    }
}

/// Start on claim, before the FIFO first polls its handle. Only the WAL work goes to the child.
/// The queue retains the prepared writes and their admissions through ordered observation.
fn drive_claim<T: Send + 'static>(
    work: impl std::future::Future<Output = T> + Send + 'static,
) -> impl std::future::Future<Output = std::result::Result<T, AppendFailure>> + Send {
    let task = AbortOnDropHandle::new(rtdb_effects::task::spawn(work));
    async move {
        task.await.map_err(|_| AppendFailure::Unknown(SegmentLogError::Unavailable))
    }
}

/// A batch encoded and checked for the log by [`Authority::prepare`], not yet claimed.
pub(in crate::pipeline) struct Prepared {
    /// The bound the keepers judge: `member_ceiling` and `claim_ceiling`, within what the cell's write fence allows at the
    /// newest send.
    pub(super) witness_ceiling: Option<i64>,
    /// The bound the members' decisions need. A keeper past it makes the writer decide them again.
    pub(super) member_ceiling: Option<i64>,
    /// The bound the claims on the named objects need, as of the newest send. A keeper past it ends the batch: a collector
    /// can take the objects, whatever is decided again.
    claim_ceiling: Option<i64>,
    pub(super) decided_wall_us: Option<i64>,
    pub(super) records: Arc<rtdb_log::segment_log::SealedRows>,
    pub(super) cut: acknowledged::Cut,
    frames: Vec<Frame<Append>>,
    tail: [u8; 32],
    pub(super) restore_opening: Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>,
}

impl Prepared {
    fn refresh_ceilings(&mut self, seat: &rtdb_log::segment_log::SeatedLog) {
        self.claim_ceiling = self.frames.iter().filter_map(|frame| frame.write.claim_end).min()
            .map(|end| super::decisions::claim_ceiling(end, seat.log.clock_bounds()));
        self.witness_ceiling = seat.log.bounded_append(tighter_limit(self.member_ceiling, self.claim_ceiling));
    }

    pub(super) fn first_version(&self) -> Option<Version> { self.frames.first().map(|frame| frame.write.version) }

    /// The bytes the group was admitted for. `LogBudget::admit` summed them without overflow before the group existed.
    pub(super) fn charge(&self) -> u64 { self.frames.iter().map(|frame| frame.charge).sum() }

    #[cfg(feature = "test-support")]
    #[allow(clippy::indexing_slicing, reason = "Only a test asks, for a member that it counted.")]
    pub(super) fn member_charge(&self, index: usize) -> u64 { self.frames[index].charge }

    #[cfg(test)]
    pub(super) fn frame_digest(&self, index: usize) -> [u8; 32] { self.frames[index].digest }

    fn acknowledge(self, packets: Vec<rtdb_log::segment_log::PacketSettlement>, seat: &rtdb_log::segment_log::SeatedLog) -> std::result::Result<Appended, AppendFailed> {
        let head = seat.settle_prepared(&packets, &self.records, self.witness_ceiling)
            .map_err(|error| AppendFailed::Unknown(AttemptError::MayHold(error)))?;
        let Self { cut, frames, tail, restore_opening, records, .. } = self;
        let batch = super::submitted::bind_settled(
            cut, head, frames, tail, records.as_slice(), |(at, record)| (*at, record.plain_commit),
        ).ok_or_else(|| {
            AppendFailed::Unknown(AttemptError::Local(order_error("The log acknowledgment does not match the prepared writer interval")))
        })?;
        let accepted = Accepted { batch, packets, records };
        Ok(Appended { accepted, restore_opening })
    }
}

/// A prepared batch's claim on the log ([`Authority::send`]).
pub(in crate::pipeline) enum Sending {
    Sent(Sent),
    /// Nothing claimed: the seat is rolling or its pipeline is full.
    Busy(Prepared),
    /// Nothing claimed. The error says whether the log can hold any of it.
    Refused(AttemptError, Prepared),
}

/// A batch in flight: its outcome resolves after every batch sent before it (Logkeeper API-v1 §5.4).
pub(in crate::pipeline) struct Sent {
    /// Later sends wait when the rest of the batch needs a roll in place.
    pub(super) holds: bool,
    pub(super) landed: std::pin::Pin<Box<dyn std::future::Future<Output = std::result::Result<Appended, AppendFailed>> + Send>>,
}

impl std::future::Future for Sent {
    type Output = std::result::Result<Appended, AppendFailed>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        self.landed.as_mut().poll(cx)
    }
}

/// How a sent batch failed (Logkeeper API-v1 §5.4).
pub(in crate::pipeline) enum AppendFailed {
    /// No member holds any of it. WallAhead requires re-decision before retry.
    Definite { error: AttemptError, batch: Box<Prepared> },
    /// It, or part of it, may be held, or it landed and what follows its append failed: only the writer's recovery
    /// settles it. Unknown on any member of a batch is unknown for the whole batch.
    Unknown(AttemptError),
}

impl AppendFailed {
    pub(super) fn into_error(self) -> AttemptError {
        match self {
            Self::Definite { error: AttemptError::SegmentLog(SegmentLogError::WallAhead { wall_us }), batch }
                if ends_claim(wall_us, batch.claim_ceiling) => AttemptError::Local(missed_deadline()),
            Self::Definite { error, .. } => error,
            Self::Unknown(error) => error.unresolved(),
        }
    }
}

fn missed_deadline() -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_LATE, "The batch missed its admission deadline")
}

/// What the installed replay prefix supplies to the writer after the evidence barriers.
enum Publication {
    Reload(SpeculativeHead),
    Applied { transactions: TransactState, receipts: Vec<Receipt> },
    Anchored { anchors: Vec<Anchor>, folded: HeadState },
}

impl Publication {
    fn install(
        self, pipeline: &mut SpeculativeHead, stream: FrameCoordinates, through: Lsn,
        runtime: &dyn logkeeper_effects::Monotonic,
    ) -> Result<Vec<Receipt>> {
        let before = pipeline.durable_position();
        let bound = Arc::clone(&pipeline.durable().head().meta);
        let receipts = match self {
            Self::Reload(replacement) => {
                *pipeline = replacement;
                Vec::new()
            }
            Self::Applied { transactions, receipts } => {
                pipeline.acknowledge_applied(stream.version(through)?, transactions, receipts, runtime)?
            }
            Self::Anchored { anchors, folded } => {
                let version = stream.version(through)?;
                for anchor in anchors { anchor.apply(pipeline)?; }
                let holds_rows = pipeline.holds_rows_through(version.0);
                let receipts = pipeline.acknowledge(version.0)?;
                // The folded head holds the rows replay staged from the entries. A decision whose receipt was settled after
                // its rows were staged has no others, so it is never served without that head.
                Self::install_rows(pipeline, folded, holds_rows)?;
                receipts
            }
        };
        // The writer withdraws on this refusal, so a serving pipeline's durable state never lies below the prefix it was
        // captured at, and it refuses every retry key the replaced state refused as expired.
        if !append_step::durable_publication(
            crate::speculation::durable::forward(before, pipeline.durable_position()),
            pipeline.durable().head().meta.covers_witness_of(&bound),
        ) {
            return Err(order_error("A publication must not move the durable state back"));
        }
        Ok(receipts)
    }

    fn install_rows(pipeline: &mut SpeculativeHead, folded: HeadState, holds_rows: bool) -> Result<()> {
        use append_step::AnchoredRows;
        match append_step::anchored_rows(pipeline.durable().cut() == folded.cut(), holds_rows) {
            AnchoredRows::Rebase => pipeline.rebase_acknowledged(folded)?,
            AnchoredRows::Retain => {}
            AnchoredRows::Missing => return Err(order_error("A settled decision is served only from the rows its entry replays to")),
        }
        Ok(())
    }
}

struct PublicationClaim {
    group: acknowledged::Settled,
    packets: Vec<rtdb_log::segment_log::PacketSettlement>,
    tail: [u8; 32],
    writer_epoch: AppendAuthority,
}

struct PublicationEffects {
    armed_expiry: Option<i64>,
    ends_bound: bool,
    begins_seed: bool,
    text_places: rtdb_tx::text_room::TextPlaces,
    left: Vec<(Basis, Arc<rtdb_tx::transact::left_counts::LeftCounts>)>,
}

impl PublicationEffects {
    fn collect_effects(frames: &[Frame<Append>]) -> Self {
        let armed_expiry = frames.iter().filter_map(|frame| frame.write.armed_expiry_micros).min();
        let ends_bound = frames.iter().any(|frame| frame.write.transaction().is_some_and(crate::pipeline::bound_reclaim::ends_bound));
        let begins_seed = frames.iter().any(|frame| frame.write.transaction().is_some_and(crate::pipeline::bound_seed::begins_seed));
        let text_places = frames.iter().filter_map(|frame| frame.write.transaction()).flat_map(rtdb_tx::text_room::counted_places).collect();
        let left: Vec<_> = frames.iter().filter_map(|frame| frame.write.transaction())
            .filter_map(|tx| Some((tx.receipt().basis, tx.left_counts()?))).collect();
        Self { armed_expiry, ends_bound, begins_seed, text_places, left }
    }

    fn announce(self, database: &mut WriterCore) {
        let Self { armed_expiry, ends_bound, begins_seed, text_places, left } = self;
        if let Some(deadline) = armed_expiry {
            database.row_expiry.arm(deadline);
        }
        if ends_bound { database.bound_reclaim.arm(); }
        if begins_seed { database.bound_seed.arm(); }
        database.report_outgrown_text(&text_places);
        for (basis, left) in left { left.tell(basis); }
    }
}

struct AppliedFrames {
    receipts: Vec<Receipt>,
    reload: bool,
    fast: bool,
    witnessed_only: bool,
}

impl PublicationClaim {
    fn still_owned(&self, database: &WriterCore) -> Result<publish_order::OwnedNow> {
        let seat = database.db_log.seat().ok_or_else(no_writer)?;
        let held = seat.require_settlement(&self.packets).map_err(|_| no_writer())?;
        let owned = publish_order::owned(&self.group, held).ok_or_else(no_writer)?;
        database.require_live_seat()?;
        Ok(owned)
    }

    fn observe_group(
        &self, database: &WriterCore, cut: &acknowledged::Cut, frames: &[Frame<Append>],
    ) -> Result<rtdb_log::segment_log::Observed> {
        self.still_owned(database)?;
        // The served identity of this group is the segment and end its own send and poll verified.
        let observed = database.db_log.seat().ok_or_else(no_writer)?.acknowledged(&self.packets)
            .map_err(rtdb_log::segment_log::segment_log_error)?;
        if !acknowledged::belongs_to(cut, database.db_log.database_id(), self.writer_epoch.epoch) {
            return Err(order_error("The acknowledged group belongs to a different database log or writer epoch"));
        }
        // A closed path has no ceiling left to learn from, so there every accepted append says whether the clocks meet again.
        let proposes_none = database.db_log.seat().is_some_and(|seat| seat.writer.proposes_no_ceiling());
        if append_w33_step::tells_clocks(proposes_none, frames.iter().any(|frame| frame.write.witness_ceiling.is_some())) {
            let writer = database.seat.phase.writer().ok_or_else(no_writer)?;
            let decided_wall_us = frames.iter().filter_map(|frame| frame.write.decided_wall_us).min()
                .unwrap_or_else(|| database.options.wall.now().as_micros());
            writer.keeper_time.observe_append(decided_wall_us);
            tracing::debug!(target: "rtdb::writer::burst", one_rtt_groups = 1u64, one_rtt_writes = frames.len() as u64);
        }
        Ok(observed)
    }

    fn try_promotion(
        &self, database: &WriterCore, state: &mut rtdb_tx::replay::Committed,
        occupant: Option<&super::super::seat::Occupant>, witnessed_only: bool, frames: &mut [Frame<Append>],
    ) -> Result<Option<Vec<Receipt>>> {
        #[cfg(test)]
        let allow_promotion = database.apply_fault.is_none();
        #[cfg(not(test))]
        let allow_promotion = true;
        if let Some(live) = occupant
            && publish_order::promotes(
                allow_promotion, witnessed_only, live.serves(), live.writer.writer_epoch.epoch, self.writer_epoch.epoch,
                live.writer.acknowledged, state.head,
            )
        {
            live.writer.pipeline.apply_staged_group(
                state, &database.db_log, frames,
            )
        } else {
            Ok(None)
        }
    }

    async fn apply_frames(
        &self, database: &mut WriterCore, state: &mut rtdb_tx::replay::Committed,
        occupant: Option<&super::super::seat::Occupant>, mut frames: Vec<Frame<Append>>, anchors: &[Anchor],
    ) -> Result<AppliedFrames> {
        let group_size = frames.len();
        let witnessed_only = anchors.iter().all(|anchor| matches!(anchor, Anchor::Witnessed(_)));
        let promoted = self.try_promotion(database, state, occupant, witnessed_only, &mut frames)?;
        let fast = promoted.is_some();
        // The exact staged application excludes every reload carrier, including trust-only batches.
        // Classifying trust on the fallback path opens the batch.
        let reload = !fast && frames.iter().any(|frame| reload_writer_fold(&frame.write.entry.sections));
        let mut receipts = promoted.unwrap_or_default();
        // Each admission drops here, once its batch is in the live index.
        for frame in frames {
            self.apply_frame(database, state, frame, group_size, fast, &mut receipts).await?;
        }
        // A prefix that a read brought past these frames also names the packets a quorum acknowledged for them.
        state.stand_on_acknowledged(&self.packets)?;
        state.consumed().packet().map(drop)
            .ok_or_else(|| order_error("The applied group ends at no packet its writer was acknowledged"))?;
        Ok(AppliedFrames { receipts, reload, fast, witnessed_only })
    }

    async fn apply_frame(
        &self, database: &mut WriterCore, state: &mut rtdb_tx::replay::Committed, frame: Frame<Append>,
        group_size: usize, fast: bool, receipts: &mut Vec<Receipt>,
    ) -> Result<()> {
        use append_step::FrameWork;
        let Frame { write: Append { at, entry, .. }, charge, digest: exact, commit: _ } = frame;
        match append_step::frame_work(fast, at.0, state.head.0) {
            FrameWork::Consumed => return Ok(()),
            FrameWork::Promoted => {}
            FrameWork::Apply => {
                let applied = Box::pin(state.apply_log(&database.db_log, at, entry, charge)).await;
                #[cfg(test)]
                let applied = match database.apply_fault.take() { Some(fault) => Err(fault), None => applied };
                if let Some(receipt) = applied? {
                    if receipts.is_empty() { receipts.reserve_exact(group_size); }
                    receipts.push(receipt);
                }
            }
        }
        if append_step::tail_frame(at.0, self.group.through().0) {
            state.read_back(self.tail, exact)?;
        } else {
            state.index_frame(at, exact)?;
        }
        // A cut inside this group names the packet before it, so the state moves packet by packet.
        state.stand_on_acknowledged(&self.packets)
    }

    async fn keep_claim(
        &self, database: &WriterCore, authorized: publish_order::AuthorizedNow, defer_full_evidence: bool,
    ) -> Result<(publish_order::ConfirmedNow, Option<super::super::cut_evidence::FullEvidenceWork>)> {
        let writer_epoch = self.writer_epoch;
        let (before, through) = (self.group.before(), self.group.through());
        // One stand decides what is due and names what is kept: a roll meanwhile leaves its packs to the next group.
        let stand = database.db_log.seat().ok_or_else(no_writer)?.stand();
        let segment_base = stand.segment.genesis.predecessor_end();
        let due = authorized.due(before, stand.segment.id.0, segment_base);
        // Rolled-segment evidence stays synchronous (spec/writer.allium): `keep_rolled_evidence`
        // closes fenced predecessor packs (`closed = true`) and persists birth evidence
        // (`ensure_durable_birth`) before replying or allowing predecessor segment retirement.
        let rolled_kept = if due.rolled() {
            Some(Box::pin(database.write_view().keep_rolled_evidence(writer_epoch, &stand)).await?)
        } else {
            None
        };
        let (full_kept, full_evidence) = if due.full() {
            if defer_full_evidence {
                let (discharged, work) = database.write_view().prepare_full_evidence_packs(writer_epoch, &stand.segment, through)?;
                (Some(discharged), work)
            } else {
                (Some(Box::pin(database.write_view().keep_full_evidence_packs(writer_epoch, &stand.segment, through)).await?), None)
            }
        } else {
            (None, None)
        };
        let kept = due.kept(rolled_kept, full_kept)
            .ok_or_else(|| order_error("The acknowledged group's due pack evidence was not kept"))?;
        let confirmed = kept.confirmed(self.still_owned(database)?).ok_or_else(no_writer)?;
        Ok((confirmed, full_evidence))
    }
}

impl Writes<'_> {
    pub(in crate::pipeline) async fn publish_staged(
        &mut self,
        writer_epoch: AppendAuthority,
        accepted: Accepted,
    ) -> Result<Published> {
        self.publish_staged_with_evidence(writer_epoch, accepted, false)
            .await
            .map(|(receipts, _)| receipts)
    }

    /// Applies one quorum-confirmed [`LoggedGroup`] into the committed prefix and returns its
    /// [`AppliedGroup`] (its receipts with their release, and any deferred full-pack archive work) alongside
    /// the waiting callers so errors never drop callers unsettled.
    pub(super) async fn publish_staged_burst(
        &mut self,
        logged: LoggedGroup,
    ) -> std::result::Result<(Vec<Work>, AppliedGroup), (Vec<Work>, Anomaly)> {
        let (writer_epoch, accepted, waiters) = logged.into_parts();
        // LoggedGroup proves cardinality and contiguity. Only the transaction still
        // has the receipt namespace, so bind it before Apply consumes the writes.
        if !accepted.batch.for_waiters(&waiters, |write, waiter| {
            write.matches_request(self.database.database_id(), &waiter.request, waiter.origin.receipt_namespace())
        }) {
            return Err((waiters, missing_receipt()));
        }
        match self.publish_staged_with_evidence(writer_epoch, accepted, true).await {
            Ok((receipts, full_evidence)) => Ok((waiters, AppliedGroup::new(receipts, full_evidence))),
            Err(error) => Err((waiters, error)),
        }
    }

    async fn publish_staged_with_evidence(
        &mut self,
        writer_epoch: AppendAuthority,
        accepted: Accepted,
        defer_full_evidence: bool,
    ) -> Result<(Published, Option<super::super::cut_evidence::FullEvidenceWork>)> {
        let clock = tracing::event_enabled!(target: "rtdb::writer::burst", tracing::Level::DEBUG)
            .then(|| Arc::clone(&self.database.options.monotonic));
        let now = || clock.as_ref().map(|clock| clock.now());
        let started = now();
        self.database.require_quarantine_clear().await?;
        self.database.require_live_append(writer_epoch)?;
        let Accepted { batch, packets, records } = accepted;
        let group = batch.settled();
        let (cut, frames, tail) = batch.into_parts();
        let claim = PublicationClaim { group, packets, tail, writer_epoch };
        let observed = claim.observe_group(self.database, &cut, &frames)?;
        let through = cut.through;
        let effects = PublicationEffects::collect_effects(&frames);
        let anchors = self.group_anchors(through, &frames).await?;
        let group_size = frames.len();
        let applying = now();
        let (applied, authorized, installing) = self.install_group(&claim, frames, &anchors, observed, &records, &now).await?;
        let evidence = now();
        effects.announce(self.database);
        let (confirmed, full_evidence) = claim.keep_claim(self.database, authorized, defer_full_evidence).await?;
        let acknowledging = now();
        let fast = applied.fast;
        let publication = self.group_publication(through, group_size, applied, anchors)?;
        let receipts = self.acknowledge_publication(confirmed, publication)?;
        if let (Some(start), Some(apply), Some(install), Some(keep), Some(ack), Some(end)) =
            (started, applying, installing, evidence, acknowledging, now())
        {
            if fast {
                tracing::debug!(target: "rtdb::writer::burst", database = %self.database.options.database,
                    writer_epoch = writer_epoch.epoch.0, through = through.0, publish_fast_groups = 1u64);
            }
            let micros = |elapsed: std::time::Duration| elapsed.as_secs_f64() * 1_000_000.0;
            tracing::debug!(target: "rtdb::writer::burst", database = %self.database.options.database,
                writer_epoch = writer_epoch.epoch.0, through = through.0, group_size,
                publish_setup_us = micros(apply - start), publish_apply_us = micros(install - apply),
                publish_install_us = micros(keep - install), publish_evidence_us = micros(ack - keep),
                publish_ack_us = micros(end - ack));
        }
        Ok((receipts, full_evidence))
    }

    async fn group_anchors(&mut self, through: Lsn, frames: &[Frame<Append>]) -> Result<Vec<Anchor>> {
        if self.database.seat.phase.prefix().is_none() {
            Box::pin(self.database.catch_up(through)).await?;
        }
        let stream = self.database.require_prefix()?.stream;
        let mut anchors = Vec::new();
        for Frame { write, .. } in frames {
            anchors.extend(write.entry.witnessed.iter().map(|folded| Anchor::Witnessed(Timestamp(folded.safe_lower().as_micros()))));
            let version = stream.version(write.at)?.0;
            anchors.extend(control_anchors(&write.entry.record, &write.entry.sections, version));
        }
        Ok(anchors)
    }

    async fn install_group(
        &mut self, claim: &PublicationClaim, frames: Vec<Frame<Append>>, anchors: &[Anchor],
        observed: rtdb_log::segment_log::Observed, records: &rtdb_log::segment_log::SealedRows,
        now: &impl Fn() -> Option<Tick>,
    ) -> Result<(AppliedFrames, publish_order::AuthorizedNow, Option<Tick>)> {
        // The prefix and its writer leave the seat together while the group applies: a cancelled or failed apply drops
        // both, since a partly applied entry leaves no prefix of the log.
        let (state, mut occupant) = self.database.seat.phase.take_prefix();
        let mut state = state.ok_or_else(no_writer)?;
        let applied = claim.apply_frames(self.database, &mut state, occupant.as_ref(), frames, anchors).await;
        let applied = Self::withdraw_on_failure(applied, &mut occupant)?;
        let owned = Self::withdraw_on_failure(claim.still_owned(self.database), &mut occupant)?;
        let installing = now();
        // The claim on the unended tail is made durable before any reader can see the position; a claim that cannot be
        // kept serves nothing.
        Self::withdraw_on_failure(self.database.install_committed(state, observed).await, &mut occupant)?;
        let installed = owned.installed();
        self.database.seat.phase.reoccupy(occupant);
        self.database.recent_frames.keep(records, &self.database.options.memory);
        let current = self.database.seat.phase.writer().map(|writer| writer.writer_epoch.epoch);
        let authorized = installed.authorized(current).ok_or_else(no_writer)?;
        Ok((applied, authorized, installing))
    }

    fn withdraw_on_failure<T>(result: Result<T>, occupant: &mut Option<super::super::seat::Occupant>) -> Result<T> {
        result.inspect_err(|_| {
            if let Some(occupant) = occupant.take() { occupant.withdraw(); }
        })
    }

    fn group_publication(&self, through: Lsn, group_size: usize, applied: AppliedFrames, anchors: Vec<Anchor>) -> Result<Publication> {
        let AppliedFrames { reload, receipts, witnessed_only, .. } = applied;
        let state = self.database.require_prefix()?;
        let publication = match publish_order::publication_kind(reload, receipts.len() == group_size, witnessed_only) {
            publish_order::PublicationKind::Reload => Publication::Reload(self.database.write_view().new_pipeline()?),
            publish_order::PublicationKind::Applied => {
                let transactions = TransactState::captured(state)?;
                if state.head != through {
                    return Err(order_error("The applied transaction group must end at the acknowledged head"));
                }
                Publication::Applied { transactions, receipts }
            }
            publish_order::PublicationKind::Anchored => {
                let folded = state.capture_basis(state.transactions.head().clone())?;
                Publication::Anchored { anchors, folded }
            }
        };
        Ok(publication)
    }

    /// Acknowledges only a confirmed group, at its own end and under its own writer epoch.
    /// Any failed installation may have folded only a prefix of its anchors.
    /// Keep the committed prefix and remove the speculative writer as a unit.
    fn acknowledge_publication(
        &mut self, confirmed: publish_order::ConfirmedNow, publication: Publication,
    ) -> Result<Published> {
        let stream = self.database.require_prefix()?.stream;
        let runtime = self.database.options.monotonic.as_ref();
        // The seat's `Ack` step: the epoch is the one the occupant's credential names (`Phase::serving_epoch`).
        let serving = self.database.seat.phase.serving_epoch().map(WriterEpoch);
        let writer = self.database.seat.phase.serving_mut().ok_or_else(no_writer)?;
        // Verus `laws::final_acknowledgement`: the writer's acknowledged end only advances, and only while it serves.
        let through = confirmed.acknowledge(serving, writer.acknowledged).ok_or_else(no_writer)?;
        if let Some(gate) = &writer.hold_gate { gate.acknowledge(through); }
        let receipts = match publication.install(&mut writer.pipeline, stream, through, runtime) {
            Ok(receipts) => receipts,
            Err(error) => {
                self.withdraw_writer();
                return Err(error);
            }
        };
        writer.acknowledged = through;
        if !receipts.is_empty() { writer.idle_since = runtime.now(); }
        writer.answered = runtime.now();
        let released = confirmed.released(writer.acknowledged).ok_or_else(no_writer)?;
        Ok(Published::new(released, receipts))
    }

    /// Appends one record and applies it on read-back, in the order of [`commit_run`]. Every record that erases comes this way: a
    /// burst takes none, and [`Self::commit_group`] and a restore append controls.
    pub(in crate::pipeline) async fn commit_one(
        &mut self,
        writer_epoch: AppendAuthority,
        mut write: Append,
    ) -> Result<Published> {
        Box::pin(async move {
        write.materialize_decision()?;
        let erases = write.records_erasure();
        let Ok((end, writes)) = drive(lent(commit_run::begin(write, erases), self), |(ask, writes)| async move {
            let told = match ask {
                Ask::Arm => writes.database.erasure().arm_unfinished_erase().await.map(|()| Told::Armed),
                Ask::Stage(mut write) =>
                    writes.database.settle_erased_staging(writer_epoch, &mut write).await.map(|()| Told::Staged(write)),
                Ask::Append(write) => writes.land(writer_epoch, vec![write]).await.map(|(published, _)| Told::Appended(published)),
            };
            Ok::<_, Infallible>((told.unwrap_or_else(Told::Failed), writes))
        }).await;
        end.map_err(|refusal| match refusal {
            Refusal::Append(error) => error,
            Refusal::Unsent(error) => writes.begin_write_recovery(AttemptError::BeforeAppend(error)),
            Refusal::Stray => writes.begin_write_recovery(AttemptError::Unresolved(
                order_error("A step of a record's commit answered another one"))),
        })
        }).await
    }

    /// Appends one ordered group of control records and applies it on read-back.
    pub(in crate::pipeline) async fn commit_group(&mut self, writer_epoch: AppendAuthority, writes: Vec<Append>) -> Result<Published> {
        Box::pin(async move {
        self.land(writer_epoch, writes).await.map(|(published, _)| published)
        }).await
    }

    /// Appends `writes`, which hold reserved positions, as one acknowledged group and applies it on read-back.
    /// A refusal before the append gives the positions back, so the writer stays settled.
    pub(super) async fn land(
        &mut self, writer_epoch: AppendAuthority, writes: Vec<Append>,
    ) -> Result<(Published, Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>)> {
        let mut authority = match self.database.write_view().append_authority(writer_epoch.epoch) {
            Ok(authority) => authority,
            Err(error) => return Err(self.begin_write_recovery(AttemptError::BeforeAppend(error))),
        };
        let Appended { accepted, restore_opening } = match authority.append(writes).await {
            Ok(appended) => appended,
            Err(error) => return Err(self.append_failed(error).await),
        };
        let published = self.publish_staged(writer_epoch, accepted)
            .await
            .map_err(|error| self.begin_write_recovery(AttemptError::Unresolved(error)))?;
        Ok((published, restore_opening))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use bytes::Bytes;
    use crate::pipeline::test_support::{Cell as TestCell, DATABASE};
    use rtdb_frame_evidence::frame_header::{FrameAddress, FrameOpening, RestoredRecordOpening};
    use rtdb_log::segment_log::commitment::{OpeningPurpose, RecordProtection, SealHeader};

    struct RecordedSeal {
        address: FrameAddress,
        plain: Vec<u8>,
        opening: FrameOpening,
        ciphertext: Bytes,
    }

    /// Production seals use fresh salts and keys. Replay one seal per LSN only
    /// after checking all inputs, including the header built from its digest.
    struct ReplaySeals {
        protection: Arc<dyn RecordProtection>,
        writer: std::thread::ThreadId,
        seals: std::sync::Mutex<BTreeMap<Lsn, RecordedSeal>>,
    }

    #[async_trait::async_trait]
    impl RecordProtection for ReplaySeals {
        async fn seal(
            &self, at: Lsn, address: FrameAddress, header: SealHeader<'_>, plain: &[u8],
        ) -> Result<(FrameOpening, Bytes, Option<RestoredRecordOpening>)> {
            if std::thread::current().id() == self.writer {
                let seal = self.seals.lock().unwrap().remove(&at).unwrap();
                assert_eq!(address, seal.address);
                assert_eq!(plain, seal.plain.as_slice());
                let SealHeader::Continuing(encode) = header else { panic!("expected continuing frame") };
                assert_eq!(encode(seal.opening.header.digest())?, seal.opening.header);
                return Ok((seal.opening, seal.ciphertext, None));
            }
            let (opening, ciphertext, restore) = self.protection.seal(at, address, header, plain).await?;
            assert!(restore.is_none());
            let seal = RecordedSeal { address, plain: plain.to_vec(), opening: opening.clone(), ciphertext: ciphertext.clone() };
            assert!(self.seals.lock().unwrap().insert(at, seal).is_none());
            Ok((opening, ciphertext, restore))
        }

        async fn open(
            &self, _: Lsn, _: &FrameOpening, _: &[u8; 32], _: &[u8], _: &dyn rtdb_format::log_record::RecordFacts, _: OpeningPurpose,
        ) -> Result<Option<Bytes>> { unreachable!() }

        async fn open_restore_opening(
            &self, _: Lsn, _: &FrameOpening, _: &[u8; 32], _: &[u8], _: &dyn rtdb_format::log_record::RecordFacts,
        ) -> Result<Option<RestoredRecordOpening>> { unreachable!() }

        async fn puncture(
            &self, _: rtdb_log::ReleasedRecord, _: &FrameOpening, _: &[u8], _: &dyn rtdb_format::log_record::RecordFacts,
        ) -> Result<()> { unreachable!() }

        async fn fault(&self, _: &logkeeper_contract::SegmentRef, _: Lsn, _: logkeeper_contract::BatchSeal) { unreachable!() }

        async fn split_history(&self, _: Lsn, _: &rtdb_frame_evidence::frame_header::SplitHistory) { unreachable!() }
    }

    #[tokio::test]
    async fn sealed_span_rejects_missing_duplicate_and_swapped_interiors_with_the_same_tip() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let log = Arc::new(authority.db_log.clone());
        let mut inputs = Vec::new();
        for _ in 0..4 {
            let write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
            let capture = rtdb_tx::log_entry::capture_continuing(&log, write.at, authority.stream, &write.entry).unwrap();
            inputs.push((write, capture));
        }
        let first = inputs[0].0.at;
        let last = inputs[3].0.at;
        let mut sealed = encode_group(authority.runtime.as_ref(), inputs, last).await.unwrap();
        let tail = sealed_tail(first, 4, &sealed).unwrap();
        let original = sealed[1].record.clone();
        let mut changed = original.clone().into_record();
        let mut bytes = changed.bytes.to_vec();
        bytes[0] ^= 1;
        changed.bytes = Bytes::from(bytes);
        sealed[1].record = rtdb_log::segment_log::SealedRecord::raw(changed);
        assert_eq!(sealed_tail(first, 4, &sealed).unwrap(), tail);
        sealed[1].record = original;
        assert!(sealed_tail(first, 4, &[]).is_err());
        sealed.swap(1, 2);
        assert!(sealed_tail(first, 4, &sealed).is_err());
        sealed[1].write.at = sealed[2].write.at;
        assert!(sealed_tail(first, 4, &sealed).is_err());
        sealed.remove(1);
        assert!(sealed_tail(first, 4, &sealed).is_err());
    }

    #[tokio::test]
    async fn ordinary_settlement_binds_interior_bytes_then_rechecks_the_sending_seat() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let writes = (0..2).map(|_| writer.writes().reserve_control(epoch, Record::Beacon).unwrap()).collect();
        let Ok(batch) = authority.prepare(writes).await else { panic!("prepare pair") };
        let records = Arc::clone(&batch.records);
        let ceiling = batch.witness_ceiling;
        let Sending::Sent(pending) = authority.send(batch, AppendKind::Other).await else { panic!("send pair") };
        let Ok(appended) = pending.await else { panic!("acknowledge pair") };
        let seat = authority.db_log.seat().unwrap();
        let packets = &appended.accepted.packets;
        assert_eq!(packets.len(), 1);
        assert!(seat.require_settlement(packets).unwrap().holds(seat.database_id(), seat.epoch, records[1].0));
        assert_eq!(seat.settle_prepared(packets, &records, ceiling).unwrap(), records[1].0);

        let mut changed = records.to_vec();
        let mut bytes = changed[0].1.bytes.to_vec();
        bytes[0] ^= 1;
        changed[0].1.bytes = Bytes::from(bytes);
        assert!(matches!(seat.settle_prepared(packets, &changed, ceiling), Err(SegmentLogError::Corrupted)));

        drop(seat.writer.withdraw().await);
        assert!(matches!(seat.settle_prepared(packets, &records, ceiling), Err(SegmentLogError::Fenced)));
        assert_eq!(cell.committed(DATABASE).await, records[1].0);
    }

    #[tokio::test]
    async fn offloaded_group_matches_sequential_frames_and_folds_uncommitted_witnesses() {
        let host = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        authority.runtime = {
            let _entered = host.enter();
            rtdb_effects::system::monotonic()
        };
        assert!(authority.runtime.parallel());
        let first = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let through = first.at;
        assert!(authority.append(vec![first]).await.is_ok());

        let replay = Arc::new(ReplaySeals {
            protection: authority.db_log.protection().unwrap(),
            writer: std::thread::current().id(),
            seals: Default::default(),
        });
        authority.db_log = authority.db_log.with_record_protection(replay.clone());
        let writes = (0..8).map(|_| writer.writes().reserve_control(epoch, Record::Beacon).unwrap()).collect();
        let Ok(batch) = authority.prepare(writes).await else { panic!("prepare group") };
        assert_eq!(batch.records.len(), 8);
        assert_eq!(batch.frames.len(), 8);
        for (index, Frame { write, .. }) in batch.frames.iter().enumerate() {
            let mut entry = Entry {
                epoch: epoch.epoch, record: Record::Beacon, fork: None, sections: Default::default(),
                witnessed: Vec::new(), coordinates: FrameCoordinates::aligned(17),
            };
            let at = Lsn(through.0 + 1 + index as u64);
            let frame = authority.db_log.encode(at, authority.stream, &mut entry).await.unwrap();
            assert_eq!(write.at, at);
            assert_eq!(batch.records[index], (at, frame.record.into_record()));
            assert_eq!(batch.frames[index].digest, frame.digest);
            assert_eq!(entry.witnessed.last().unwrap().through, through);
            assert_eq!(write.entry.witnessed, entry.witnessed);
            assert_eq!(write.entry.coordinates, entry.coordinates);
            if index == 7 {
                let tail: [u8; 32] = Sha256::digest(&frame.accepted).into();
                assert_eq!(batch.tail, tail);
            }
        }
        assert!(replay.seals.lock().unwrap().is_empty());
        drop(authority);
        tokio::task::spawn_blocking(move || drop(host)).await.unwrap();
    }

    /// Prepares one control on a fresh writer whose retained stock is `held(total, reserve)`. On a refusal the cursor and
    /// the charge are unchanged and the writer, failing the attempt, stays serving; on admission it answers the charged
    /// stock.
    async fn prepare_control_at(
        held: impl FnOnce(u64, u64) -> u64, record: Record, sections: Option<rtdb_history::Entry>,
    ) -> (u64, std::result::Result<u64, Anomaly>) {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let total = authority.budget.byte_limit.expect("the test cell sets a log quota");
        let held = held(total, (total / 16).min(4_096));
        authority.budget.retained_bytes = held;
        let first = authority.next;
        let mut write = writer.writes().reserve_control(epoch, record).unwrap();
        if let Some(sections) = sections {
            write.entry.sections = sections;
        }
        match authority.prepare(vec![write]).await {
            Ok(_) => (held, Ok(authority.budget.retained_bytes)),
            Err(AttemptError::BeforeAppend(refusal)) => {
                assert_eq!(authority.next, first);
                assert_eq!(authority.budget.retained_bytes, held);
                let failed = writer.writes().append_failed(AttemptError::BeforeAppend(refusal)).await;
                assert!(!writer.seat.phase.recovering(), "a refusal that sends nothing costs no recovery");
                assert!(writer.seat.phase.serving().is_some());
                (held, Err(failed))
            }
            Err(_) => panic!("a log budget refusal is definite and unsent"),
        }
    }

    fn cursor_pin() -> rtdb_history::Entry {
        rtdb_history::Entry::single(&rtdb_fold_persisted::sections::HistoryPin {
            name: "cursor".into(), time: 0, expires: i64::MAX - 1, after: None, original_at: None,
            cursor_started: None, class: rtdb_history::history_pin::PinClass::Read, settling: None, account: None,
        }).unwrap()
    }

    fn redeemed() -> Record {
        Record::Reservation(ReservationRecord {
            sequence: 1,
            event: ReservationEvent::Redeemed {
                principal: [1; 32], lapse: i64::MAX, footprint: Vec::new(), predecessor: 0, attempt: [2; 32], lease_micros: 1,
            },
        })
    }

    fn ended() -> Record {
        Record::Reservation(ReservationRecord { sequence: 1, event: ReservationEvent::Ended })
    }

    fn above_client_ceiling(total: u64, reserve: u64) -> u64 {
        let held = total - total / 4 + 1;
        assert!(held + 4_096 < total - 3 * reserve, "the stock leaves control headroom for one small record");
        held
    }

    #[tokio::test]
    async fn a_client_pin_or_redemption_above_the_client_ceiling_is_refused_flush_pressure() {
        for (record, sections) in [(Record::Beacon, Some(cursor_pin())), (redeemed(), None)] {
            let (_, prepared) = prepare_control_at(above_client_ceiling, record, sections).await;
            let refusal = prepared.expect_err("a client command above the client ceiling");
            assert_eq!(refusal.code, crate::errors::LOG_FLUSH_PRESSURE);
        }
    }

    #[tokio::test]
    async fn owed_controls_keep_the_headroom_above_the_client_ceiling() {
        let released = rtdb_history::Entry::single(&rtdb_fold_persisted::sections::HistoryPinReleased { name: "cursor".into() }).unwrap();
        for (record, sections) in [(Record::Beacon, None), (ended(), None), (Record::Beacon, Some(released))] {
            let (held, prepared) = prepare_control_at(above_client_ceiling, record, sections).await;
            assert!(prepared.expect("owed control work is admitted above the client ceiling") > held);
        }
    }

    #[tokio::test]
    async fn client_pins_and_redemptions_below_the_client_ceiling_are_admitted() {
        for (record, sections) in [(Record::Beacon, Some(cursor_pin())), (redeemed(), None)] {
            let (held, prepared) = prepare_control_at(|total, _| total / 2, record, sections).await;
            assert!(prepared.expect("a quiet client command is admitted") > held);
        }
    }

    #[tokio::test]
    async fn a_decided_write_is_refused_before_its_append_under_a_suspension() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let claims = rtdb_token_issuer::VerifiedClaims::default();
        let request = crate::pipeline::tests::put(1, 1, "slipped past admission");
        let planned = writer.writes().decide_one(&request, TransactionOrder::Local, &claims, None, rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap();
        let Planned::Append(write) = planned else { panic!("expected a fresh decision") };
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let first = authority.next;
        authority.admission = crate::WriterAdmission::Suspended {
            scope: rtdb_log::ScopeRef { database_id: rtdb_store::register::Db(DATABASE), writer_epoch: epoch.epoch.0 },
            fence: None, retired_through: 0,
        };
        assert!(matches!(authority.prepare(vec![write]).await,
            Err(AttemptError::BeforeAppend(error)) if error.code.name == rtdb_value::error::SUSPENDED));
        assert_eq!(authority.next, first);
    }

    #[tokio::test]
    async fn each_send_takes_the_bound_the_cell_allows_at_that_send() {
        use std::sync::atomic::{AtomicI64, Ordering};
        use logkeeper_contract::{BoxFuture, ReadResult};

        struct Until(AtomicI64);

        impl rtdb_log::database_scope::CellWriteFence for Until {
            fn check(&self, _: &rtdb_domain::names::CellName) -> BoxFuture<'_, ReadResult<()>> { Box::pin(async { Ok(()) }) }

            fn append_ceiling(&self) -> Option<i64> { Some(self.0.load(Ordering::SeqCst)) }
        }

        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let until = Arc::new(Until(AtomicI64::new(i64::MIN)));
        let mut seat = authority.db_log.seat().unwrap().clone();
        seat.log = seat.log.pool().with_cell_write_fence(until.clone()).database(DATABASE);
        authority.db_log = authority.db_log.seated(seat);
        let write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let Ok(batch) = authority.prepare(vec![write]).await else { panic!("prepare") };
        assert_eq!(batch.member_ceiling, None);

        let Sending::Sent(late) = authority.send(batch, AppendKind::Other).await else { panic!("claim") };
        let Err(AppendFailed::Definite { error, batch }) = late.await else { panic!("a keeper past the bound refuses") };
        assert!(matches!(error, AttemptError::SegmentLog(SegmentLogError::WallAhead { .. })));
        until.0.store(i64::MAX, Ordering::SeqCst);
        let Sending::Sent(again) = authority.send(*batch, AppendKind::Other).await else { panic!("claim again") };
        assert!(again.await.is_ok());
    }

    #[tokio::test]
    async fn busy_and_definite_retries_send_the_same_sealed_group() {
        use logkeeper_contract::{Refusal, WriteError};
        use logkeeper_testkit::{FaultLog, LogCall};

        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
        let mut writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let first = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        authority.budget.retained_bytes = 0;
        let Ok(first) = authority.prepare(vec![first]).await else { panic!("prepare first") };
        let prior = first.frames.iter().map(|frame| frame.charge).sum::<u64>();
        let Sending::Sent(pending) = authority.send(first, AppendKind::Other).await else { panic!("claim first") };
        let writes = (0..4).map(|_| writer.writes().reserve_control(epoch, Record::Beacon).unwrap()).collect();
        let Ok(batch) = authority.prepare(writes).await else { panic!("prepare next") };
        let records = Arc::clone(&batch.records);
        let digests: Vec<_> = batch.frames.iter().map(|frame| frame.digest).collect();
        let stored = records.iter().map(|(_, record)| record.bytes.len() as u64).sum::<u64>();
        assert_eq!(batch.charge(), stored);
        assert_eq!(authority.budget.retained_bytes, prior + stored);
        let batch = {
            let seat = &authority.db_log.seat().unwrap().writer;
            let mut withdrawal = std::pin::pin!(seat.withdraw());
            assert!(futures::poll!(&mut withdrawal).is_pending());
            let Sending::Busy(batch) = authority.send(batch, AppendKind::Other).await else { panic!("withdrawal queued") };
            batch
        };
        assert!(Arc::ptr_eq(&records, &batch.records));
        assert!(pending.await.is_ok());
        faults.inject(LogCall::Append, WriteError::Definite(Refusal::Unreachable));
        let Sending::Sent(failed) = authority.send(batch, AppendKind::Other).await else { panic!("claim after busy") };
        let Err(AppendFailed::Definite { batch, .. }) = failed.await else { panic!("definite refusal") };
        assert!(Arc::ptr_eq(&records, &batch.records));
        let Sending::Sent(retry) = authority.send(*batch, AppendKind::Other).await else { panic!("claim retry") };
        let Ok(appended) = retry.await else { panic!("settle retry") };
        let (_, frames, _) = appended.accepted.batch.into_parts();
        assert_eq!(authority.budget.retained_bytes, prior + frames.iter().map(|frame| frame.charge).sum::<u64>());
        assert_eq!(frames.len(), records.len());
        for (i, (at, record)) in records.iter().enumerate() {
            assert_eq!(frames[i].write.at, *at);
            assert_eq!(frames[i].charge, rtdb_log::segment_log::retained_charge(record.bytes.len()));
            assert_eq!(frames[i].digest, digests[i]);
        }
        assert_eq!(cell.committed(DATABASE).await, records.last().unwrap().0);
        for (at, record) in records.iter() {
            assert_eq!(&cell.logs.record(DATABASE, *at).await.unwrap().unwrap(), record);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn claimed_work_progresses_before_the_writer_polls_either_result() {
        let (release, held) = oneshot::channel();
        let first = drive_claim(async move { held.await.unwrap() });
        let (finished, done) = oneshot::channel();
        let second = drive_claim(async move {
            finished.send(()).unwrap();
            2
        });

        tokio::time::timeout(Duration::from_secs(1), done).await.unwrap().unwrap();
        release.send(1).unwrap();
        assert_eq!(first.await, Ok(1));
        assert_eq!(second.await, Ok(2));
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_an_unobserved_claim_cancels_the_child() {
        let (started, running) = oneshot::channel();
        let (guard, released) = oneshot::channel::<()>();
        let claim = drive_claim(async move {
            started.send(()).unwrap();
            std::future::pending::<()>().await;
            drop(guard);
        });
        tokio::time::timeout(Duration::from_secs(1), running).await.unwrap().unwrap();
        drop(claim);
        assert!(tokio::time::timeout(Duration::from_secs(1), released).await.unwrap().is_err());
    }

    #[tokio::test]
    async fn losing_the_claim_task_never_authorizes_a_resend() {
        let claim = drive_claim(async { panic!("failed WAL task") });
        assert!(matches!(claim.await, Err(AppendFailure::Unknown(SegmentLogError::Unavailable))));
    }

    #[tokio::test]
    async fn inline_and_single_worker_groups_match_sequential_frames() {
        for group_size in [1usize, 3, 6] {
            let cell = TestCell::new();
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            let epoch = writer.authority().unwrap();
            let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
            let first = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
            let through = first.at;
            assert!(authority.append(vec![first]).await.is_ok());

            let writes = (0..group_size).map(|_| writer.writes().reserve_control(epoch, Record::Beacon).unwrap()).collect();
            let Ok(batch) = authority.prepare(writes).await else { panic!("prepare group of {group_size}") };
            assert_eq!(batch.records.len(), group_size);
            assert_eq!(batch.frames.len(), group_size);
            for (index, Frame { write, .. }) in batch.frames.iter().enumerate() {
                let at = Lsn(through.0 + 1 + index as u64);
                assert_eq!(write.at, at);
                assert_eq!(batch.records[index].0, at);
                assert_eq!(write.entry.witnessed.last().unwrap().through, through);
            }
        }
    }

    #[tokio::test]
    async fn burst_publish_defers_full_evidence_pack_work_with_equivalent_archive() {
        use crate::pipeline::cut_evidence::PACK_RECORDS;
        use rtdb_reclaim_ledger::seal_archive::{Archive, SegmentRange};

        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let segment = writer.db_log.seat().unwrap().segment();
        let first = segment.genesis.base.0;
        let last = first + PACK_RECORDS - 1;
        let prefix = SegmentRange { first: Lsn(first), last: Lsn(last), segment: segment.id.0 };

        let mut deferred = None;
        while writer.state().head.0 < last {
            let write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
            let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
            let Ok(Appended { accepted, .. }) = authority.append(vec![write]).await else { panic!("append beacon") };
            let packet = rtdb_log::segment_log::ConsumedTo::acknowledged(accepted.packets.last().unwrap()).unwrap();
            let (_, work) = writer.writes().publish_staged_with_evidence(epoch, accepted, true).await.unwrap();
            assert_eq!(writer.state().consumed().packet(), Some(packet), "the fold stands where the quorum acknowledged");
            if work.is_some() {
                deferred = work;
            }
        }
        let archive = Archive::new(writer.store.as_ref(), &writer.options.domain, DATABASE, logkeeper_contract::Replication::Standard);
        let work = deferred.expect("crossing PACK_RECORDS boundary must produce deferred archive work");
        assert!(!archive.contains(prefix).await.unwrap());
        work.run().await.unwrap();
        assert!(archive.contains(prefix).await.unwrap());
    }

    /// The publication token of a group whose own writer still serves, with no pack due.
    fn confirmed(group: &crate::acknowledged::Settled) -> publish_order::ConfirmedNow {
        let owned = || {
            let held = rtdb_log::seat::PacketsHeldNow::fixture(group.database(), group.epoch(), group.through());
            publish_order::owned(group, held).expect("an owned group")
        };
        owned().installed().authorized(Some(group.epoch())).expect("the group's writer")
            .due(group.through(), 1, Lsn(0)).kept(None, None).expect("no pack is due")
            .confirmed(owned()).expect("the same group")
    }

    /// An erase that releases a staged part is settled after its rows were staged, so its staged receipt row still holds the
    /// evidence it was judged with. When the folded head stands at another cut, the writer has no other row for it. It
    /// used to serve that row, and a retry read a receipt the log does not hold. The writer now withdraws, the client is told
    /// that the outcome is unknown, and a retry reads the receipt of the log's own record.
    #[tokio::test]
    async fn a_settled_erase_is_never_served_from_its_outdated_receipt_row() {
        use crate::pipeline::writer::{decisions::{DecisionInput, GroupDecision}, transact_kind_tests::{erase, staged_row}};
        use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
        use rtdb_typed_model::submit::Submit;
        use {rtdb_value::error::OutcomeEffect, rtdb_domain::retry_identity::RetryIdentity};

        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let binding = writer.writes().adapter_writer().await.unwrap();
        let admission = PublicationAdmission { writer: binding, grant: None, request: None };
        let id = PublicationId { database: binding.db_log, principal: [1; 32], key: RetryIdentity::perpetual([3; 16]).unwrap() };
        let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
        let part = Part::new(Vec::new(), vec![staged_row([b"unit/subject".to_vec()].into())]).unwrap();
        writer.stage_publication_part(admission, &id, key, None, part, 4096).await.unwrap();
        assert!(writer.head().meta.staging_root().charged_bytes() > 0);

        let request = GuardedWrite::adapter([1; 32], Submit {
            fence_lineage: None, blinding: None, database_id: binding.db_log.bytes(), retry_key: RetryIdentity::perpetual([6; 16]).unwrap(),
            guards: vec![], ops: vec![erase()], within: None,
        });
        let epoch = writer.authority().unwrap();
        let claims = VerifiedClaims::default();
        let decisions = writer.writes().decide_group(vec![DecisionInput {
            append_witness: false, request: &request, prefetched: &mut None, order: TransactionOrder::Local,
            premises: rtdb_tx_contract::premises::FreshPremises::NONE, preparation: Preparation::Pinned, claims: &claims,
        }]).await;
        let Some(GroupDecision::Decided(Ok(Planned::Append(mut write)))) = decisions.into_iter().next() else {
            panic!("the erase must append")
        };
        let version = write.version.0;
        let judged = write.transaction().unwrap().receipt().clone();
        assert!(writer.seat.phase.serving().unwrap().pipeline.holds_rows_through(version));
        writer.settle_erased_staging(epoch, &mut write).await.unwrap();
        let settled = write.transaction().unwrap().receipt().clone();
        assert_ne!(settled.adapter, judged.adapter, "the settlement rewrites the staged receipt");
        assert!(!writer.seat.phase.serving().unwrap().pipeline.holds_rows_through(version));

        let folded = writer.state().transactions.head().clone();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let Ok(Appended { accepted, .. }) = authority.append(vec![write]).await else { panic!("append the erase") };
        let group = accepted.batch.settled();
        assert_ne!(folded.cut().basis, settled.basis);
        let change = Publication::Anchored { anchors: Vec::new(), folded };
        let Err(error) = writer.writes().acknowledge_publication(confirmed(&group), change) else {
            panic!("the outdated receipt row must not be served")
        };
        assert_eq!(error.code, rtdb_fold_persisted::errors::TRANSACTION_ORDER);
        assert!(writer.seat.phase.writer().is_none());

        // The step that every waiter of a failed publication is answered from.
        let told = writer.writes().append_failed(AttemptError::Unresolved(error)).await;
        assert_eq!(told.code, crate::errors::WRITE_OUTCOME_UNKNOWN);
        assert_eq!(told.effect(), OutcomeEffect::MayHaveApplied);
        drop(writer);

        let mut writer = cell.writer(DATABASE, 2).await;
        let retry = writer.apply_transaction(&request).await.unwrap();
        assert!(retry.replayed);
        assert_eq!(retry.basis, settled.basis);
        assert_eq!(retry.adapter, settled.adapter);
        assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
    }

    #[tokio::test]
    async fn a_failed_control_after_a_witness_withdraws_only_the_writer() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let through = writer.state().head;
        let folded = writer.state().transactions.head().clone();
        let version = writer.state().stream.version(through).unwrap().0;
        let section = rtdb_history::Section::from_parts(
            "rtdb.test.NotAControl".to_owned(), rtdb_value::schema::SchemaId([0; 32]), Vec::new(),
        );
        let anchors = vec![Anchor::Witnessed(Timestamp(i64::MAX)), Anchor::Control { section, version }];
        let change = Publication::Anchored { anchors, folded };
        let prior = writer.state().transactions.head().meta.witnessed_lo();
        assert!(writer.seat.phase.serving().is_some());
        let cut = crate::acknowledged::Cut {
            database: writer.db_log.database_id(), epoch: epoch.epoch, through, offset: writer.state().stream.offset,
        };
        let frame = Frame::new(through, &[0], [1; 32], [2; 32]);
        let group = crate::acknowledged::bind(cut, through, vec![frame], [7; 32], |at| (*at, epoch.epoch)).unwrap().settled();
        assert!(writer.writes().acknowledge_publication(confirmed(&group), change).is_err());
        assert!(writer.seat.phase.writer().is_none());
        assert_eq!(writer.state().head, through);
        assert_eq!(writer.state().transactions.head().meta.witnessed_lo(), prior);
    }

    #[tokio::test]
    async fn revoked_after_acknowledgement_preserves_the_log_but_withholds_publication() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let before = writer.state().head;
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let at = write.at;
        let Appended { accepted, .. } = authority.append(vec![write]).await.unwrap();
        let seat = writer.db_log.seat().unwrap().clone();
        drop(seat.writer.withdraw().await);
        assert!(writer.writes().publish_staged(epoch, accepted).await.is_err());
        assert_eq!(writer.state().head, before);
        assert_eq!(cell.committed(DATABASE).await, at);
    }

    #[tokio::test]
    async fn refresh_published_advances_next_without_dropping_authority() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let first = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let expected_next = Lsn(first.at.0 + 1);
        let Ok(Appended { accepted, .. }) = authority.append(vec![first]).await else { panic!("append beacon") };
        writer.writes().publish_staged(epoch, accepted).await.unwrap();

        authority.refresh_published(writer.write_view()).unwrap();
        assert_eq!(authority.next, expected_next);
        assert_eq!(authority.writer_epoch.epoch, epoch.epoch);
    }

    #[tokio::test]
    async fn witnessed_lower_subtracts_seat_max_ahead_us_before_admit_before_refusal() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let first = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let Ok(Appended { accepted, .. }) = authority.append(vec![first]).await else {
            panic!("append beacon")
        };
        writer.writes().publish_staged(epoch, accepted).await.unwrap();
        authority.refresh_published(writer.write_view()).unwrap();

        let seat = authority.db_log.seat().unwrap();
        let latest = seat.witnessed.latest().expect("append records witness");
        assert!(latest.is_online());
        let raw_lo = latest.online_raw().expect("online append retains raw reading").lo;
        let max_ahead = seat.log.clock_bounds().max_ahead_us;
        let safe_lo = Timestamp(latest.safe_lower().as_micros());
        assert_eq!(safe_lo.0, raw_lo - i64::try_from(max_ahead).unwrap());
        assert_eq!(authority.witnessed_lower(), safe_lo);
        assert!(safe_lo.0 < raw_lo);

        // An admit_before above safe_lo (even at raw_lo) must not be prematurely refused under max_ahead_us.
        let mut within_margin = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        within_margin.admit_before = Some(Timestamp(raw_lo));
        let Ok(Appended { accepted, .. }) = authority.append(vec![within_margin]).await else {
            panic!("append within max_ahead margin must succeed")
        };
        writer.writes().publish_staged(epoch, accepted).await.unwrap();
        authority.refresh_published(writer.write_view()).unwrap();

        // An admit_before at or below safe_lo is known past in true time and refuses SHARD_LATE. Nothing was sent, so the
        // writer keeps serving.
        let mut past_safe = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        past_safe.admit_before = Some(authority.witnessed_lower());
        let Err(late) = authority.prepare(vec![past_safe]).await else { panic!("a passed deadline refuses") };
        assert!(matches!(&late, AttemptError::BeforeAppend(error) if error.code.name == crate::errors::SHARD_LATE_NAME));
        assert_eq!(writer.writes().append_failed(late).await.code.name, crate::errors::SHARD_LATE_NAME);
        assert!(!writer.seat.phase.recovering());
    }

    /// The writer stops between its own check and its send, and hears no keeper meanwhile.
    #[tokio::test]
    async fn a_keeper_refuses_a_record_whose_claim_ended_while_its_writer_was_stopped() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let end = 20_000_000;
        let behind = i64::try_from(authority.db_log.seat().unwrap().log.clock_bounds().max_behind_us).unwrap();
        let mut write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        write.admit_before = Some(Timestamp(end));
        write.claim_end = Some(Timestamp(end));
        let Ok(batch) = authority.prepare(vec![write]).await else { panic!("the claim still holds") };

        cell.at(end - behind);
        let Sending::Sent(late) = authority.send(batch, AppendKind::Other).await else { panic!("claim") };
        let Err(failed) = late.await else { panic!("the true time can be the end of the claim") };
        let AppendFailed::Definite { error: AttemptError::SegmentLog(SegmentLogError::WallAhead { .. }), .. } = &failed else {
            panic!("no keeper holds the record")
        };
        assert!(matches!(failed.into_error(), AttemptError::Local(error) if error.code == crate::errors::SHARD_LATE));
    }

    #[tokio::test]
    async fn a_keeper_takes_a_record_up_to_the_last_instant_of_its_claim() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let end = 20_000_000;
        let behind = i64::try_from(authority.db_log.seat().unwrap().log.clock_bounds().max_behind_us).unwrap();
        let mut write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        write.claim_end = Some(Timestamp(end));
        let Ok(batch) = authority.prepare(vec![write]).await else { panic!("prepare") };
        cell.at(end - behind - 1);
        let Sending::Sent(sent) = authority.send(batch, AppendKind::Other).await else { panic!("claim") };
        assert!(sent.await.is_ok());
    }

    /// F15-P8-3 negative control: writer prediction (`pending_lower()`) and the
    /// subsequent deterministic fold (`replay.rs`) consume the exact same
    /// already-widened `SafeLowerBound`, so a pin whose expiry lies in
    /// `(widened_lo, raw_lo]` is held by both.
    #[tokio::test]
    async fn pending_lower_prediction_matches_deterministic_fold_across_x7_margin() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();

        // Install a pin whose expiry (9_500_000) sits between widened (8_500_000) and raw (10_000_000).
        let pin = rtdb_fold_persisted::sections::HistoryPin {
            name: "f15-p8-3".into(),
            time: 0,
            expires: 9_500_000,
            after: None,
            original_at: None,
            cursor_started: None, class: rtdb_history::history_pin::PinClass::Read,
            settling: None, account: None,
        };
        let mut pin_write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        pin_write.entry.sections = rtdb_history::Entry::single(&pin).unwrap();
        let Ok(Appended { accepted, .. }) = authority.append(vec![pin_write]).await else {
            panic!("append pin")
        };
        writer.writes().publish_staged(epoch, accepted).await.unwrap();
        authority.refresh_published(writer.write_view()).unwrap();

        let seat = authority.db_log.seat().unwrap();
        let pending = seat.witnessed.pending_lower().expect("unfolded witness pending");
        assert_eq!(pending.as_micros(), 8_500_000);

        // Writer prediction using `pending_lower()` holds the pin.
        let predicted = writer.head().meta.witnessed(Timestamp(pending.as_micros()));
        assert!(predicted.pin("f15-p8-3").is_some());

        // Subsequent commit folds the pending witness deterministically and still holds the pin.
        let carrier = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let Ok(Appended { accepted, .. }) = authority.append(vec![carrier]).await else {
            panic!("append carrier")
        };
        writer.writes().publish_staged(epoch, accepted).await.unwrap();
        assert_eq!(writer.head().meta.witnessed_lo(), Some(Timestamp(8_500_000)));
        assert!(writer.head().meta.pin("f15-p8-3").is_some(), "deterministic fold agrees with writer prediction");
    }

    /// Two appends are in flight and are acknowledged at two times, one past the fence of an armed pin and one past its expiry.
    /// The next frame carries both witnesses. A replay folds each of them, and the writer folds the greater one.
    #[tokio::test]
    async fn a_frame_that_carries_two_witnesses_leaves_the_writer_and_a_replay_alike() {
        use crate::pipeline::{test_support::replayed::assert_replay_agrees, tests::put};
        use rtdb_history::history_pin::{PinClass, PinSettling, PinTerms, SettlesOn, settling_key};

        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "pin basis")).await.unwrap();
        let cut = writer.head().cut();
        let (fence, expires) = (cut.system_time.0 + 10_000_000, cut.system_time.0 + 20_000_000);
        let settling = PinSettling { request: settling_key(b"never sent"), on: SettlesOn::Refusal, fence: Timestamp(fence) };
        writer.forks().pin_feed("placed", cut.basis.position(), Timestamp(expires), PinClass::Durable,
            PinTerms { settling: Some(settling), account: None }).await.unwrap();

        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let mut batches = Vec::new();
        for _ in 0..2 {
            let write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
            let Ok(batch) = authority.prepare(vec![write]).await else { panic!("prepare") };
            batches.push(batch);
        }
        for (batch, now) in batches.into_iter().zip([fence + 2_000_000, expires + 2_000_000]) {
            cell.at(now);
            let Sending::Sent(sent) = authority.send(batch, AppendKind::Other).await else { panic!("claim") };
            let Ok(Appended { accepted, .. }) = sent.await else { panic!("append") };
            writer.writes().publish_staged(epoch, accepted).await.unwrap();
        }
        assert_eq!(authority.db_log.seat().unwrap().witnessed.unfolded(Lsn(0)).len(), 2, "the next frame carries both");
        writer.apply_transaction(&put(2, 2, "carrier")).await.unwrap();
        assert!(writer.head().meta.pin("placed").is_none());
        assert_replay_agrees(&writer).await;
    }

    #[tokio::test]
    async fn cancelling_submitted_claim_marks_stand_unknown_synchronously() {
        cancel_submitted_claim(false).await;
        cancel_submitted_claim(true).await;
    }

    async fn cancel_submitted_claim(poll_owner: bool) {
        use std::collections::VecDeque;
        use std::sync::Mutex;

        use logkeeper_contract::{Heads, Next, SealEnvelope, Sealed, UnknownCause, WriteError};
        use rtdb_log::{
            PoolLog,
            seat::test_support::{AckRewrite, InterceptAck},
        };

        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let log = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::new(cell.logs.handle(1)),
            cell.logs.segment_keys(),
            cell.logs.verifier(),
            rtdb_log::CellLimits::TEST_DEFAULT,
            crate::pipeline::test_support::cell_logs::CellLogs::scope(),
        )
        .database(DATABASE);
        let current = log.head().await.unwrap();
        let root = cell.logs.image_of(DATABASE, &current).await;
        let Sealed::Hot { head, writer } = log
            .heads()
            .seal(SealEnvelope::new(&log.log_ref(), current.version, Next::Open { checkpoint: None, last_allowed: None }))
            .await
            .unwrap()
        else {
            panic!("expected hot seal");
        };
        let (_release_tx, release_rx) = tokio::sync::oneshot::channel();
        let script = Arc::new(Mutex::new(VecDeque::new()));
        let (wrapped, _) = InterceptAck::new(writer, Arc::clone(&script));
        let mut db = cell.storage.writer_state(DATABASE).await.unwrap();
        db.seat_lifecycle()
            .open_writer(crate::recovery::Won {
                log,
                writer: Box::new(wrapped),
                version: head.version,
                root,
                tail: Vec::new(),
            })
            .await
            .unwrap();
        script.lock().unwrap().push_back(AckRewrite::Hold(release_rx));
        let epoch = db.authority().unwrap();
        let write = db.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let mut authority = db.write_view().append_authority(epoch.epoch).unwrap();
        let prepared = authority.prepare(vec![write]).await.unwrap_or_else(|_| panic!("prepare append"));
        let Sending::Sent(mut sent) = authority.send(prepared, AppendKind::Submits).await else {
            panic!("expected sent submit claim");
        };
        let seat = db.db_log.seat().unwrap().clone();
        assert!(!seat.stand().unknown_seen());

        let actual = seat.stand();
        if poll_owner {
            assert!(futures::poll!(&mut sent).is_pending());
            tokio::task::yield_now().await;
        }
        drop(sent);
        assert!(actual.unknown_seen());
        assert!(seat.stand().unknown_seen());
        assert_eq!(
            seat.writer.roll(seat.segment().id, None).await,
            Err(WriteError::unknown(UnknownCause::Append).into()),
        );
    }

    #[tokio::test]
    async fn pending_lower_under_matches_stricter_policy_floor_before_seal() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();

        cell.at(10_800_000);
        let seed = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let Ok(Appended { accepted, .. }) = authority.append(vec![seed]).await else {
            panic!("append seed");
        };
        writer.writes().publish_staged(epoch, accepted).await.unwrap();
        authority.refresh_published(writer.write_view()).unwrap();
        assert_eq!(writer.head().meta.witnessed_lo(), Some(Timestamp(8_500_000)));

        let seat = authority.db_log.seat().unwrap();
        assert_eq!(
            seat.witnessed.pending_lower_under(seat.log.policy_floor()).map(|lo| lo.as_micros()),
            Some(9_300_000),
        );

        let stricter = logkeeper_contract::ClockBounds::new(1_000_000, 2_000_000, 500).unwrap();
        seat.log.widen_policy_floor(stricter);
        let predicted = seat
            .witnessed
            .pending_lower_under(seat.log.policy_floor())
            .expect("strengthened pending lower");
        assert_eq!(predicted.as_micros(), 8_800_000);

        let carrier = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let Ok(Appended { accepted, .. }) = authority.append(vec![carrier]).await else {
            panic!("append carrier");
        };
        assert_eq!(
            accepted.batch.frames()[0].write.entry.witnessed.last().map(|folded| folded.safe_lower().as_micros()),
            Some(8_800_000),
        );
        writer.writes().publish_staged(epoch, accepted).await.unwrap();
        assert_eq!(writer.head().meta.witnessed_lo(), Some(Timestamp(8_800_000)));
    }
}
