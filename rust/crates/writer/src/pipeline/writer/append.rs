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

use std::{convert::Infallible, ops::ControlFlow};

use self::send_step::{Timely, claim_holds, timely};
use super::*;
use super::commit_run::{self, Ask, Refusal, Told};
use super::stages::{Accepted, Published, binding, publish_order};
use crate::acknowledged::Frame;
use rtdb_effects::plan::{drive, lent};
use rtdb_history::LogWork;
use rtdb_log::{AppendBatch, CommittedPacket, Generation, StorageRefusal, VerifiedAppend};
use rtdb_tx::{log_entry::CapturedFrame, record_codec::{FrameSlot, PreparedFrame, RecordCodec}};
use rtdb_domain::write_fence::WriteRefusal;
use crate::{cell_fence, home_log::{HomeLog, InFlight, Landing, LogSeat}};
use rtdb_unit_store::lineage::fork_fence::{FenceGate, GateCheck, GateTicket};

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
        use rtdb_storage_encoding::schema::Schema;
        let turn = matches!(self.entry.record, Record::Reservation(ReservationRecord {
            event: ReservationEvent::Reserved { .. } | ReservationEvent::Redeemed { .. }, ..
        }));
        append_step::client_command(turn, self.entry.sections.section(rtdb_fold_persisted::sections::HistoryPin::NAME).is_some())
    }
}

pub(in crate::pipeline) struct Authority {
    pub(super) db_log: HomeLog,
    /// The seat that the records are sealed for and sent on.
    pub(super) seat: Arc<LogSeat>,
    /// What the seat admits, which stands as long as the seat does.
    pub(super) admission: crate::WriterAdmission,
    /// Where the database is placed, which a refusal names.
    pub(super) place: rtdb_domain::placement::DbRef,
    pub(super) leave: super::leave::LeaveAsks,
    pub(super) hold_gate: Option<Arc<FenceGate>>,
    pub(super) memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub(super) due_reporter: Option<Arc<dyn rtdb_fold_contract::obligations::DueReporter>>,
    pub(super) row_expiry: super::super::expiry::OwnerExpiry,
    pub(super) wall: Arc<dyn bijection_effects::WallClock>,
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
    pub(super) runtime: Arc<dyn bijection_effects::Monotonic>,
    #[cfg(test)]
    pub(super) preparations: Arc<crate::pipeline::test_support::gated::Preparations>,
}

pub(in crate::pipeline) struct Appended {
    pub(super) accepted: Accepted,
    pub(super) restore_opening: Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>,
}

/// A record sealed for the generation that its group goes out under. The group's last one contributes the read-back hash.
struct Sealed {
    write: Append,
    frame: rtdb_log::Frame,
    digest: [u8; 32],
    charge: u64,
    restore_opening: Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>,
    tail: Option<[u8; 32]>,
}

struct SealedGroup {
    frames: Vec<Frame<Append>>,
    records: Vec<SentRecord>,
    tail: [u8; 32],
    restore_opening: Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>,
}

/// One record as it is sent. Its digest commits to the record without opening it.
pub(in crate::pipeline) struct SentRecord {
    pub(super) at: Lsn,
    pub(super) digest: [u8; 32],
    pub(super) frame: rtdb_log::Frame,
}

impl Sealed {
    fn new(write: Append, frame: PreparedFrame, last: Lsn) -> Self {
        let charge = frame.charge();
        let PreparedFrame { frame, digest, restore_opening, .. } = frame;
        let tail = append_step::tail_frame(write.at.0, last.0).then(|| Sha256::digest(&frame.body).into());
        Self { write, frame, digest, charge, restore_opening, tail }
    }
}

/// Validate the input span before separating the records of the log from their local frames.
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

/// Freeze each capture into its final input buffer.
/// A failed capture drops all buffers before the first task starts.
enum SealInputs<T> {
    Inline(Vec<T>),
    Offloaded(SealChunks<T>),
}

impl<T> SealInputs<T> {
    fn new(count: usize, parallel: bool) -> Self {
        if append_step::offload(parallel, count) {
            Self::Offloaded(SealChunks::new(count, seal_threads))
        } else {
            Self::Inline(Vec::with_capacity(count))
        }
    }

    fn push(&mut self, input: T) {
        match self {
            Self::Inline(inputs) => inputs.push(input),
            Self::Offloaded(chunks) => chunks.push(input),
        }
    }
}

/// Completed chunks are full, and the final one holds the remaining suffix.
/// A single worker owns just the current buffer.
struct SealChunks<T> {
    width: usize,
    unallocated: usize,
    full: Vec<Vec<T>>,
    current: Vec<T>,
}

impl<T> SealChunks<T> {
    fn new(count: usize, available: impl FnOnce() -> usize) -> Self {
        // Only query the OS if the group could use a second task.
        let workers = if append_w29_step::seal_tasks(count, 2) == 1 {
            1
        } else {
            append_w29_step::seal_tasks(count, available())
        };
        let width = count.div_ceil(workers);
        Self {
            width, unallocated: count - width,
            full: Vec::with_capacity(workers - 1), current: Vec::with_capacity(width),
        }
    }

    fn push(&mut self, input: T) {
        if self.current.len() == self.width {
            let slots = self.unallocated.min(self.width);
            self.unallocated -= slots;
            self.full.push(std::mem::replace(&mut self.current, Vec::with_capacity(slots)));
        }
        self.current.push(input);
    }

    fn into_chunks(self) -> impl Iterator<Item = Vec<T>> {
        self.full.into_iter().chain([self.current])
    }
}

async fn encode_group(
    runtime: &dyn bijection_effects::Monotonic, inputs: SealInputs<(Append, CapturedFrame)>, last: Lsn,
) -> Result<Vec<Sealed>> {
    match inputs {
        SealInputs::Inline(inputs) => {
            let count = inputs.len();
            if append_step::empty_group(count) { return Ok(Vec::new()); }
            encode_chunk(inputs, last, count).await
        }
        SealInputs::Offloaded(chunks) => {
            let sealed = Box::pin(encode_group_parallel(runtime, chunks, last)).await?;
            tracing::debug!(target: "rtdb::writer::burst", encode_offloaded_frames = sealed.len() as u64);
            Ok(sealed)
        }
    }
}

/// Join contiguous chunks in submission order, even when a later seal finishes first.
/// Record protection can await key assignment, so each chunk is a task the runtime port runs beside the writer.
async fn encode_group_parallel(
    runtime: &dyn bijection_effects::Monotonic, inputs: SealChunks<(Append, CapturedFrame)>, last: Lsn,
) -> Result<Vec<Sealed>> {
    let count = inputs.full.len() * inputs.width + inputs.current.len();
    if inputs.full.is_empty() {
        return bijection_effects::spawn_joined(runtime, encode_chunk(inputs.current, last, count)).await.ok_or_else(pipeline_closed)?;
    }
    let tasks = inputs.into_chunks().enumerate().map(|(index, chunk)| {
        // The first worker's output becomes the group's buffer.
        let capacity = if index == 0 { count } else { chunk.len() };
        bijection_effects::spawn_joined(runtime, encode_chunk(chunk, last, capacity))
    });
    let mut chunks = bijection_effects::join_all(tasks).await.into_iter();
    let mut sealed = chunks.next().flatten().ok_or_else(pipeline_closed)??;
    for chunk in chunks {
        sealed.extend(chunk.ok_or_else(pipeline_closed)??);
    }
    Ok(sealed)
}

type Opening = rtdb_frame_evidence::frame_header::RestoredRecordOpening;

/// The frames that the writer keeps of a sealed group, the records that it sends, and the opening of a restore among them.
fn split_sealed(sealed: Vec<Sealed>) -> (Vec<Frame<Append>>, Vec<SentRecord>, Option<Opening>) {
    let (mut frames, mut records) = (Vec::with_capacity(sealed.len()), Vec::with_capacity(sealed.len()));
    let mut restore_opening = None;
    for frame in sealed {
        restore_opening = frame.restore_opening.or(restore_opening);
        let at = frame.write.at;
        frames.push(Frame::new(frame.write, frame.charge, frame.digest));
        records.push(SentRecord { at, digest: frame.digest, frame: frame.frame });
    }
    (frames, records, restore_opening)
}

/// The earliest time from which one of the records may not be sent any more.
fn earliest_cutoff(frames: &[Frame<Append>]) -> Option<i64> {
    frames.iter().filter_map(|frame| frame.write.admit_before.map(|end| end.0)).min()
}

/// Whether the group is late and ends a reservation.
fn ends_late(sends: &Timely, frames: &[Frame<Append>]) -> bool {
    matches!(sends, Timely::Late) && frames.iter().any(|frame| matches!(frame.write.entry.record, Record::Reservation(ReservationRecord {
        event: ReservationEvent::Ended, ..
    })))
}

/// How many threads may seal at once.
fn seal_threads() -> usize {
    append_w29_step::seal_capacity(std::thread::available_parallelism().ok().map(|n| n.get()))
}

async fn encode_chunk(chunk: Vec<(Append, CapturedFrame)>, last: Lsn, capacity: usize) -> Result<Vec<Sealed>> {
    let mut sealed = Vec::with_capacity(capacity);
    for (write, capture) in chunk {
        sealed.push(encode_one_captured(write, capture, last).await?);
    }
    Ok(sealed)
}

/// The earliest row expiry that the records of `frames` arm.
fn first_armed_expiry(frames: &[Frame<Append>]) -> Option<i64> {
    frames.iter().filter_map(|frame| frame.write.armed_expiry_micros).min()
}

impl Authority {
    /// The newest already-widened true-time-safe keeper-witnessed lower bound on now:
    /// a before-T write is known late once it reaches T, with no clock of this node's read.
    /// `MIN` before anything was witnessed, which refuses nothing early.
    pub(in crate::pipeline) fn witnessed_lower(&self) -> Timestamp {
        let witness = self.seat.witnessed.latest_safe_lower();
        Timestamp(append_step::safe_lower(witness.map(|time| time.as_micros()), Timestamp::MIN.0))
    }

    /// Compact Schema-ID WAL batch codec sharing this writer's schema registry and segment emission tracker.
    pub(in crate::pipeline) fn wal_batch_codec(&self) -> rtdb_tx::log_entry::WalBatchCodec {
        rtdb_tx::log_entry::WalBatchCodec::with_shared_state(
            Arc::clone(&self.wal_schemas),
            Arc::clone(&self.wal_emitted),
        )
    }

    /// One batch with nothing of this authority's in flight: [`Self::prepare`], [`Self::send`], then its outcome: the clock
    /// bound after the append and the digest of the last record's bytes.
    pub(in crate::pipeline) async fn append(
        &mut self,
        writes: Vec<Append>,
    ) -> std::result::Result<Appended, AttemptError> {
        let mut batch = self.prepare(writes).await?;
        loop {
            let failed = match self.send(batch).await {
                Sending::Sent(sent) => match sent.await {
                    Ok(appended) => return Ok(appended),
                    Err(failed) => failed,
                },
                Sending::Refused(error, _) => return Err(error),
            };
            // The log rolled before it took the batch, so the same records go out under the new generation.
            let AppendFailed::Rolled(rolled) = failed else { return Err(failed.into_error()) };
            self.seat.adopt_generation();
            batch = *rolled;
        }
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
        self.next = writer.acknowledged.next().ok_or_else(rtdb_log::errors::exhausted)?;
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
        if result.is_err() {
            self.seat.witnessed.discard_carried_above(Lsn(rtdb_storage_encoding::counter::previous_or_first(before_next.0)));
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
        let group_size = writes.len();
        let generation = self.seat.generation();
        let (sealed, application_batch) = self.seal_writes(writes, expected, generation).await?;
        let SealedGroup { frames, records, tail, restore_opening } = self.admit_frames(self.next, group_size, sealed)?;
        let append = self.group_charge(&frames, application_batch)?;
        // A budget refusal is definite and unsent: nothing is claimed and the cursor and charge stay, so the writer may
        // reset locally instead of re-fencing.
        let budget = self.budget.admit(frames.iter().map(|frame| frame.charge), append).map_err(AttemptError::BeforeAppend)?;
        if let Some(row) = first_armed_expiry(&frames) {
            Box::pin(self.invite_row_expiry(row)).await;
        }
        let cut = acknowledged::Cut {
            database: self.db_log.database_id(), epoch: generation.epoch(), through: expected, offset: self.stream.offset,
        };
        // Commit the provisional charge with the cursor, after the last fallible preparation.
        self.next = stamped::after(self.next.0, group_size as u64).map(Lsn)
            .ok_or_else(rtdb_log::errors::exhausted).map_err(AttemptError::Local)?;
        self.budget = budget;
        self.erasures_past_limit.set(budget.erasures_past_limit);
        Ok(Prepared { claim: None, tenure: self.writer_epoch, generation, records, cut, frames, tail, restore_opening })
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
        &self, writes: Vec<Append>, expected: Lsn, generation: Generation,
    ) -> std::result::Result<(Vec<Sealed>, bool), AttemptError> {
        let mut application_batch = false;
        for (offset, write) in writes.iter().enumerate() {
            application_batch |= self.inspect_member(offset, write).await?;
        }
        Ok((self.seal_under(writes, expected, generation).await?, application_batch))
    }

    /// Seals `writes` for `generation`. A record names the generation that takes it, so its epoch is set here and not where it
    /// was decided. A decision keeps its body, so a write can be sealed again.
    async fn seal_under(
        &self, writes: Vec<Append>, expected: Lsn, generation: Generation,
    ) -> std::result::Result<Vec<Sealed>, AttemptError> {
        let group_size = writes.len();
        let codec = self.db_log.shared_codec();
        let mut captures = SealInputs::new(group_size, self.runtime.parallel());
        for write in writes {
            match self.capture_member(&codec, write, group_size, expected, generation).await? {
                ControlFlow::Break(genesis) => return Ok(vec![genesis]),
                ControlFlow::Continue(member) => captures.push(member),
            }
        }
        Box::pin(encode_group(self.runtime.as_ref(), captures, expected)).await.map_err(AttemptError::Local)
    }

    /// Captures one record for the generation that its group is sealed under. A genesis is sealed at once, and stands alone.
    async fn capture_member(
        &self, codec: &Arc<RecordCodec>, mut write: Append, group_size: usize, expected: Lsn, generation: Generation,
    ) -> std::result::Result<ControlFlow<Sealed, (Append, CapturedFrame)>, AttemptError> {
        use append_w33_step::Encoding;

        write.entry.epoch = generation.epoch();
        let outstanding = self.seat.witnessed.unfolded(write.at);
        match append_w33_step::encoding(group_size, write.genesis.is_some()) {
            Encoding::InvalidGenesis => Err(AttemptError::Local(order_error("Genesis occupies a singleton batch"))),
            Encoding::Genesis =>
                Box::pin(self.encode_genesis_special(codec, write, expected, generation, outstanding)).await.map(ControlFlow::Break),
            Encoding::Continuing => {
                let capture = self.capture_continuing(codec, &write, generation, &outstanding)?;
                Ok(ControlFlow::Continue((write, capture)))
            }
        }
    }

    fn capture_continuing(
        &self, codec: &Arc<RecordCodec>, write: &Append, generation: Generation,
        outstanding: &[rtdb_tx::record_codec::FoldedWitness],
    ) -> std::result::Result<CapturedFrame, AttemptError> {
        let capture = rtdb_tx::log_entry::capture_continuing(
            codec, write.at, self.stream, generation.segment(), outstanding, &write.entry,
        ).map_err(AttemptError::Local)?;
        // A root publication carries no reading, so the next record takes it.
        if capture.witnessed().is_empty() { self.seat.witnessed.uncarry(write.at); }
        Ok(capture)
    }

    /// Seals a batch that the log did not take again, for the generation that the seat holds now.
    async fn seal_again(&self, batch: Prepared, generation: Generation) -> std::result::Result<Prepared, AttemptError> {
        let Prepared { claim, tenure, cut, frames, .. } = batch;
        let expected = cut.through;
        let writes = frames.into_iter().map(|frame| frame.write).collect();
        let sealed = self.seal_under(writes, expected, generation).await?;
        let first = sealed.first().map(|frame| frame.write.at).ok_or_else(|| AttemptError::Local(order_error("The append group is empty")))?;
        let SealedGroup { frames, records, tail, restore_opening } = self.admit_frames(first, sealed.len(), sealed)?;
        let cut = acknowledged::Cut { epoch: generation.epoch(), ..cut };
        Ok(Prepared { claim, tenure, generation, records, cut, frames, tail, restore_opening })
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
        use rtdb_storage_encoding::schema::Schema;

        self.check_member_order(offset, write)?;
        let is_deferred = write.decision.as_ref().is_some_and(crate::speculation::HeadDecision::is_deferred);
        let decided = write.decision.is_some();
        let has_tx_batch = append_w33_step::carries_batch(decided, write.entry.sections.section(TxBatch::NAME).is_some());
        let trust_only = append_w33_step::reads_trust(has_tx_batch, decided, false)
            && rtdb_tx::transact::is_trust_only_entry(&write.entry.sections).map_err(AttemptError::Local)?;
        self.arm_due_indexes(write, is_deferred, has_tx_batch).await?;
        Ok(append_w33_step::is_application(has_tx_batch, trust_only))
    }

    /// Arms the index dues of the record where a reporter listens and the record can begin one.
    async fn arm_due_indexes(&self, write: &Append, is_deferred: bool, has_tx_batch: bool) -> std::result::Result<(), AttemptError> {
        if let Some(reporter) = &self.due_reporter
            && append_w33_step::arms_index(is_deferred, has_tx_batch, matches!(write.entry.record, Record::Beacon))
        {
            Box::pin(self.arm_member_indexes(write, reporter.as_ref())).await.map_err(AttemptError::Local)?;
        }
        Ok(())
    }

    async fn arm_member_indexes(
        &self, write: &Append, reporter: &dyn rtdb_fold_contract::obligations::DueReporter,
    ) -> Result<()> {
        let db = self.db_log.database();
        let facts = self.db_log.codec().record_facts();
        let (record, sections) = (&write.entry.record, write.sections());
        let projection = rtdb_format_keys::log_record::record_projection(record, facts)?;
        if let Some(tx) = rtdb_tx::log_entry::frame_transaction(&projection, sections)?
            && let Some(frame) = tx.submit_frame()?
        {
            rtdb_writer_index::index_stages::arm_index_stages(reporter, db, frame).await?;
        }
        Ok(())
    }

    fn admit_frames(&self, first: Lsn, group_size: usize, sealed: Vec<Sealed>) -> std::result::Result<SealedGroup, AttemptError> {
        let tail = sealed_tail(first, group_size, &sealed).map_err(AttemptError::Local)?;
        let (frames, records, restore_opening) = split_sealed(sealed);
        // Read here, because the sections of a decided record are empty until its frame is sealed.
        frames.iter().try_for_each(|Frame { write, .. }| {
            crate::pipeline::suspension::require_append_admitted(self.admission, &self.place, self.db_log.codec(), &write.entry.record, write.sections())
        }).map_err(AttemptError::BeforeAppend)?;
        let lower = self.witnessed_lower();
        let cutoff = earliest_cutoff(&frames);
        // A replay folds the witnesses of a frame before its record, so a decision must not follow a witness that settled its
        // key. `lower` was read after every frame took its witnesses, so it is at or above each of them, and at or above those
        // of every earlier frame. The other writes of the group are withdrawn with it, and each may be asked again.
        let fence = frames.iter().filter_map(|frame| frame.write.decision.as_ref()?.settles_before().map(|end| end.0)).min();
        let sends = timely(lower.0, cutoff, fence);
        Self::require_timely(sends, &frames)?;
        Ok(SealedGroup { frames, records, tail, restore_opening })
    }

    fn require_timely(sends: Timely, frames: &[Frame<Append>]) -> std::result::Result<(), AttemptError> {
        let ending = ends_late(&sends, frames);
        match send_step::send_timing(sends, ending) {
            send_step::SendTiming::Ready => Ok(()),
            send_step::SendTiming::ExpiredReservation => Err(AttemptError::BeforeAppend(
                rtdb_tx_contract::reservation::reservation_refused(rtdb_tx_contract::reservation::ticket::Refusal::Expired),
            )),
            send_step::SendTiming::MissedDeadline => Err(AttemptError::BeforeAppend(missed_deadline())),
            send_step::SendTiming::Withdrawn => Err(AttemptError::BeforeAppend(super::submission::withdrawn())),
        }
    }

    /// Whether the client work of a group is only erasure, which has a reserve of its own.
    fn client_append(&self, frames: &[Frame<Append>]) -> std::result::Result<LogAppend, AttemptError> {
        // Only a full stock tells erasure apart from other client work, so only then is the group read for it.
        if self.budget.evidence_has_room { return Ok(LogAppend::Client); }
        for Frame { write, .. } in frames {
            if !self.erasure_write(write)? { return Ok(LogAppend::Client); }
        }
        Ok(LogAppend::Erasure { records: frames.len() as u64 })
    }

    fn erasure_write(&self, write: &Append) -> std::result::Result<bool, AttemptError> {
        let (record, sections, facts) = (&write.entry.record, write.sections(), self.db_log.codec().record_facts());
        let beyond = rtdb_tx::log_entry::commits_beyond_erasure(record, sections, facts).map_err(AttemptError::BeforeAppend)?;
        let erases = rtdb_tx::log_entry::erases_stored_versions(record, sections, facts).map_err(AttemptError::BeforeAppend)?;
        Ok(append_w33_step::is_erasure_work(
            write.records_client_command(), crate::pipeline::cut_evidence::takes_reserve(beyond, erases),
        ))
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
        match reporter.arm_row_expiry(self.db_log.database(), arming.at()).await {
            Ok(()) => arming.answered(),
            Err(error) => tracing::warn!(database = %self.db_log.database(), code = error.code.name, "Could not arm the first row expiry of a database"),
        }
    }

    #[cold]
    async fn encode_genesis_special(
        &self, codec: &RecordCodec, mut write: Append, expected: Lsn, generation: Generation,
        witnessed: crate::witnessed_time::UnfoldedWitness,
    ) -> std::result::Result<Sealed, AttemptError> {
        let Some(genesis) = write.genesis.as_ref() else {
            return Err(AttemptError::Local(order_error("A genesis frame carries its genesis")));
        };
        let slot = FrameSlot { at: write.at, coordinates: self.stream, segment: generation.segment(), witnessed: witnessed.to_vec() };
        let frame = rtdb_tx::log_entry::encode_genesis(codec, slot, &mut write.entry, genesis).await.map_err(AttemptError::Local)?;
        Ok(Sealed::new(write, frame, expected))
    }

    /// Sends the next group behind every group that was sent before it. A group that was sealed for a generation that the log
    /// has left is sealed again first.
    pub(in crate::pipeline) async fn send(&self, batch: Prepared) -> Sending {
        Box::pin(self.send_inner(batch)).await
    }

    async fn send_inner(&self, batch: Prepared) -> Sending {
        let generation = self.seat.generation();
        let mut batch = match self.sealed_for(batch, generation).await {
            Ok(batch) => batch,
            Err(error) => return Sending::Refused(error, None),
        };
        let ticket = match self.prepare_send(&mut batch).await {
            Ok(ready) => ready,
            Err(error) => return Sending::Refused(AttemptError::BeforeAppend(error), Some(Box::new(batch))),
        };
        let sent = self.send_admitted(generation, &batch).await;
        Self::finish_ticket(ticket, &sent);
        match sent {
            Ok(flight) => self.observe(flight, batch),
            Err(error) => Sending::Refused(error, Some(Box::new(batch))),
        }
    }

    /// Tells an operator of a fence of an ancestor that refused a write and has stood for long.
    async fn tell_long_fence(&self, gate: &FenceGate, error: &Anomaly) {
        if let Some((issuer, stood)) = gate.long_standing().await {
            tracing::warn!(database = %self.db_log.database(), %issuer, seconds = stood.as_secs(), code = error.code.name,
                "A retention-hold fence of an ancestor has stood for more than a minute, and a write of this fork was refused, as is every restore of it. It ends once the ancestor has a writer. If the ancestor was lost or dropped, it ends once RTDB has settled the end of the ancestor's log");
        }
    }

    /// `batch`, sealed again where the generation of the seat moved on since.
    async fn sealed_for(&self, batch: Prepared, generation: Generation) -> std::result::Result<Prepared, AttemptError> {
        if send_step::needs_reseal(batch.generation.epoch().0, generation.epoch().0, batch.generation.bytes() == generation.bytes()) {
            return Box::pin(self.seal_again(batch, generation)).await;
        }
        Ok(batch)
    }

    /// Asks the cell whether the writer may still write, and sends. It is the last question before the send, since every
    /// earlier step can take a while.
    async fn send_admitted(&self, generation: Generation, batch: &Prepared) -> std::result::Result<InFlight, AttemptError> {
        match self.seat.admits().await {
            Ok(()) => {
                #[cfg(test)]
                self.seat.note_group(batch.frames.len());
                batch.append_batch().and_then(|records| self.seat.send(generation, records)).map_err(AttemptError::Log)
            }
            Err(WriteRefusal::Fenced) => Err(AttemptError::Log(StorageRefusal::Fenced)),
            Err(why @ WriteRefusal::Unwitnessed) => Err(AttemptError::BeforeAppend(cell_fence::refused(why))),
        }
    }

    fn finish_ticket(ticket: Option<GateTicket>, sent: &std::result::Result<InFlight, AttemptError>) {
        use send_step::TicketAction;
        match send_step::ticket_step(ticket, sent) {
            TicketAction::Exempt => {}
            TicketAction::Publish(held) => drop(held),
            TicketAction::Cancel(held) => held.unsent(),
        }
    }

    async fn prepare_send(&self, batch: &mut Prepared) -> Result<Option<GateTicket>> {
        let ticket = self.gate_ticket(batch).await?;
        // A batch sent again takes a fresh witness for its earliest claim.
        let earliest = batch.frames.iter().fold(None, |held, frame| {
            desk_step::earliest_step(held, frame.write.claim_end.map(|end| end.0))
        });
        batch.claim = match earliest {
            None => None,
            Some(end) => match ClaimWatch::begin(&self.db_log, Timestamp(end), Arc::clone(&self.runtime)).await {
                Ok(watch) => Some(watch),
                Err(error) => {
                    if let Some(ticket) = ticket { ticket.unsent(); }
                    return Err(error);
                }
            },
        };
        Ok(ticket)
    }

    async fn gate_ticket(&self, batch: &Prepared) -> Result<Option<GateTicket>> {
        let Some(gate) = &self.hold_gate else { return Ok(None) };
        let gated = FenceGate::classify(batch.frames.iter().map(|Frame { write, .. }| {
            rtdb_tx::log_entry::HoldFrame(self.stream.stream, &write.entry.record, &write.entry.sections, self.db_log.codec().record_facts())
        }))?;
        let last = rtdb_storage_encoding::coord::Lsn(batch.cut.through.0);
        match gate.check(&gated, |index, ancestor| {
            batch.frames.get(index)?.write.family_mask_read.newest(ancestor.into_bytes())
        }, last).await {
            Ok(GateCheck::Exempt) => Ok(None),
            Ok(GateCheck::Admitted(ticket)) => Ok(Some(ticket)),
            Err(error) => {
                self.tell_long_fence(gate, &error).await;
                Err(error)
            }
        }
    }

    /// The outcome of a batch that is on its way. A writer that is asked to leave does not wait for a log that finds no room
    /// for the batch: it leaves the outcome unknown, and the next writer's fence decides it.
    fn observe(&self, flight: InFlight, batch: Prepared) -> Sending {
        let (seat, leave, clock) = (Arc::clone(&self.seat), self.leave.clone(), Arc::clone(&self.runtime));
        let landed = async move {
            let landing = tokio::select! {
                biased;
                landing = flight.landed() => landing,
                () = leave.overdue(clock) => {
                    seat.close();
                    Landing::Unknown
                }
            };
            match landing {
                Landing::Committed(verified) => match seat.admits_answer(&verified).await {
                    true => batch.acknowledge(verified, &seat),
                    false => Err(AppendFailed::Unknown(AttemptError::MayHold(StorageRefusal::Transient))),
                },
                Landing::Refused(why) => Err(AppendFailed::Definite { error: AttemptError::Log(why), batch: Box::new(batch) }),
                Landing::Rolled => Err(AppendFailed::Rolled(Box::new(batch))),
                Landing::Unknown => Err(AppendFailed::Unknown(AttemptError::MayHold(StorageRefusal::Transient))),
            }
        };
        Sending::Sent(Sent { landed: Box::pin(landed) })
    }
}

/// The earliest end of the claims on the objects that a group names, and what a round said of the time before the group was sent.
/// From that end on, a collector can take the objects.
struct ClaimWatch {
    end: Timestamp,
    /// The latest time that it can have been when the round ended.
    upper: Timestamp,
    /// Read before the round, so what passed since then, a suspension of the host included, is never too little.
    since: bijection_effects::RelayAnchor,
    clock: Arc<dyn bijection_effects::Monotonic>,
}

impl ClaimWatch {
    /// Asks the log for the time, and refuses a claim that can have ended.
    async fn begin(
        time: &dyn rtdb_domain::time::TimeOracle, end: Timestamp, clock: Arc<dyn bijection_effects::Monotonic>,
    ) -> Result<Self> {
        let since = bijection_effects::RelayAnchor::sample(&clock);
        let upper = time.time_window().await?.upper();
        let watch = Self { end, upper, since, clock };
        if watch.holds() { Ok(watch) } else { Err(missed_deadline()) }
    }

    fn holds(&self) -> bool {
        self.since.observe(&self.clock)
            .map(|(_, _, passed)| rtdb_domain::lapse::rate_inflated(passed, rtdb_domain::lapse::HOST_SLOWEST_RATE_PPM))
            .and_then(|passed| u64::try_from(passed.as_micros()).ok())
            .is_some_and(|passed| claim_holds(self.upper.0, passed, self.end.0))
    }
}

/// A batch encoded and checked for the log by [`Authority::prepare`], not yet claimed.
pub(in crate::pipeline) struct Prepared {
    /// The claims on the objects that the records name, as of the newest send.
    claim: Option<ClaimWatch>,
    tenure: AppendAuthority,
    /// The generation that the records are sealed for.
    generation: Generation,
    pub(super) records: Vec<SentRecord>,
    pub(super) cut: acknowledged::Cut,
    frames: Vec<Frame<Append>>,
    tail: [u8; 32],
    pub(super) restore_opening: Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>,
}

impl Prepared {
    /// The bytes the group was admitted for. `LogBudget::admit` summed them without overflow before the group existed.
    pub(super) fn charge(&self) -> u64 { self.frames.iter().map(|frame| frame.charge).sum() }

    #[cfg(feature = "test-support")]
    #[allow(clippy::indexing_slicing, reason = "Only a test asks, for a member that it counted.")]
    pub(super) fn member_charge(&self, index: usize) -> u64 { self.frames[index].charge }

    #[cfg(test)]
    pub(super) fn frame_digest(&self, index: usize) -> [u8; 32] { self.frames[index].digest }

    fn append_batch(&self) -> std::result::Result<AppendBatch, StorageRefusal> {
        let first = self.records.first().ok_or(StorageRefusal::Invalid)?.at;
        let frames: Vec<_> = self.records.iter().map(|record| record.frame.clone()).collect();
        AppendBatch::new(first, &frames)
    }

    fn acknowledge(self, verified: VerifiedAppend, seat: &LogSeat) -> std::result::Result<Appended, AppendFailed> {
        // The record is on the log, but a collector can already have taken what it names. So nothing is told of it.
        if self.claim.as_ref().is_some_and(|claim| !claim.holds()) {
            return Err(AppendFailed::Unknown(AttemptError::Local(missed_deadline())));
        }
        let misplaced = || AppendFailed::Unknown(AttemptError::Local(order_error("The log acknowledgment does not match the prepared writer interval")));
        let Self { tenure, cut, frames, tail, restore_opening, records, .. } = self;
        let head = verified.cursor().through();
        let batch = crate::submitted::bind_settled(cut, head, frames, tail, &records, |record| (record.at, record.digest))
            .ok_or_else(misplaced)?;
        let packet = CommittedPacket::acknowledged(&verified, records.into_iter().map(|record| record.frame).collect())
            .map_err(|_| misplaced())?;
        seat.witnessed.committed(packet.first(), packet.last());
        Ok(Appended { accepted: Accepted { tenure, batch, verified, packet }, restore_opening })
    }
}

/// A prepared batch's claim on the log ([`Authority::send`]).
pub(in crate::pipeline) enum Sending {
    Sent(Sent),
    /// Nothing was sent. The batch is absent where its records could not be sealed again.
    Refused(AttemptError, Option<Box<Prepared>>),
}

/// A batch in flight: its outcome resolves after every batch sent before it.
pub(in crate::pipeline) struct Sent {
    pub(super) landed: std::pin::Pin<Box<dyn std::future::Future<Output = std::result::Result<Appended, AppendFailed>> + Send>>,
}

impl std::future::Future for Sent {
    type Output = std::result::Result<Appended, AppendFailed>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        self.landed.as_mut().poll(cx)
    }
}

/// How a sent batch failed.
pub(in crate::pipeline) enum AppendFailed {
    /// The log holds none of it.
    Definite { error: AttemptError, batch: Box<Prepared> },
    /// The log rolled first and holds none of it. The records go out again once they are sealed for the new generation.
    Rolled(Box<Prepared>),
    /// It, or part of it, may be held, or it landed and what follows its append failed: only the writer's recovery
    /// settles it.
    Unknown(AttemptError),
}

impl AppendFailed {
    pub(super) fn into_error(self) -> AttemptError {
        match self {
            Self::Definite { error, .. } => error,
            Self::Rolled(_) => AttemptError::Log(StorageRefusal::Transient),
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
        runtime: &dyn bijection_effects::Monotonic,
    ) -> Result<Vec<Receipt>> {
        let before = pipeline.durable_position();
        let bound = Arc::clone(&pipeline.durable().head().meta);
        let receipts = match self {
            Self::Reload(replacement) => {
                *pipeline = replacement;
                Vec::new()
            }
            Self::Applied { transactions, receipts } =>
                pipeline.acknowledge_applied(stream.version(through)?, transactions, receipts, runtime)?,
            Self::Anchored { anchors, folded } => Self::install_anchored(pipeline, stream.version(through)?.0, anchors, folded)?,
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

    fn install_anchored(pipeline: &mut SpeculativeHead, version: u64, anchors: Vec<Anchor>, folded: HeadState) -> Result<Vec<Receipt>> {
        for anchor in anchors { anchor.apply(pipeline)?; }
        let holds_rows = pipeline.holds_rows_through(version);
        let receipts = pipeline.acknowledge(version)?;
        // The folded head holds the rows replay staged from the entries. A decision whose receipt was settled after
        // its rows were staged has no others, so it is never served without that head.
        Self::install_rows(pipeline, folded, holds_rows)?;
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
    verified: VerifiedAppend,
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
        let mut group = Self {
            armed_expiry: first_armed_expiry(frames), ends_bound: false, begins_seed: false,
            text_places: rtdb_tx::text_room::TextPlaces::new(), left: Vec::new(),
        };
        for tx in frames.iter().filter_map(|frame| frame.write.transaction()) {
            group.note_bound_markers(tx.effects());
            if let Some(left) = tx.left_counts() { group.left.push((tx.receipt().basis, left)); }
            let places = rtdb_tx::text_room::counted_places(tx);
            if group.text_places.is_empty() { group.text_places = places; }
            else { group.text_places.extend(places); }
        }
        group
    }

    /// Only puts can arm the two walks. Classify their borrowed names once across the group.
    fn note_bound_markers(&mut self, effects: &[rtdb_tx::record_effect::Effect]) {
        use crate::pipeline::bound_reclaim::walk_step::writes_marker;
        use rtdb_bounds::bound::own_write::OwnTable;

        for effect in effects {
            if append_step::both_markers(self.ends_bound, self.begins_seed) { break; }
            let rtdb_tx::record_effect::Effect::Put { table, .. } = effect else { continue };
            let own = OwnTable::named_parts(&table.schema, &table.table);
            (self.ends_bound, self.begins_seed) = append_step::accumulate_markers(
                (self.ends_bound, self.begins_seed),
                writes_marker(own.map(|name| matches!(name, OwnTable::Ends))),
                writes_marker(own.map(|name| matches!(name, OwnTable::Seeds))),
            );
        }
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

fn only_witnesses(anchors: &[Anchor]) -> bool { anchors.iter().all(|anchor| matches!(anchor, Anchor::Witnessed(_))) }

fn reloads_fold(frames: &[Frame<Append>]) -> bool {
    frames.iter().any(|frame| reload_writer_fold(&frame.write.entry.sections))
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
        if seat.authority() != self.writer_epoch || !seat.owns(&self.verified) { return Err(no_writer()); }
        let held = publish_order::HeldNow::of(self.verified.cursor(), self.group.epoch());
        let owned = publish_order::owned(&self.group, held).ok_or_else(no_writer)?;
        database.require_live_seat()?;
        Ok(owned)
    }

    /// The epoch that this group's records carry, while `current` is the tenure that sent them. The records carry the epoch of
    /// their generation, which a roll moves within a tenure.
    fn epoch_of(&self, current: Option<WriterEpoch>) -> Option<WriterEpoch> {
        current.filter(|current| append_step::same_epoch(current.0, self.writer_epoch.epoch.0)).map(|_| self.group.epoch())
    }

    fn require_group(&self, database: &WriterCore, cut: &acknowledged::Cut) -> Result<()> {
        self.still_owned(database)?;
        if !acknowledged::belongs_to(cut, database.db_log.database_id(), self.group.epoch()) {
            return Err(order_error("The acknowledged group belongs to a different database log or writer epoch"));
        }
        Ok(())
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
            live.writer.pipeline.apply_staged_group(state, frames)
        } else {
            Ok(None)
        }
    }

    async fn apply_frames(
        &self, database: &mut WriterCore, state: &mut rtdb_tx::replay::Committed,
        occupant: Option<&super::super::seat::Occupant>, mut frames: Vec<Frame<Append>>, anchors: &[Anchor],
    ) -> Result<AppliedFrames> {
        let witnessed_only = only_witnesses(anchors);
        let promoted = self.try_promotion(database, state, occupant, witnessed_only, &mut frames)?;
        let (fast, mut receipts) = match promoted {
            Some(receipts) => (true, receipts),
            None => (false, Vec::with_capacity(frames.len())),
        };
        // The exact staged application excludes every reload carrier, including trust-only batches.
        // Classifying trust on the fallback path opens the batch.
        let reload = !fast && reloads_fold(&frames);
        // Each admission drops here, once its batch is in the live index.
        for frame in frames {
            self.apply_frame(database, state, frame, fast, &mut receipts).await?;
        }
        // A prefix that a read brought past these frames also names the append that the log acknowledged for them.
        state.stand_on_acknowledged(std::slice::from_ref(&self.verified))?;
        state.consumed().map(drop)
            .ok_or_else(|| order_error("The applied group ends at no append that its writer was acknowledged"))?;
        Ok(AppliedFrames { receipts, reload, fast, witnessed_only })
    }

    async fn apply_frame(
        &self, database: &mut WriterCore, state: &mut rtdb_tx::replay::Committed, frame: Frame<Append>,
        fast: bool, receipts: &mut Vec<Receipt>,
    ) -> Result<()> {
        use append_step::FrameWork;
        let Frame { write, charge, digest: exact } = frame;
        let at = write.at;
        match append_step::frame_work(fast, at.0, state.head.0) {
            FrameWork::Consumed => return state.require_folded(at, &exact),
            FrameWork::Promoted => {}
            FrameWork::Apply => receipts.extend(Self::fold_write(database, state, write, charge).await?),
        }
        if append_step::tail_frame(at.0, self.group.through().0) {
            state.read_back(self.tail, exact)?;
        } else {
            state.index_frame(at, exact)?;
        }
        Ok(())
    }

    /// Folds the record of `write` into `state`, as a replay of the log would.
    async fn fold_write(
        database: &mut WriterCore, state: &mut rtdb_tx::replay::Committed, write: Append, charge: u64,
    ) -> Result<Option<Receipt>> {
        let Append { at, entry, .. } = write;
        let receipt = Box::pin(state.apply_log(database.db_log.log().as_ref(), database.db_log.codec(), at, entry, charge)).await?;
        #[cfg(test)]
        if let Some(fault) = database.apply_fault.take() { return Err(fault); }
        Ok(receipt)
    }

    fn confirm(&self, database: &WriterCore, authorized: publish_order::AuthorizedNow) -> Result<publish_order::ConfirmedNow> {
        authorized.confirmed(self.still_owned(database)?).ok_or_else(no_writer)
    }
}

impl Writes<'_> {
    pub(in crate::pipeline) async fn publish_staged(
        &mut self,
        writer_epoch: AppendAuthority,
        accepted: Accepted,
    ) -> Result<Published> {
        self.publish_accepted(writer_epoch, accepted).await
    }

    /// Applies one confirmed [`LoggedGroup`] into the committed prefix and returns its receipts with their release, alongside
    /// the waiting callers so errors never drop callers unsettled.
    pub(super) async fn publish_staged_burst(
        &mut self,
        logged: LoggedGroup,
    ) -> std::result::Result<(Vec<Work>, Published), (Vec<Work>, Anomaly)> {
        let (writer_epoch, accepted, waiters) = logged.into_parts();
        // LoggedGroup proves cardinality and contiguity. Only the transaction still
        // has the receipt namespace, so bind it before Apply consumes the writes.
        if !accepted.batch.for_waiters(&waiters, |write, waiter| {
            write.matches_request(self.database.database_id(), &waiter.request, waiter.origin.receipt_namespace())
        }) {
            return Err((waiters, missing_receipt()));
        }
        match self.publish_accepted(writer_epoch, accepted).await {
            Ok(published) => Ok((waiters, published)),
            Err(error) => Err((waiters, error)),
        }
    }

    async fn publish_accepted(&mut self, writer_epoch: AppendAuthority, accepted: Accepted) -> Result<Published> {
        let clock = tracing::event_enabled!(target: "rtdb::writer::burst", tracing::Level::DEBUG)
            .then(|| Arc::clone(&self.database.options.monotonic));
        let now = || clock.as_ref().map(|clock| clock.now());
        let started = now();
        self.database.require_live_append(writer_epoch)?;
        let Accepted { batch, verified, packet, .. } = accepted;
        let group = batch.settled();
        let (cut, frames, tail) = batch.into_parts();
        let claim = PublicationClaim { group, verified, tail, writer_epoch };
        claim.require_group(self.database, &cut)?;
        let through = cut.through;
        let effects = PublicationEffects::collect_effects(&frames);
        let anchors = self.group_anchors(through, &frames).await?;
        let group_size = frames.len();
        let applying = now();
        let (applied, authorized, installing) = self.install_group(&claim, frames, &anchors, packet, &now).await?;
        effects.announce(self.database);
        let confirmed = claim.confirm(self.database, authorized)?;
        let acknowledging = now();
        let fast = applied.fast;
        let publication = self.group_publication(through, group_size, applied, anchors)?;
        let receipts = self.acknowledge_publication(&claim, confirmed, publication)?;
        self.trace_publication(writer_epoch, through, group_size, fast, (started, applying, installing, acknowledging, now()));
        Ok(receipts)
    }

    /// Logs how long each part of a publication took. `times` are its starts and its end, where they were read.
    fn trace_publication(
        &self, writer_epoch: AppendAuthority, through: Lsn, group_size: usize, fast: bool,
        times: (Option<Tick>, Option<Tick>, Option<Tick>, Option<Tick>, Option<Tick>),
    ) {
        if let (Some(start), Some(apply), Some(install), Some(ack), Some(end)) = times {
            if fast {
                tracing::debug!(target: "rtdb::writer::burst", database = %self.database.options.database,
                    writer_epoch = writer_epoch.epoch.0, through = through.0, publish_fast_groups = 1u64);
            }
            let micros = |elapsed: std::time::Duration| elapsed.as_secs_f64() * 1_000_000.0;
            tracing::debug!(target: "rtdb::writer::burst", database = %self.database.options.database,
                writer_epoch = writer_epoch.epoch.0, through = through.0, group_size,
                publish_setup_us = micros(apply - start), publish_apply_us = micros(install - apply),
                publish_install_us = micros(ack - install),
                publish_ack_us = micros(end - ack));
        }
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
        packet: CommittedPacket,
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
        self.database.install_committed(state);
        let installed = owned.installed();
        self.database.seat.phase.reoccupy(occupant);
        self.database.kept_packets.keep(packet, &self.database.options.memory);
        let current = self.database.seat.phase.writer().map(|writer| writer.writer_epoch.epoch);
        let authorized = installed.authorized(claim.epoch_of(current)).ok_or_else(no_writer)?;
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
        &mut self, claim: &PublicationClaim, confirmed: publish_order::ConfirmedNow, publication: Publication,
    ) -> Result<Published> {
        let stream = self.database.require_prefix()?.stream;
        let runtime = self.database.options.monotonic.as_ref();
        // The seat's `Ack` step: the epoch is the one the occupant's credential names (`Phase::serving_epoch`).
        let serving = claim.epoch_of(self.database.seat.phase.serving_epoch().map(WriterEpoch));
        let writer = self.database.seat.phase.serving_mut().ok_or_else(no_writer)?;
        // Verus `laws::final_acknowledgement`: the writer's acknowledged end only advances, and only while it serves.
        let through = confirmed.acknowledge(serving, writer.acknowledged).ok_or_else(no_writer)?;
        if let Some(gate) = &writer.hold_gate { gate.acknowledge(rtdb_storage_encoding::coord::Lsn(through.0)); }
        let receipts = match publication.install(&mut writer.pipeline, stream, through, runtime) {
            Ok(receipts) => receipts,
            Err(error) => {
                self.withdraw_writer();
                return Err(error);
            }
        };
        writer.acknowledged = through;
        if !receipts.is_empty() { writer.idle_since = runtime.now(); }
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
            let told = writes.answer_commit(writer_epoch, ask).await.unwrap_or_else(Told::Failed);
            Ok::<_, Infallible>((told, writes))
        }).await;
        end.map_err(|refusal| writes.recover_uncommitted(refusal))
        }).await
    }

    async fn answer_commit(&mut self, writer_epoch: AppendAuthority, ask: Ask<Append>) -> Result<Told<Append, Published, Anomaly>> {
        match ask {
            Ask::Arm => self.database.erasure().arm_unfinished_erase().await.map(|()| Told::Armed),
            Ask::Stage(mut write) =>
                self.database.settle_erased_staging(writer_epoch, &mut write).await.map(|()| Told::Staged(write)),
            Ask::Append(write) => self.land(writer_epoch, vec![write]).await.map(|(published, _)| Told::Appended(published)),
        }
    }

    /// Recovers the writer from a commit that ended without an append that did so itself.
    fn recover_uncommitted(&mut self, refusal: Refusal<Anomaly>) -> Anomaly {
        match refusal {
            Refusal::Append(error) => error,
            Refusal::Unsent(error) => self.begin_write_recovery(AttemptError::BeforeAppend(error)),
            Refusal::Stray => self.begin_write_recovery(AttemptError::Unresolved(
                order_error("A step of a record's commit answered another one"))),
        }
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
            Err(error) => return Err(self.begin_write_recovery(error)),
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

    use bytes::Bytes;
    use crate::pipeline::test_support::{Cell as TestCell, DATABASE, gated::Gate, region::Region};
    use rtdb_domain::time::TimeWindow;

    #[test]
    fn publication_accumulates_only_puts_to_the_two_intrinsic_marker_tables() {
        use rtdb_bounds::bound;
        use rtdb_tx::record_effect::Effect;
        use rtdb_value::time::Interval;

        let put = |table| Effect::Put { table, valid: Interval::ALL, cells: Default::default() };
        let end = bound::bound_ends_table().table.table_ref();
        let seed = bound::bound_seeds_table().table.table_ref();
        let mut group = PublicationEffects::collect_effects(&[]);
        group.note_bound_markers(&[
            put(TableRef::new("public", &end.table)),
            put(TableRef::new("public", &seed.table)),
            put(bound::bounds_table().table.table_ref()),
            Effect::Erase { table: end.clone(), id: rtdb_storage_encoding::id::EntityId::Integer(1) },
        ]);
        assert!(!group.ends_bound && !group.begins_seed);
        group.note_bound_markers(&[put(seed.clone())]);
        assert!(!group.ends_bound && group.begins_seed);
        group.note_bound_markers(&[put(end.clone()), Effect::RowsOwed { subjects: 1 }]);
        assert!(group.ends_bound && group.begins_seed);

        let mut group = PublicationEffects::collect_effects(&[]);
        group.note_bound_markers(&[put(end)]);
        assert!(group.ends_bound && !group.begins_seed);
        group.note_bound_markers(&[put(seed)]);
        assert!(group.ends_bound && group.begins_seed);
    }

    /// A serving writer of a new database, whose seat asks `region` and tells `gate`.
    async fn fenced_writer(cell: &TestCell, region: &Arc<Region>, gate: &Arc<Gate>) -> WriterCore {
        cell.create(DATABASE).await;
        cell.logs.regional_writer(DATABASE, 1, region, Some(gate)).await.unwrap()
    }

    /// Has the seat of `authority` witness that it is at least `lower`.
    fn witness(authority: &Authority, through: Lsn, lower: u64) {
        authority.seat.witnessed.observe(through, TimeWindow::from_bound(lower, 0).unwrap());
    }

    #[tokio::test]
    async fn append_and_replay_share_one_codec_until_a_log_takes_a_fork_birth() {
        use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement, ForkOrigin, ForkedBirth};
        use rtdb_storage_encoding::coord::Cut;

        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let follower = writer.new_follower().await.unwrap();
        let captured = authority.db_log.shared_codec();
        assert!(Arc::ptr_eq(&captured, follower.codec()));
        assert!(std::ptr::eq(captured.as_ref(), writer.home_log().codec()));

        let mut branch = writer.home_log().unseated();
        let terms = BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]));
        let birth = ForkedBirth::new(branch.database_id(), ForkOrigin::Branch { from: Cut::new([7; 16], 1) }, terms).unwrap();
        branch.set_fork_birth(birth);
        assert_eq!(branch.codec().fork_birth(), Some(birth));
        assert_eq!(captured.fork_birth(), None);
        assert!(Arc::ptr_eq(&captured, &writer.home_log().shared_codec()));
    }

    #[tokio::test]
    async fn sealed_span_rejects_missing_duplicate_and_swapped_interiors_with_the_same_tip() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let codec = authority.db_log.shared_codec();
        let segment = authority.seat.generation().segment();
        let mut inputs = Vec::new();
        for _ in 0..4 {
            let write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
            let capture = rtdb_tx::log_entry::capture_continuing(&codec, write.at, authority.stream, segment, &[], &write.entry).unwrap();
            inputs.push((write, capture));
        }
        let first = inputs[0].0.at;
        let last = inputs[3].0.at;
        let mut sealed = encode_group(authority.runtime.as_ref(), SealInputs::Inline(inputs), last).await.unwrap();
        let tail = sealed_tail(first, 4, &sealed).unwrap();
        let original = sealed[1].frame.clone();
        let mut bytes = original.body.to_vec();
        bytes[0] ^= 1;
        sealed[1].frame.body = Bytes::from(bytes);
        assert_eq!(sealed_tail(first, 4, &sealed).unwrap(), tail);
        sealed[1].frame = original;
        assert!(sealed_tail(first, 4, &[]).is_err());
        sealed.swap(1, 2);
        assert!(sealed_tail(first, 4, &sealed).is_err());
        sealed[1].write.at = sealed[2].write.at;
        assert!(sealed_tail(first, 4, &sealed).is_err());
        sealed.remove(1);
        assert!(sealed_tail(first, 4, &sealed).is_err());
    }

    #[test]
    fn sealing_tasks_take_the_capture_buffers_with_the_same_contiguous_spans() {
        assert!(matches!(SealInputs::<u64>::new(0, true), SealInputs::Inline(_)));
        assert!(matches!(SealInputs::<u64>::new(3, true), SealInputs::Inline(_)));
        assert!(matches!(SealInputs::<u64>::new(33, false), SealInputs::Inline(_)));
        for available in 1..=8 {
            for count in 4..=129 {
                let mut queried = false;
                let mut chunks = SealChunks::new(count, || { queried = true; available });
                assert_eq!(queried, count >= 8);
                let mut pointers = vec![chunks.current.as_ptr()];
                let inputs = (0..count).collect::<Vec<_>>();
                for &input in &inputs {
                    chunks.push(input);
                    if pointers.len() == chunks.full.len() {
                        pointers.push(chunks.current.as_ptr());
                    }
                }
                assert_eq!(chunks.unallocated, 0);
                let width = count.div_ceil(append_w29_step::seal_tasks(count, available));
                let sent = chunks.into_chunks().collect::<Vec<_>>();
                assert!(sent.iter().map(Vec::as_ptr).eq(pointers));
                assert!(sent.iter().map(Vec::as_slice).eq(inputs.chunks(width)));
            }
        }
    }

    #[tokio::test]
    async fn a_misplaced_capture_in_any_sealing_chunk_refuses_the_whole_group() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let codec = authority.db_log.shared_codec();
        let segment = authority.seat.generation().segment();
        for (size, misplaced) in [(4, 2), (9, 0), (9, 8)] {
            let mut inputs = SealChunks::new(size, || 2);
            for index in 0..size {
                let mut write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
                let capture = rtdb_tx::log_entry::capture_continuing(&codec, write.at, authority.stream, segment, &[], &write.entry).unwrap();
                if index == misplaced { write.at = write.at.next().unwrap(); }
                inputs.push((write, capture));
            }
            let last = inputs.current.last().unwrap().1.at();
            let Err(error) = encode_group_parallel(authority.runtime.as_ref(), inputs, last).await else { panic!("misplaced capture") };
            assert_eq!(error.code, rtdb_fold_persisted::errors::TRANSACTION_ORDER);
        }
    }

    #[tokio::test]
    async fn a_group_is_sealed_in_order_whether_tasks_seal_it_or_the_writer_does() {
        let host = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        for (parallel, group_size) in [(false, 1), (false, 3), (false, 6), (true, 4), (true, 7), (true, 8), (true, 9), (true, 33)] {
            let cell = TestCell::new();
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            let epoch = writer.authority().unwrap();
            let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
            if parallel {
                let _entered = host.enter();
                authority.runtime = rtdb_effects::system::monotonic();
                assert!(authority.runtime.parallel());
            }
            let through = authority.next;
            let first = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
            assert!(authority.append(vec![first]).await.is_ok());

            let writes = (0..group_size).map(|_| writer.writes().reserve_control(epoch, Record::Beacon).unwrap()).collect();
            let Ok(batch) = authority.prepare(writes).await else { panic!("prepare a group of {group_size}") };
            assert_eq!((batch.records.len(), batch.frames.len()), (group_size, group_size));
            for (index, (record, frame)) in batch.records.iter().zip(&batch.frames).enumerate() {
                assert_eq!(record.at, Lsn(through.0 + 1 + index as u64));
                assert_eq!((record.at, record.digest), (frame.write.at, frame.digest));
            }
            let tail: [u8; 32] = Sha256::digest(&batch.records.last().unwrap().frame.body).into();
            assert_eq!(batch.tail, tail);
        }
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
        let total = 1 << 20;
        writer.options.log_quota_bytes = Some(total);
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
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
                let failed = writer.writes().begin_write_recovery(AttemptError::BeforeAppend(refusal));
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
            scope: rtdb_store::register::ScopeRef { database_id: rtdb_store::register::Db(DATABASE), writer_epoch: epoch.epoch.0 },
            fence: None, retired_through: 0,
        };
        assert!(matches!(authority.prepare(vec![write]).await,
            Err(AttemptError::BeforeAppend(error)) if error.code.name == rtdb_value::error::SUSPENDED));
        assert_eq!(authority.next, first);
    }

    #[tokio::test]
    async fn a_cell_that_cannot_show_that_it_may_write_sends_nothing_and_keeps_the_sealed_group() {
        let (cell, region, gate) = (TestCell::new(), Region::new(), Gate::new());
        let mut writer = fenced_writer(&cell, &region, &gate).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let writes = (0..4).map(|_| writer.writes().reserve_control(epoch, Record::Beacon).unwrap()).collect();
        let Ok(batch) = authority.prepare(writes).await else { panic!("prepare") };
        let records: Vec<_> = batch.records.iter().map(|record| (record.at, record.digest, record.frame.clone())).collect();
        assert_eq!(batch.charge(), records.iter().map(|(.., frame)| frame.body.len() as u64).sum::<u64>());
        let committed = cell.committed(DATABASE).await;

        region.refuse(Some(WriteRefusal::Unwitnessed));
        let Sending::Refused(AttemptError::BeforeAppend(error), Some(batch)) = authority.send(batch).await else { panic!("refused before the send") };
        assert_eq!(error.code, rtdb_log::errors::REGION_UNWITNESSED);
        assert!(!authority.seat.in_doubt());
        assert_eq!(cell.committed(DATABASE).await, committed);

        region.refuse(None);
        let Sending::Sent(sent) = authority.send(*batch).await else { panic!("the cell may write again") };
        let Ok(appended) = sent.await else { panic!("append") };
        assert_eq!(appended.accepted.verified.cursor().through(), records.last().unwrap().0);
        for (at, digest, frame) in records {
            let stored = cell.logs.frame(DATABASE, at).await.unwrap().unwrap();
            assert_eq!(stored, frame, "what was refused went out unchanged");
            assert!(appended.accepted.batch.frames().iter().any(|frame| (frame.write.at, frame.digest) == (at, digest)));
        }
    }

    #[tokio::test]
    async fn a_replaced_cell_sends_nothing() {
        let (cell, region, gate) = (TestCell::new(), Region::new(), Gate::new());
        let mut writer = fenced_writer(&cell, &region, &gate).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let Ok(batch) = authority.prepare(vec![write]).await else { panic!("prepare") };
        let committed = cell.committed(DATABASE).await;
        region.refuse(Some(WriteRefusal::Fenced));
        assert!(matches!(authority.send(batch).await, Sending::Refused(AttemptError::Log(StorageRefusal::Fenced), Some(_))));
        assert_eq!(cell.committed(DATABASE).await, committed);
    }

    /// The region can be replaced while a group is on its way. The log of the old region then holds it, and nobody is told.
    #[tokio::test]
    async fn a_group_that_commits_after_the_cell_lost_its_word_is_not_acknowledged() {
        for why in [WriteRefusal::Unwitnessed, WriteRefusal::Fenced] {
            let (cell, region, gate) = (TestCell::new(), Region::new(), Gate::new());
            let mut writer = fenced_writer(&cell, &region, &gate).await;
            let epoch = writer.authority().unwrap();
            let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
            let write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
            let at = write.at;
            let Ok(batch) = authority.prepare(vec![write]).await else { panic!("prepare") };
            gate.arm();
            let Sending::Sent(sent) = authority.send(batch).await else { panic!("the cell may still write") };
            region.refuse(Some(why));
            gate.open();
            assert!(matches!(sent.await, Err(AppendFailed::Unknown(AttemptError::MayHold(_)))), "{why:?}");
            assert_eq!(cell.committed(DATABASE).await, at);
            assert!(authority.seat.unsettled());
            assert_eq!(authority.seat.closed(), why == WriteRefusal::Fenced);

            region.refuse(None);
            match why {
                WriteRefusal::Unwitnessed => assert_eq!(authority.seat.settle().await.unwrap(), Some(at), "the record is there after all"),
                WriteRefusal::Fenced => assert!(matches!(authority.seat.settle().await, Err(crate::home_log::Unsettled::Never(_)))),
            }
        }
    }

    /// The outcome belongs to the seat, so a caller that leaves takes none of it along.
    #[tokio::test]
    async fn an_append_that_nobody_waits_for_stays_in_doubt_until_it_answers() {
        let (cell, region, gate) = (TestCell::new(), Region::new(), Gate::new());
        let mut writer = fenced_writer(&cell, &region, &gate).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let at = write.at;
        let Ok(batch) = authority.prepare(vec![write]).await else { panic!("prepare") };
        gate.arm();
        let Sending::Sent(sent) = authority.send(batch).await else { panic!("send") };
        drop(sent);
        assert!(authority.seat.in_doubt());
        gate.open();
        authority.seat.quiet().await;
        assert!(!authority.seat.in_doubt());
        assert_eq!(authority.seat.last_append().unwrap().cursor().through(), at);
        assert_eq!(cell.committed(DATABASE).await, at);
    }

    /// The claim of a group whose own writer still serves.
    fn claim_of(accepted: &Accepted, writer_epoch: AppendAuthority) -> PublicationClaim {
        PublicationClaim { group: accepted.batch.settled(), verified: accepted.verified.clone(), tail: [0; 32], writer_epoch }
    }

    /// The publication token of a group whose own writer still serves.
    fn confirmed(group: &crate::acknowledged::Settled) -> publish_order::ConfirmedNow {
        let owned = || publish_order::owned(group, publish_order::HeldNow::fixture(group)).expect("an owned group");
        owned().installed().authorized(Some(group.epoch())).expect("the group's writer").confirmed(owned()).expect("the same group")
    }

    /// An erase that releases a staged part is settled after its rows were staged, so its staged receipt row still holds the
    /// evidence it was judged with. When the folded head stands at another cut, the writer has no other row for it. It
    /// used to serve that row, and a retry read a receipt the log does not hold. The writer now withdraws, the client is told
    /// that the outcome is unknown, and a retry reads the receipt of the log's own record.
    #[tokio::test]
    async fn a_settled_erase_is_never_served_from_its_outdated_receipt_row() {
        use crate::pipeline::writer::{decisions::{DecisionInput, GroupDecision}, transact_kind_tests::{erase, staged_row}};
        use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
        use rtdb_submit::submit::Submit;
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

        let request = Arc::new(GuardedWrite::adapter([1; 32], Submit {
            blinding: None, database_id: binding.db_log.bytes(), retry_key: RetryIdentity::perpetual([6; 16]).unwrap(),
            guards: vec![], ops: vec![erase()], within: None,
        }));
        let epoch = writer.authority().unwrap();
        let claims = VerifiedClaims::default();
        let decisions = writer.writes().decide_group(vec![DecisionInput {
            request: &request, prefetched: &mut None, order: TransactionOrder::Local,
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
        let claim = claim_of(&accepted, epoch);
        assert_ne!(folded.cut().basis, settled.basis);
        let change = Publication::Anchored { anchors: Vec::new(), folded };
        let Err(error) = writer.writes().acknowledge_publication(&claim, confirmed(&claim.group), change) else {
            panic!("the outdated receipt row must not be served")
        };
        assert_eq!(error.code, rtdb_fold_persisted::errors::TRANSACTION_ORDER);
        assert!(writer.seat.phase.writer().is_none());

        // The step that every waiter of a failed publication is answered from.
        let told = writer.writes().begin_write_recovery(AttemptError::Unresolved(error));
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
        let head = writer.state().head;
        let folded = writer.state().transactions.head().clone();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let version = write.version.0;
        let Ok(Appended { accepted, .. }) = authority.append(vec![write]).await else { panic!("append beacon") };
        let section = rtdb_history::Section::from_parts(
            "rtdb.test.NotAControl".to_owned(), rtdb_storage_encoding::schema::SchemaId([0; 32]), Vec::new(),
        );
        let anchors = vec![Anchor::Witnessed(Timestamp(i64::MAX)), Anchor::Control { section, version }];
        let change = Publication::Anchored { anchors, folded };
        let prior = writer.state().transactions.head().meta.witnessed_lo();
        assert!(writer.seat.phase.serving().is_some());
        let claim = claim_of(&accepted, epoch);
        assert!(writer.writes().acknowledge_publication(&claim, confirmed(&claim.group), change).is_err());
        assert!(writer.seat.phase.writer().is_none());
        assert_eq!(writer.state().head, head);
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
        let Ok(Appended { accepted, .. }) = authority.append(vec![write]).await else { panic!("append beacon") };
        writer.db_log.seat().unwrap().close();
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
    async fn a_deadline_is_refused_once_the_witnessed_time_reached_it() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        assert_eq!(authority.witnessed_lower(), Timestamp::MIN, "nothing is refused before a time was witnessed");
        witness(&authority, writer.state().head, 10_000_000);
        assert_eq!(authority.witnessed_lower(), Timestamp(10_000_000));

        let mut ahead = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        ahead.admit_before = Some(Timestamp(10_000_001));
        let Ok(Appended { accepted, .. }) = authority.append(vec![ahead]).await else { panic!("the deadline is not reached") };
        writer.writes().publish_staged(epoch, accepted).await.unwrap();
        authority.refresh_published(writer.write_view()).unwrap();

        // Nothing was sent, so the writer keeps serving.
        let mut past_safe = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        past_safe.admit_before = Some(authority.witnessed_lower());
        let Err(late) = authority.prepare(vec![past_safe]).await else { panic!("a passed deadline refuses") };
        assert!(matches!(&late, AttemptError::BeforeAppend(error) if error.code.name == crate::errors::SHARD_LATE_NAME));
        assert_eq!(writer.writes().begin_write_recovery(late).code.name, crate::errors::SHARD_LATE_NAME);
        assert!(!writer.seat.phase.recovering());
    }

    fn claimed_until(writer: &mut WriterCore, epoch: AppendAuthority, end: i64) -> Append {
        let mut write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        write.admit_before = Some(Timestamp(end));
        write.claim_end = Some(Timestamp(end));
        write
    }

    #[tokio::test]
    async fn a_group_whose_claim_can_have_ended_since_it_was_prepared_is_not_sent() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let end = 20_000_000;
        let write = claimed_until(&mut writer, epoch, end);
        let committed = cell.committed(DATABASE).await;
        let Ok(batch) = authority.prepare(vec![write]).await else { panic!("the claim still holds") };

        cell.at(end);
        let Sending::Refused(AttemptError::BeforeAppend(error), _) = authority.send(batch).await else {
            panic!("it can be the end of the claim already")
        };
        assert_eq!(error.code, crate::errors::SHARD_LATE);
        assert_eq!(cell.committed(DATABASE).await, committed);
    }

    #[tokio::test]
    async fn a_group_is_sent_and_acknowledged_while_its_claim_holds() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let write = claimed_until(&mut writer, epoch, 600_000_000);
        let Ok(batch) = authority.prepare(vec![write]).await else { panic!("prepare") };
        let Sending::Sent(sent) = authority.send(batch).await else { panic!("claim") };
        assert!(sent.await.is_ok());
    }

    /// The system's clock, on a host that was suspended for some seconds.
    struct Suspended {
        system: Arc<dyn bijection_effects::Monotonic>,
        seconds: std::sync::atomic::AtomicU64,
    }

    impl bijection_effects::Monotonic for Suspended {
        fn now(&self) -> bijection_effects::Tick { self.system.now() }
        fn sleep_until(&self, deadline: bijection_effects::Tick) -> bijection_effects::Pause<'_> { self.system.sleep_until(deadline) }
        fn yield_now(&self) -> bijection_effects::Pause<'_> { self.system.yield_now() }
        fn cooperate(&self) -> bijection_effects::Pause<'_> { self.system.cooperate() }

        fn through_suspend(&self) -> Option<std::time::Duration> {
            let suspended = std::time::Duration::from_secs(self.seconds.load(std::sync::atomic::Ordering::SeqCst));
            Some(self.system.through_suspend()? + suspended)
        }
    }

    #[tokio::test]
    async fn a_group_answered_after_its_claim_can_have_ended_is_not_acknowledged() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        let clock = Arc::new(Suspended { system: rtdb_effects::system::monotonic(), seconds: Default::default() });
        authority.runtime = clock.clone();
        let write = claimed_until(&mut writer, epoch, 600_000_000);
        let Ok(batch) = authority.prepare(vec![write]).await else { panic!("prepare") };
        let Sending::Sent(sent) = authority.send(batch).await else { panic!("claim") };
        clock.seconds.store(600, std::sync::atomic::Ordering::SeqCst);
        assert!(matches!(sent.await, Err(AppendFailed::Unknown(AttemptError::Local(error))) if error.code == crate::errors::SHARD_LATE));
    }

    /// The writer predicts with the bound that the next entry folds, and the replay folds that same bound. So both hold a pin that
    /// expires just past it, and both drop one that expires at it.
    #[tokio::test]
    async fn the_writer_predicts_the_pins_that_a_replay_of_its_next_entry_holds() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let mut authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        for (name, expires) in [("past", 12_000_000), ("reached", 11_000_000)] {
            let pin = rtdb_fold_persisted::sections::HistoryPin {
                name: name.into(), time: 0, expires, after: None, original_at: None,
                cursor_started: None, class: rtdb_history::history_pin::PinClass::Read, settling: None, account: None,
            };
            let mut write = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
            write.entry.sections = rtdb_history::Entry::single(&pin).unwrap();
            let Ok(Appended { accepted, .. }) = authority.append(vec![write]).await else { panic!("append pin") };
            writer.writes().publish_staged(epoch, accepted).await.unwrap();
            authority.refresh_published(writer.write_view()).unwrap();
        }

        witness(&authority, writer.state().head, 11_000_000);
        let pending = authority.seat.witnessed.pending_lower().expect("no entry carries the reading yet");
        let predicted = writer.head().meta.witnessed(Timestamp(pending.as_micros()));
        assert!(predicted.pin("past").is_some() && predicted.pin("reached").is_none());

        let carrier = writer.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let Ok(Appended { accepted, .. }) = authority.append(vec![carrier]).await else { panic!("append carrier") };
        writer.writes().publish_staged(epoch, accepted).await.unwrap();
        assert_eq!(writer.head().meta.witnessed_lo(), Some(Timestamp(11_000_000)));
        assert!(writer.head().meta.pin("past").is_some() && writer.head().meta.pin("reached").is_none());
        assert!(authority.seat.witnessed.pending_lower().is_none(), "the log records the reading");
    }

    /// Two readings come before the next frame, one past the fence of an armed pin and one past its expiry. The frame carries
    /// the later one, and the writer and a replay of its log settle the pin alike.
    #[tokio::test]
    async fn a_frame_after_two_readings_leaves_the_writer_and_a_replay_alike() {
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
        let authority = writer.write_view().append_authority(epoch.epoch).unwrap();
        for now in [fence + 2_000_000, expires + 2_000_000] {
            cell.at(now);
            witness(&authority, writer.state().head, now.try_into().unwrap());
        }
        writer.apply_transaction(&put(2, 2, "carrier")).await.unwrap();
        assert!(writer.head().meta.pin("placed").is_none());
        assert_replay_agrees(&writer).await;
    }
}
