//! Prepares and acknowledges log appends under a single writer authority.

use super::*;
use rtdb_lineage::{lineage::hold_fence::GateCheck, lineage::hold_fence::HoldGate};

pub(in crate::pipeline) struct Append {
    pub(super) genesis: Option<rtdb_tx::log_entry::GenesisAppend>,
    pub(super) idle_time: Option<rtdb_log::segment_log::IdleTimeSample>,
    /// The version the grant gave the frame, which its entry carries to the append (SHARD-v1 A17).
    pub(in crate::pipeline) version: Version,
    /// The log position the frame is appended at: today the stream's position of `version`, checked again at append.
    pub(in crate::pipeline) at: Lsn,
    pub(in crate::pipeline) entry: Entry<Record>,
    /// Rows removed by this control decision's head transition.
    pub(super) head_removals: rtdb_row_deadlines::RowRemovals,
    pub(super) automatic_expiries: BTreeMap<rtdb_row_deadlines::ExpiryDeadline, bool>,
    pub(super) reaction_edits: bool,
    pub(super) reaction_receipts: Option<Arc<rtdb_fold_persisted::history::IndexHead>>,
    /// An earlier automatic deadline armed by the exact acknowledged record.
    pub(super) armed_expiry_micros: Option<i64>,
    pub(in crate::pipeline) admit_before: Option<Timestamp>,
    /// Every chain ledger's mark the decision read, an ancestor absent reading as never published (§2.10-H.19 G8).
    pub(super) family_mask_read: rtdb_fold_core::erasure::LedgerMark,
    /// The unpublished bytes this batch reserved at admission, released once it applies.
    pub(in crate::pipeline) _admission: Option<Admission>,
}

pub(in crate::pipeline) struct Authority {
    pub(super) db_log: SegmentLog,
    pub(super) hold_gate: Option<Arc<HoldGate>>,
    pub(super) row_deadline_store: Option<RegisterStore>,
    pub(super) reaction_head: Option<rtdb_tx::transact::HeadState>,
    pub(super) owner_reactions: Option<row_deadlines::OwnerReactions>,
    pub(super) restore: u64,
    pub(super) census_fence_reader: Option<Arc<dyn crate::CensusFenceReader>>,
    pub(super) memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub(super) due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    pub(in crate::pipeline) writer_epoch: AppendAuthority,
    pub(super) next: Lsn,
    /// The writer's stream map, which places each frame it appends on the version line.
    pub(super) stream: FrameCoordinates,
    pub(super) budget: LogBudget,
}

pub(in crate::pipeline) struct Appended {
    /// The `hi` the keepers witnessed at this append: a before-T write's verdict. `MAX` where nothing witnessed it,
    /// which refuses every before-T write.
    pub(super) upper: Timestamp,
    pub(super) accepted: Acknowledged<Append>,
    pub(super) frame_digests: Vec<[u8; 32]>,
    pub(super) restore_opening: Option<rtdb_history::frame_header::RestoredRecordOpening>,
}

impl Authority {
    /// The newest keeper-witnessed lower bound on now: a before-T write is known late once it reaches T, with no clock
    /// of this node's read. `MIN` before anything was witnessed, which refuses nothing early.
    pub(in crate::pipeline) fn witnessed_lower(&self) -> Timestamp {
        self.db_log.seat().and_then(|seat| seat.witnessed.latest()).map_or(Timestamp::MIN, |witness| Timestamp(witness.lo))
    }

    /// One batch with nothing of this authority's in flight: [`Self::prepare`], [`Self::send`] (waiting for room while
    /// the seat is full), then its outcome: the clock bound after the append and the digest of the last record's bytes.
    pub(in crate::pipeline) async fn append(
        &mut self,
        writes: Vec<Append>,
        reserve: u64,
    ) -> std::result::Result<Appended, AttemptError> {
        let mut batch = self.prepare(writes, reserve).await?;
        loop {
            match self.send(batch, AppendKind::Other).await {
                Sending::Sent(sent) => return sent.await.map_err(AppendFailed::into_error),
                Sending::Busy(prepared) => {
                    batch = prepared;
                    self.db_log.ready().await;
                }
                Sending::Refused(error, _) => return Err(error),
            }
        }
    }

    /// Resolves once a send would claim (`SegmentLog::ready`): only with nothing of this authority's in flight.
    pub(in crate::pipeline) async fn ready(&self) {
        self.db_log.ready().await;
    }

    /// Encodes the next group without claiming positions and checks its clock, byte budget and census fence.
    /// Deadline transitions remain ordered alongside the sealed frames until the exact keeper group is sent.
    pub(in crate::pipeline) async fn prepare(
        &mut self,
        writes: Vec<Append>,
        reserve: u64,
    ) -> std::result::Result<Prepared, AttemptError> {
        let expected = writes.last().ok_or_else(|| AttemptError::Local(order_error("The append group is empty")))?.at;
        let mut records = Vec::with_capacity(writes.len());
        let mut frame_digests = Vec::with_capacity(writes.len());
        let mut restore_opening = None;
        let mut tail = [0; 32];
        let mut writes = writes;
        let group_size = writes.len();
        let singleton = group_size == 1;
        for (offset, write) in writes.iter_mut().enumerate() {
            if !acknowledged::admits_entry(self.next.0, offset, write.at.0, self.writer_epoch.epoch.0, write.entry.epoch.0) {
                return Err(AttemptError::Local(order_error(
                    "The append group must follow the acknowledged prefix under the active writer epoch",
                )));
            }
            if !places_version(self.stream, write) {
                return Err(AttemptError::Local(order_error("A frame's append position does not hold the version its grant gave it")));
            }
            if let Some(reporter) = &self.due_reporter {
                crate::due::arm_index_stages(reporter.as_ref(), self.db_log.database, &write.entry.record, &write.entry.sections, self.db_log.record_facts())
                    .await.map_err(AttemptError::Local)?;
            }
            let frame = if let Some(sample) = write.idle_time.take() {
                if !singleton || write.genesis.is_some() {
                    return Err(AttemptError::Local(order_error("An idle Beacon occupies a singleton single-log batch")));
                }
                rtdb_tx::log_entry::encode_idle_beacon(&self.db_log, write.at, self.stream, &mut write.entry, sample).await
            } else if let Some(genesis) = &write.genesis {
                if !singleton {
                    return Err(AttemptError::Local(order_error("Genesis occupies a singleton batch")));
                }
                self.db_log.encode_genesis(write.at, self.stream, &mut write.entry, genesis).await
            } else {
                self.db_log.encode(write.at, self.stream, &mut write.entry).await
            }.map_err(AttemptError::Local)?;
            if let Some(opening) = frame.restore_opening {
                restore_opening = Some(opening);
            }
            frame_digests.push(frame.digest);
            if offset + 1 == group_size {
                tail = Sha256::digest(&frame.accepted).into();
            }
            records.push((write.at, frame.record));
        }
        let lower = self.witnessed_lower();
        let cutoff = writes.iter().filter_map(|write| write.admit_before).min();
        if cutoff.is_some_and(|cutoff| lower >= cutoff) {
            if writes.iter().any(|write| matches!(write.entry.record, Record::Reservation(ReservationRecord {
                event: ReservationEvent::Ended, ..
            }))) {
                return Err(AttemptError::BeforeAppend(rtdb_tx::transact::reservation_refused(rtdb_typed::reservation::Refusal::Expired)));
            }
            return Err(AttemptError::Local(Anomaly::from_code(crate::errors::SHARD_LATE, "The batch missed its admission deadline")));
        }
        let charges: Vec<_> = records.iter().map(|(_, record)| retained_charge(record.bytes.len())).collect();
        use rtdb_fold_persisted::sections::TxBatch;
        use rtdb_value::schema::Schema;

        let mut application_batch = false;
        for write in &writes {
            if write.entry.sections.section(TxBatch::NAME).is_some()
                && !rtdb_tx::transact::is_trust_only_entry(&write.entry.sections).map_err(AttemptError::Local)?
            {
                application_batch = true;
            }
        }
        let append = if application_batch {
            LogAppend::Transaction
        } else {
            let sections = &writes[0].entry.sections;
            if sections.section(<rtdb_fold_persisted::sections::CatalogPublish as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::RootPublish as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::Removed as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::FlushCut as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::SketchesDropped as rtdb_value::schema::Schema>::NAME).is_some()
            {
                LogAppend::Flush
            } else if sections.section(<rtdb_history::lineage::ForkReleased as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::HistoryPinReleased as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::history::lineage_mask::LineageMask as rtdb_value::schema::Schema>::NAME).is_some()
            {
                LogAppend::Settlement
            } else {
                LogAppend::Control
            }
        };
        let bytes = charges.iter().sum::<u64>();
        self.budget.admit(bytes.saturating_add(reserve), append).map_err(AttemptError::Local)?;
        self.budget.charged(bytes);
        if let Some(seat) = self.db_log.seat() {
            let cell = Cell::new(seat.log.db.cell.as_str());
            let db = Db(self.db_log.database);
            if let Some(reader) = &self.census_fence_reader
                && let Some(fence) = reader.read(&cell, db).await.map_err(AttemptError::BeforeAppend)?
            {
                let fence = Timestamp(fence);
                for write in &writes {
                    let earliest = record_min_census_moment(&write.entry.record, &write.entry.sections, self.db_log.record_facts())
                        .map_err(AttemptError::BeforeAppend)?;
                    if earliest.is_some_and(|ts| ts < fence) {
                        return Err(AttemptError::BeforeAppend(census_fence_advanced()));
                    }
                }
            }
        }
        if application_batch {
            self.open_owner_reactions().await.map_err(AttemptError::BeforeAppend)?;
        }
        let row_deadlines = row_deadlines::DeadlineBatch::from_writes(
            &mut writes, self.row_deadline_store.as_ref(), self.restore, self.owner_reactions.as_ref(), self.db_log.record_facts(),
        ).map_err(AttemptError::BeforeAppend)?;
        let cut = acknowledged::Cut { log_number: self.db_log.number(), epoch: self.writer_epoch.epoch.0, through: expected.0 };
        self.next = next(expected).map_err(AttemptError::Local)?;
        Ok(Prepared { records, row_deadlines, cut, writes, charges, tail, frame_digests, restore_opening })
    }

    /// Claims the next unguarded group immediately (Logkeeper API-v1 §5.4).
    /// A due renewal first drains any sends whose acknowledgements this task is holding.
    pub(in crate::pipeline) async fn send(&self, batch: Prepared, kind: AppendKind) -> Sending {
        let ticket = if let Some(gate) = &self.hold_gate {
            let gated = match HoldGate::classify(batch.writes.iter().map(|write| {
                rtdb_tx::log_entry::HoldFrame(self.stream.stream, &write.entry.record, &write.entry.sections, self.db_log.record_facts())
            })) {
                Ok(gated) => gated,
                Err(error) => return Sending::Refused(AttemptError::BeforeAppend(error), batch),
            };
            match gate.check(&gated, |index, ancestor| batch.writes[index].family_mask_read.newest(ancestor.into_bytes()), Lsn(batch.cut.through)).await {
                Ok(GateCheck::Exempt) => None,
                Ok(GateCheck::Admitted(ticket)) => Some(ticket),
                Err(error) => return Sending::Refused(AttemptError::BeforeAppend(error), batch),
            }
        } else {
            None
        };
        if batch.row_deadlines.is_some() {
            let Some(writer) = self.deadline_writer() else {
                if let Some(ticket) = ticket { ticket.unsent(); }
                return Sending::Refused(AttemptError::BeforeAppend(no_writer()), batch);
            };
            let landed = async move {
                let deadlines = batch.row_deadlines.as_ref().expect("checked deadline group");
                match writer.append(deadlines, &batch.records, kind).await {
                    Ok((head, upper)) => {
                        drop(ticket);
                        batch.acknowledge(head, upper)
                    }
                    Err(row_deadlines::DeadlineAppendFailure::Unsent(error)) => {
                        if let Some(ticket) = ticket { ticket.unsent(); }
                        Err(AppendFailed::Definite { error, batch: Box::new(batch) })
                    }
                    Err(row_deadlines::DeadlineAppendFailure::Unknown(error)) => Err(AppendFailed::Unknown(error)),
                }
            };
            return Sending::Sent(Sent { holds: true, landed: Box::pin(landed) });
        }
        let pending = match self.db_log.send(batch.records.clone(), kind).await {
            Ok(Claim::Sent(pending)) => pending,
            Ok(Claim::Busy) => {
                if let Some(ticket) = ticket { ticket.unsent(); }
                return Sending::Busy(batch);
            }
            Err(error) => {
                if matches!(error, SegmentLogError::Expired | SegmentLogError::PastEnd { .. } | SegmentLogError::TooLarge { .. } | SegmentLogError::Full) {
                    if let Some(ticket) = ticket { ticket.unsent(); }
                }
                return Sending::Refused(AttemptError::SegmentLog(error), batch);
            }
        };
        drop(ticket);
        let holds = pending.holds();
        let pending = match kind {
            AppendKind::Other => futures::future::Either::Left(pending),
            AppendKind::Submits => {
                let database = self.db_log.database;
                let through = pending.last().0;
                let task = drive_claim(pending.complete());
                futures::future::Either::Right(async move {
                    let completed = task.await?;
                    tracing::debug!(target: "rtdb::writer::burst", %database, through,
                        completion_to_observation_us = completed.observation_delay().as_secs_f64() * 1_000_000.0);
                    completed.observe()
                })
            }
        };
        let landed = async move {
            let (head, witnessed) = match pending.await {
                Ok(landed) => landed,
                Err(AppendFailure::Definite(error)) => {
                    return Err(AppendFailed::Definite { error: AttemptError::SegmentLog(error), batch: Box::new(batch) });
                }
                Err(AppendFailure::Unknown(error)) => return Err(AppendFailed::Unknown(AttemptError::SegmentLog(error))),
            };
            let upper = witnessed.map_or(Timestamp::MAX, |witness| witness.time_floor().map_or(Timestamp::MAX, Timestamp));
            batch.acknowledge(head, upper)
        };
        Sending::Sent(Sent { holds, landed: Box::pin(landed) })
    }
}

/// Start on claim, before the FIFO first polls its handle. Only the WAL work goes to the child.
/// The queue retains the prepared writes and their admissions through ordered observation.
fn drive_claim<T: Send + 'static>(
    work: impl std::future::Future<Output = T> + Send + 'static,
) -> impl std::future::Future<Output = std::result::Result<T, AppendFailure>> + Send {
    let task = AbortOnDropHandle::new(tokio::spawn(work));
    async move {
        task.await.map_err(|_| AppendFailure::Unknown(SegmentLogError::Unavailable))
    }
}

/// A batch encoded and checked for the log by [`Authority::prepare`], not yet claimed.
pub(in crate::pipeline) struct Prepared {
    pub(super) records: Vec<(Lsn, logkeeper_contract::Record)>,
    pub(super) row_deadlines: Option<row_deadlines::DeadlineBatch>,
    pub(super) cut: acknowledged::Cut,
    pub(super) writes: Vec<Append>,
    pub(super) charges: Vec<u64>,
    pub(super) tail: [u8; 32],
    pub(super) frame_digests: Vec<[u8; 32]>,
    pub(super) restore_opening: Option<rtdb_history::frame_header::RestoredRecordOpening>,
}

impl Prepared {
    fn acknowledge(self, head: Lsn, upper: Timestamp) -> std::result::Result<Appended, AppendFailed> {
        let Self { cut, writes, charges, tail, frame_digests, restore_opening, .. } = self;
        let accepted = acknowledged::bind(cut, head.0, writes, charges, tail).ok_or_else(|| {
            AppendFailed::Unknown(AttemptError::Local(order_error("The log acknowledged a different group head")))
        })?;
        Ok(Appended { upper, accepted, frame_digests, restore_opening })
    }
}

/// A prepared batch's claim on the log ([`Authority::send`]).
pub(in crate::pipeline) enum Sending {
    Sent(Sent),
    /// Nothing claimed: the seat is rolling or its pipeline is full.
    Busy(Prepared),
    /// Nothing claimed: the log refused the claim before sending anything.
    Refused(AttemptError, Prepared),
}

/// A batch in flight: its outcome resolves after every batch sent before it (Logkeeper API-v1 §5.4).
pub(in crate::pipeline) struct Sent {
    /// Nothing may be sent behind it until it returns: the rest of it waits for a roll in place, or it settles a
    /// row-deadline reservation on the head.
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
    /// No member holds any of it: it may be sent again, as prepared, from its first position.
    Definite { error: AttemptError, batch: Box<Prepared> },
    /// It, or part of it, may be held, or it landed and what follows its append failed: only the writer's recovery
    /// settles it. Unknown on any member of a batch is unknown for the whole batch.
    Unknown(AttemptError),
}

impl AppendFailed {
    pub(super) fn into_error(self) -> AttemptError {
        match self {
            Self::Definite { error, .. } => error,
            Self::Unknown(error) => error,
        }
    }
}

fn census_fence_advanced() -> Anomaly {
    Anomaly::from_code(crate::errors::READ_FENCE, "The census read fence advanced past the batch's commit time; retry")
}

/// What the installed replay prefix supplies to the writer after the evidence barriers.
enum Publication {
    Reload(SpeculativeHead),
    Applied { transactions: TransactState, folded: HeadState, receipts: Vec<Receipt> },
    Anchored { anchors: Vec<Anchor>, folded: HeadState },
}

impl Writes<'_> {
    pub(in crate::pipeline) async fn publish_staged(
        &mut self,
        writer_epoch: AppendAuthority,
        accepted: Acknowledged<Append>,
        frame_digests: Vec<[u8; 32]>,
    ) -> Result<Vec<Receipt>> {
        let clock = tracing::event_enabled!(target: "rtdb::writer::burst", tracing::Level::DEBUG)
            .then(|| Arc::clone(&self.database.options.monotonic));
        let now = || clock.as_ref().map(|clock| clock.now());
        let started = now();
        self.database.require_quarantine_clear().await?;
        let (cut, mut writes, charges, tail) = accepted.into_parts();
        if frame_digests.len() != writes.len() {
            return Err(order_error("The acknowledged group does not index every frame"));
        }
        if !acknowledged::belongs_to(&cut, self.database.db_log.number(), writer_epoch.epoch.0) {
            return Err(order_error("The acknowledged group belongs to a different database log or writer epoch"));
        }
        let through = Lsn(cut.through);
        let before = writes.first().ok_or_else(|| order_error("The acknowledged group is empty"))?.at.0 - 1;
        let armed_expiry = writes.iter().filter_map(|write| write.armed_expiry_micros).min();
        if self.database.seat.phase.prefix().is_none() {
            self.database.catch_up(through).await?;
        }
        let stream = self.database.state().stream;
        let mut anchors = Vec::new();
        for write in &writes {
            anchors.extend(write.entry.witnessed.iter().map(|folded| Anchor::Witnessed(Timestamp(folded.interval().lo))));
            let version = stream.version(write.at)?.0;
            anchors.extend(control_anchors(&write.entry.record, &write.entry.sections, version));
        }
        // The prefix and its writer leave the seat together while the group applies: a cancelled or failed apply drops
        // both, since a partly applied entry leaves no prefix of the log.
        let (state, occupant) = self.database.seat.phase.take_prefix();
        let mut state = state.ok_or_else(no_writer)?;
        let group_size = writes.len();
        let applying = now();
        let witnessed_only = anchors.iter().all(|anchor| matches!(anchor, Anchor::Witnessed(_)));
        #[cfg(test)]
        let allow_promotion = self.database.apply_fault.is_none();
        #[cfg(not(test))]
        let allow_promotion = true;
        let promoted = if allow_promotion && witnessed_only
            && let Some(live) = &occupant
            && live.mode == crate::pipeline::seat::WriterMode::Serving
            && live.writer.writer_epoch.epoch == writer_epoch.epoch && live.writer.acknowledged == state.head
            && let Some(last) = writes.last().filter(|write| write.at == through)
            && writes.iter().all(|write| write.entry.epoch == writer_epoch.epoch)
        {
            live.writer.pipeline.apply_staged_group(
                &mut state, &self.database.db_log, last.version,
                writes.iter_mut().zip(&charges).map(|(write, &charge)| (write.at, write.version, &mut write.entry, charge)),
            )
        } else {
            Ok(None)
        };
        let promoted = match promoted {
            Ok(receipts) => receipts,
            Err(error) => {
                if let Some(occupant) = occupant { occupant.withdraw(); }
                return Err(error);
            }
        };
        let fast = promoted.is_some();
        // The exact staged application excludes every reload carrier, including trust-only batches.
        // Classifying trust on the fallback path opens the batch.
        let reload = !fast && writes.iter().any(|write| reload_writer_fold(&write.entry.sections));
        let mut receipts = promoted.unwrap_or_default();
        // Each admission drops here, once its batch is in the live index.
        for ((Append { at, entry, .. }, charge), exact) in writes.into_iter().zip(charges).zip(frame_digests) {
            if !fast && at <= state.head { continue; }
            if !fast {
                let applied = state.apply_log(&self.database.db_log, at, entry, charge).await;
                #[cfg(test)]
                let applied = match self.database.apply_fault.take() { Some(fault) => Err(fault), None => applied };
                match applied {
                    Ok(Some(receipt)) => {
                        if receipts.is_empty() { receipts.reserve_exact(group_size); }
                        receipts.push(receipt);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        if let Some(occupant) = occupant {
                            occupant.withdraw();
                        }
                        return Err(error);
                    }
                }
            }
            if at == through {
                state.read_back(tail, exact);
            } else {
                state.index_frame(at, exact);
            }
        }
        let installing = now();
        self.database.install_committed(state);
        self.database.seat.phase.reoccupy(occupant);
        self.database.require_authority(writer_epoch)?;
        let evidence = now();
        if let Some(deadline) = armed_expiry {
            self.database.row_expiry.arm(deadline);
        }
        let segment_base = self.database.db_log.seat().ok_or_else(no_writer)?.segment().genesis.predecessor_end().0;
        let (rolled, full) = super::super::cut_evidence::packs_due(before, through.0, segment_base);
        if rolled {
            self.database.write_view().keep_rolled_evidence(writer_epoch).await?;
        }
        if full {
            self.database.write_view().keep_full_evidence_packs(writer_epoch, through).await?;
        }
        let acknowledging = now();
        let state = self.database.state();
        let stream = state.stream;
        let publication = if reload {
            Publication::Reload(self.database.write_view().new_pipeline()?)
        } else {
            let folded = state.capture_basis(state.transactions.head().clone())?;
            if receipts.len() == group_size && witnessed_only {
                if state.head != through {
                    return Err(order_error("The applied transaction group must end at the acknowledged head"));
                }
                Publication::Applied { transactions: state.transactions.clone(), folded, receipts }
            } else {
                Publication::Anchored { anchors, folded }
            }
        };
        let writer = self.database.seat.phase
            .serving_mut()
            .filter(|writer| writer.writer_epoch.epoch == writer_epoch.epoch)
            .ok_or_else(no_writer)?;
        if let Some(gate) = &writer.hold_gate { gate.acknowledge(through); }
        let result = match publication {
            Publication::Reload(pipeline) => {
                writer.pipeline = pipeline;
                Ok(Vec::new())
            }
            Publication::Applied { transactions, folded, receipts } => {
                writer.pipeline.acknowledge_applied(stream.version(through)?, transactions, folded, receipts)
            }
            Publication::Anchored { anchors, folded } => {
                for anchor in anchors {
                    anchor.apply(&mut writer.pipeline)?;
                }
                // Control frames and overlap with a recovered prefix lack a complete set of fresh receipts.
                writer.pipeline.acknowledge(stream.version(through)?.0).and_then(|receipts| {
                    if writer.pipeline.durable().cut() == folded.cut() {
                        writer.pipeline.rebase_acknowledged(folded)?;
                    }
                    Ok(receipts)
                })
            }
        };
        let receipts = match result {
            Ok(receipts) => receipts,
            Err(error) => {
                self.withdraw_writer();
                return Err(error);
            }
        };
        writer.acknowledged = through;
        if !receipts.is_empty() {
            writer.idle_since = self.database.options.monotonic.now();
        }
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
        Ok(receipts)
    }

    pub(in crate::pipeline) async fn commit_one(
        &mut self,
        writer_epoch: AppendAuthority,
        write: Append,
    ) -> Result<(Timestamp, Vec<Receipt>)> {
        self.commit_one_reserving(writer_epoch, write, 0).await
    }

    pub(in crate::pipeline) async fn commit_one_reserving(
        &mut self,
        writer_epoch: AppendAuthority,
        mut write: Append,
        reserve: u64,
    ) -> Result<(Timestamp, Vec<Receipt>)> {
        Box::pin(async move {
        if let Err(error) = self.database.settle_erased_staging(writer_epoch, &mut write).await {
            return Err(self.begin_write_recovery(AttemptError::BeforeAppend(error)));
        }
        self.database.write_view().require_append_admitted(&write.entry)?;
        let mut authority = self.database.write_view().append_authority(writer_epoch.epoch)?;
        let Appended { upper, accepted, frame_digests, .. } = match authority.append(vec![write], reserve).await {
            Ok(appended) => appended,
            Err(error) => return Err(self.append_failed(error).await),
        };
        let receipts = self
            .publish_staged(writer_epoch, accepted, frame_digests)
            .await
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        Ok((upper, receipts))
        }).await
    }

    /// Appends one ordered group of control records and applies it on read-back.
    pub(in crate::pipeline) async fn commit_group(&mut self, writer_epoch: AppendAuthority, writes: Vec<Append>) -> Result<Vec<Receipt>> {
        Box::pin(async move {
        for write in &writes {
            self.database.write_view().require_append_admitted(&write.entry)?;
        }
        let mut authority = self.database.write_view().append_authority(writer_epoch.epoch)?;
        let Appended { accepted, frame_digests, .. } = match authority.append(writes, 0).await {
            Ok(appended) => appended,
            Err(error) => return Err(self.append_failed(error).await),
        };
        self.publish_staged(writer_epoch, accepted, frame_digests)
            .await
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))
        }).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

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
}
