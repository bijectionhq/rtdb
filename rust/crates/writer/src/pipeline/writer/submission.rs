//! Orders queued submissions, stages distinct requests and settles exact append groups.

use super::*;
use super::submission_time::{BurstTime, FrontierEvent};

pub(super) struct Staged {
    pub(super) work: Work,
    pub(super) write: Append,
}

/// One batch of a burst in flight (Logkeeper API-v1 §5.4): the writes it carries, in position order, and its outcome.
struct InFlight {
    waiters: Vec<Work>,
    writer_epoch: AppendAuthority,
    sent: Sent,
    sent_at: Tick,
    through: Lsn,
}

fn submitted(flight: &VecDeque<InFlight>) -> Option<(WriterEpoch, Lsn)> {
    flight.back().map(|batch| (batch.writer_epoch.epoch, batch.through))
}

/// A full seat can accept another claim after one landing. A refusal may reflect
/// a failed predecessor, so drain the entire suffix before trying that claim again.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SendGate {
    Open,
    Busy,
    Drain,
}

impl SendGate {
    fn after_landing(self, remaining: usize) -> Self {
        match self {
            Self::Drain if remaining > 0 => Self::Drain,
            Self::Open | Self::Busy | Self::Drain => Self::Open,
        }
    }
}

/// A released publication gets the next turn after one resident window.
/// An ordinary turn may refill until policy work is due or its finite intake budget is spent.
pub(super) enum Turn<'a> {
    BeforePublication,
    Foreground(Option<&'a CutTask>),
}

impl Turn<'_> {
    fn yield_due(&self, database: &WriterCore) -> bool {
        match self {
            Self::BeforePublication => false,
            Self::Foreground(Some(CutTask::Files { task, .. })) => task.is_finished(),
            Self::Foreground(Some(CutTask::Checkpoint { task, .. })) => task.is_finished(),
            Self::Foreground(None) => {
                let state = database.state();
                state.cut.is_some() || database.flush_cut.due(
                    state.transactions.head(), Timestamp(database.options.wall.now().as_micros()),
                    super::super::flush::Trigger::Policy,
                )
            }
        }
    }
}

/// A resident slot is reusable only after a successful ordered publication.
/// Replays, joined retries, and refusals conservatively keep their slot until the turn ends.
struct Intake {
    capacity: usize,
    budget: usize,
    published: usize,
}

impl Intake {
    fn new(capacity: usize, depth: usize, turn: &Turn<'_>) -> Self {
        let windows = match turn {
            Turn::BeforePublication => 1,
            Turn::Foreground(_) => depth.clamp(1, capacity),
        };
        Self { capacity, budget: capacity.saturating_mul(windows), published: 0 }
    }

    fn limit(&self, admitted: usize) -> usize {
        let resident = admitted - self.published;
        let free = self.capacity - resident;
        free.min(self.budget - admitted)
    }
}

fn target_depth(database: &WriterCore, configured: usize) -> usize {
    if configured <= 1 { return 1; }
    // Permit another resident window even while the seat probes its second slot.
    database.db_log.seat().and_then(|seat| seat.log.append_capacity())
        .map_or(1, |capacity| capacity.effective_depth().max(2))
}

/// Decides a bounded stream of batchable writes starting with `first`, in arrival order on
/// the speculative head, and keeps several of their batches in flight (Logkeeper API-v1 §5.4): each batch claims its
/// positions when it is sent, in position order, and is published when it lands, oldest first, each write answered
/// with its own receipt.
///
/// - The seat bounds the batches in flight (`LogConfig::pipeline_depth`): a send it refuses `Busy` claims nothing, and
///   the burst sends it again once the oldest batch in flight returned, or, with none in flight, once the seat is ready.
/// - A group carrying row-deadline transitions can reserve a head once older appends have returned, and holds later
///   sends through settlement. A group the seat sends the rest of only after a roll in place also holds later sends.
/// - When a batch fails, every later batch in flight fails behind it. If no member holds any of them, they are sent
///   again, once per burst, as prepared, from the first one's position, where the log rewound its claims; a batch
///   refused `Gap` meanwhile is sent after them. Otherwise each later batch's writes are withdrawn (definite) or unknown,
///   and the writer recovers once, reading the end the reseal settled every batch at, and appends again after it.
pub(super) async fn burst(
    database: &mut WriterCore,
    status: &Observations,
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    controls: &mut mpsc::Receiver<Control>,
    pending: &mut Option<Control>,
    revocations: &mut RevocationPoll,
    first: Work,
    turn: Turn<'_>,
) {
    let pipeline_depth = database.db_log.seat().and_then(|seat| seat.log.append_capacity())
        .map_or(0, |capacity| capacity.pipeline_depth().get());
    let clock = database.monotonic();
    let started = clock.now();
    let mut time = BurstTime::default();
    drive(database, status, input, barrier, controls, pending, revocations, first, turn, pipeline_depth, &mut time).await;
    time.report(&database.options.database, clock.now().saturating_duration_since(started), pipeline_depth);
}

async fn drive(
    database: &mut WriterCore,
    status: &Observations,
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    controls: &mut mpsc::Receiver<Control>,
    pending: &mut Option<Control>,
    revocations: &mut RevocationPoll,
    first: Work,
    turn: Turn<'_>,
    pipeline_depth: usize,
    time: &mut BurstTime,
) {
    let capacity = database.write_view().burst_capacity();
    let clock = database.monotonic();
    let deciding = clock.now();
    let depth = target_depth(database, pipeline_depth);
    let mut intake = Intake::new(capacity, depth, &turn);
    let limit = intake.limit(0);
    let mut staged = VecDeque::new();
    let mut joined = JoinedRetries::default();
    // Charge intake, including joins, immediate answers and refusals, exactly once per ordered submission.
    let mut admitted = stage_ready(database, &mut staged, &mut joined, input, barrier, controls, first, limit).await;
    time.stage(clock.now() - deciding, admitted);
    publish_decided(database, status, &mut staged);
    let mut authority: Option<Authority> = None;
    // Batches prepared and not claimed yet, in position order: refused `Busy` or `Gap`, or sent again after a failure.
    let mut unclaimed: VecDeque<(Vec<Work>, Prepared)> = VecDeque::new();
    let mut flight: VecDeque<InFlight> = VecDeque::new();
    FrontierEvent::Decided.report(database, submitted(&flight));
    let mut gate = SendGate::Open;
    // A failure before any claim: nothing more is sent, and once the batches in flight return the writer recovers.
    let mut stopped: Option<(Vec<Work>, AttemptError)> = None;
    let mut resent = false;
    let mut input_open = true;
    let mut controls_open = true;
    loop {
        while stopped.is_none() && gate == SendGate::Open
            && (pipeline_depth == 0 || flight.len() < pipeline_depth)
            && !flight.back().is_some_and(|batch| batch.sent.holds)
        {
            if authority.is_none() {
                let Some(front) = staged.front() else { break };
                match database.write_view().append_authority(front.write.entry.epoch) {
                    Ok(fresh) => authority = Some(fresh),
                    Err(error) => {
                        stopped = Some((Vec::new(), AttemptError::Local(error)));
                        break;
                    }
                }
            }
            let Some(authority) = authority.as_mut() else { break };
            let (waiters, batch) = match unclaimed.pop_front() {
                Some(unclaimed) => unclaimed,
                None => {
                    let Some(front) = staged.front() else { break };
                    let mut writes = Vec::with_capacity(staged.len());
                    let mut waiters = Vec::with_capacity(staged.len());
                    let mut position = front.write.at;
                    while writes.len() < capacity
                        && staged.front().is_some_and(|next| next.write.at == position)
                    {
                        let Staged {
                            work,
                            write,
                        } = staged.pop_front().expect("checked queue");
                        position = Lsn(write.at.0.saturating_add(1));
                        writes.push(write);
                        waiters.push(work);
                    }
                    let through = writes.last().expect("nonempty group").at;
                    let preparing = clock.now();
                    let prepared = authority.prepare(writes, 0).await;
                    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                        through = through.0, group_size = waiters.len(), batches_in_flight = flight.len(), pipeline_depth,
                        prepare_us = clock.now().duration_since(preparing).as_secs_f64() * 1_000_000.0);
                    match prepared {
                        Ok(batch) => (waiters, batch),
                        Err(error) => {
                            stopped = Some((waiters, error));
                            break;
                        }
                    }
                }
            };
            if batch.row_deadlines.is_some() && !flight.is_empty() {
                unclaimed.push_front((waiters, batch));
                break;
            }
            let through = Lsn(batch.cut.through);
            if tracing::event_enabled!(target: "rtdb::writer::commit", tracing::Level::DEBUG) {
                let encoded_group_bytes: usize = batch.records.iter().map(|(_, record)| record.bytes.len()).sum();
                let effective_depth = database.db_log.seat().and_then(|seat| seat.log.append_capacity())
                    .map_or(0, |capacity| capacity.effective_depth());
                tracing::debug!(target: "rtdb::writer::commit", encoded_group_bytes = encoded_group_bytes as u64,
                    effective_depth = effective_depth as u64, pending_groups = flight.len() as u64);
            }
            match authority.send(batch, AppendKind::Submits).await {
                Sending::Sent(sent) => {
                    let group_size = waiters.len();
                    time.sent(group_size, flight.len() + 1);
                    let sent_at = clock.now();
                    flight.push_back(InFlight { waiters, writer_epoch: authority.writer_epoch, sent, sent_at, through });
                    FrontierEvent::Submitted.report(database, submitted(&flight));
                    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                        through = through.0, group_size, batches_in_flight = flight.len(), pipeline_depth);
                }
                Sending::Busy(batch) => {
                    if !flight.is_empty() {
                        gate = SendGate::Busy;
                    }
                    unclaimed.push_front((waiters, batch));
                    break;
                }
                Sending::Refused(error, batch) => {
                    if flight.is_empty() {
                        stopped = Some((waiters, error));
                    } else {
                        unclaimed.push_front((waiters, batch));
                        gate = SendGate::Drain;
                    }
                    break;
                }
            }
        }
        let Some(front) = flight.front_mut() else {
            if let Some((waiters, error)) = stopped.take() {
                status.snapshot.send_replace(None);
                withdraw_unclaimed(&mut joined, &mut unclaimed);
                fail(database, status, &mut staged, &mut joined, waiters, error).await;
                return;
            }
            if unclaimed.is_empty() && staged.is_empty() {
                return;
            }
            if !unclaimed.is_empty() && let Some(authority) = &authority {
                let waiting = clock.now();
                authority.ready().await;
                time.capacity += clock.now() - waiting;
                tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                    log_wait_us = clock.now().duration_since(waiting).as_secs_f64() * 1_000_000.0);
            }
            continue;
        };
        let resuming = matches!(barrier, Some(Submission::Refresh(_) | Submission::Buffered(..)));
        let limit = if stopped.is_none() && pending.is_none() && (resuming || barrier.is_none())
            && gate != SendGate::Drain && !turn.yield_due(database)
        {
            intake.limit(admitted)
        } else { 0 };
        let waiting = clock.now();
        let landed = tokio::select! {
            biased;
            landed = &mut front.sent => landed,
            (epoch, observation) = revocations.next(database), if pending.is_none() && barrier.is_none() => {
                time.quorum += clock.now() - waiting;
                *barrier = Some(Submission::RevocationPoll(epoch, observation));
                continue;
            }
            control = controls.recv(), if controls_open && pending.is_none() => {
                time.quorum += clock.now() - waiting;
                controls_open = control.is_some();
                *pending = control;
                continue;
            }
            submission = refill(input, barrier), if (resuming || input_open)
                && limit > 0 && !database.row_expiry_delay().is_some_and(|delay| delay.is_zero()) => {
                let deciding = clock.now();
                time.quorum += deciding - waiting;
                match submission {
                    Some(Submission::Write(work)) if work.batchable() => {
                        admitted += stage_ready(database, &mut staged, &mut joined, input, barrier, controls, work, limit).await;
                        time.stage(clock.now() - deciding, admitted - time.admitted);
                        publish_decided(database, status, &mut staged);
                        FrontierEvent::Decided.report(database, submitted(&flight));
                    }
                    Some(submission) => *barrier = Some(submission),
                    None if resuming => continue,
                    None => input_open = false,
                }
                continue;
            }
        };
        let landed_at = clock.now();
        // Preserve the claimed extent even when this is the last batch or a failure drains the FIFO.
        let claimed = submitted(&flight);
        let InFlight { waiters, writer_epoch, sent_at, through, .. } = flight.pop_front().expect("the batch that landed");
        time.quorum += landed_at - waiting;
        time.settled(sent_at, landed_at);
        gate = gate.after_landing(flight.len());
        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
            through = through.0, group_size = waiters.len(), batches_in_flight = flight.len(), pipeline_depth, landed_ok = landed.is_ok(),
            send_to_land_us = landed_at.duration_since(sent_at).as_secs_f64() * 1_000_000.0,
            log_wait_us = landed_at.duration_since(waiting).as_secs_f64() * 1_000_000.0);
        let Appended { accepted, frame_digests, .. } = match landed {
            Ok(appended) => appended,
            Err(failed) => {
                // Every later batch in flight fails behind it, in position order (API-v1 §5.4).
                let mut failures = vec![(waiters, failed)];
                while let Some(InFlight { waiters, sent, sent_at, .. }) = flight.pop_front() {
                    let waiting = clock.now();
                    let failed = match sent.await {
                        Err(failed) => failed,
                        Ok(_) => AppendFailed::Unknown(AttemptError::Local(order_error("A batch committed behind one that failed"))),
                    };
                    let observed = clock.now();
                    time.quorum += observed - waiting;
                    time.settled(sent_at, observed);
                    failures.push((waiters, failed));
                }
                let definite = failures.iter().all(|(_, failed)| matches!(failed, AppendFailed::Definite { .. }));
                if definite {
                    FrontierEvent::Rewound.report(database, submitted(&flight));
                } else {
                    FrontierEvent::Unknown.report(database, claimed);
                }
                if !resent && stopped.is_none() && definite {
                    // No member holds any of them: send them again, as prepared, from the first one's position.
                    gate = SendGate::Open;
                    resent = true;
                    // §2.10-H.15.1: nothing past the acknowledged end was appended; the re-sends below are new gated
                    // sends, each checked again and raising the sent extent afresh (H.19 U3). A lease that cannot be
                    // republished keeps its higher extent, which only delays a settle.
                    if let Some(gate) = authority.as_ref().and_then(|authority| authority.hold_gate.as_ref())
                        && let Some(writer) = database.seat.phase.writer()
                        && let Err(error) = gate.settle_recovered(writer.acknowledged).await
                    {
                        tracing::warn!(code = %error.code, "Could not republish the family hold lease after a definite refusal");
                    }
                    let again: Vec<_> = failures.into_iter().filter_map(|(waiters, failed)| match failed {
                        AppendFailed::Definite { batch, .. } => Some((waiters, *batch)),
                        AppendFailed::Unknown(_) => None,
                    }).collect();
                    for batch in again.into_iter().rev() {
                        unclaimed.push_front(batch);
                    }
                    continue;
                }
                let mut failures = failures.into_iter();
                let (waiters, failed) = failures.next().expect("the batch that failed first");
                status.snapshot.send_replace(None);
                for (later, failed) in failures {
                    let error = failed_behind(failed);
                    for work in later {
                        joined.fail(work, error.clone());
                    }
                }
                if let Some((waiters, _)) = stopped.take() {
                    for work in waiters {
                        joined.fail(work, withdrawn());
                    }
                }
                withdraw_unclaimed(&mut joined, &mut unclaimed);
                fail(database, status, &mut staged, &mut joined, waiters, failed.into_error()).await;
                return;
            }
        };
        FrontierEvent::QuorumConfirmed(writer_epoch.epoch, through).report(database, claimed);
        let publishing = clock.now();
        let positions: Vec<_> = accepted.writes().iter().map(|write| write.at).collect();
        let mut receipts = match database.writes().publish_staged(writer_epoch, accepted, frame_digests).await {
            Ok(receipts) => receipts.into_iter(),
            Err(error) => {
                status.snapshot.send_replace(None);
                abandon(&mut joined, &mut flight, &mut unclaimed, stopped.take(), time, clock.as_ref()).await;
                fail(database, status, &mut staged, &mut joined, waiters, AttemptError::Local(error)).await;
                return;
            }
        };
        status.publish(database);
        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
            through = through.0, group_size = waiters.len(), batches_in_flight = flight.len(), pipeline_depth,
            publish_us = clock.now().duration_since(publishing).as_secs_f64() * 1_000_000.0);
        FrontierEvent::Applied(writer_epoch.epoch).report(database, submitted(&flight));
        if flight.is_empty() && unclaimed.is_empty() {
            // Nothing of this authority's is in flight: the next batch is prepared against the published head.
            authority = None;
        }
        intake.published += waiters.len();
        for (work, position) in waiters.into_iter().zip(positions) {
            let result = match receipts.next() {
                Some(receipt)
                    if database.state().stream.lsn(Version(receipt.basis.position())) == Some(position)
                        && receipt.key == work.key().key =>
                {
                    Ok(receipt)
                }
                _ => Err(missing_receipt()),
            };
            joined.answer(database, work, result).await;
        }
    }
}

/// The reply to a write whose batch was in flight behind one that failed (Logkeeper API-v1 §5.4): withdrawn when no
/// member holds its batch, and unknown, never refused, when one may.
fn failed_behind(failed: AppendFailed) -> Anomaly {
    match failed {
        AppendFailed::Definite { .. } => withdrawn(),
        AppendFailed::Unknown(AttemptError::SegmentLog(error)) => interrupted(super::super::segment_log_error(error)),
        AppendFailed::Unknown(AttemptError::Local(error) | AttemptError::BeforeAppend(error)) => interrupted(error),
    }
}

/// A discarded speculative decision whose append definitely did not land.
fn withdrawn() -> Anomaly {
    Anomaly::from_code(
        Kind::Interrupted(rtdb_value::error::InterruptedKind::Withdrawn).code(),
        "The writer discarded the speculative decision before it committed",
    )
}

/// Withdraws every batch prepared and not claimed: none of it was sent.
fn withdraw_unclaimed(joined: &mut JoinedRetries, unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>) {
    for (waiters, _) in unclaimed.drain(..) {
        for work in waiters {
            joined.fail(work, withdrawn());
        }
    }
}

/// Settles every batch still in flight once the writer can no longer publish what lands: a batch no member holds is
/// withdrawn, and one that landed or may have is unknown, which the writer's recovery settles and `TxStatus` reads.
async fn abandon(
    joined: &mut JoinedRetries,
    flight: &mut VecDeque<InFlight>,
    unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>,
    stopped: Option<(Vec<Work>, AttemptError)>,
    time: &mut BurstTime,
    clock: &dyn rtdb_effects::Monotonic,
) {
    while let Some(InFlight { waiters, sent, sent_at, .. }) = flight.pop_front() {
        let waiting = clock.now();
        let error = match sent.await {
            Err(failed) => failed_behind(failed),
            Ok(_) => interrupted(order_error("The batch landed after the writer stopped publishing")),
        };
        let observed = clock.now();
        time.quorum += observed - waiting;
        time.settled(sent_at, observed);
        for work in waiters {
            joined.fail(work, error.clone());
        }
    }
    for work in stopped.into_iter().flat_map(|(waiters, _)| waiters) {
        joined.fail(work, withdrawn());
    }
    withdraw_unclaimed(joined, unclaimed);
}

/// Poll an ordered refresh while the oldest append is in flight.
/// Cancellation leaves its receiver in the barrier. A stopped worker may expose
/// a displaced barrier, so only an empty queue on entry can poll the channel.
async fn refill(input: &mut mpsc::Receiver<Submission>, barrier: &mut Option<Submission>) -> Option<Submission> {
    if barrier.is_none() { return input.recv().await; }
    if matches!(barrier, Some(Submission::Refresh(_))) {
        Refresh::ready(barrier).await;
    }
    Refresh::pop(barrier).map(Submission::Write)
}

/// Extend the contiguous staged prefix from ready arrivals without waiting for a timer.
/// Every pass spends resident credit even if every request replays. A queued barrier,
/// due deadline or control closes the group before another pass can start.
async fn stage_ready(
    database: &mut WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    controls: &mpsc::Receiver<Control>,
    first: Work,
    limit: usize,
) -> usize {
    let mut queued = vec![first];
    fill(input, barrier, &mut queued, limit);
    let mut admitted = queued.len();
    stage_batch(database, staged, joined, queued, barrier).await;
    let seal = loop {
        if admitted == limit { break "resident_limit"; }
        if barrier.is_some() { break "barrier"; }
        if input.is_empty() { break "idle"; }
        if !controls.is_empty() { break "control"; }
        if database.row_expiry_delay().is_some_and(|delay| delay.is_zero()) { break "expiry"; }
        let mut arrivals = Vec::new();
        fill(input, barrier, &mut arrivals, limit - admitted);
        if arrivals.is_empty() { break "barrier"; }
        admitted += arrivals.len();
        stage_batch(database, staged, joined, arrivals, barrier).await;
    };
    tracing::debug!(target: "rtdb::writer::commit", seal, ready_at_seal = input.len() as u64,
        staged_at_seal = staged.len() as u64);
    admitted
}

fn fill(
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    queued: &mut Vec<Work>,
    limit: usize,
) {
    while queued.len() < limit {
        if let Some(work) = Refresh::pop(barrier) {
            queued.push(work);
            continue;
        }
        if barrier.is_some() { break; }
        match input.try_recv() {
            Ok(Submission::Write(work)) if work.batchable() => queued.push(work),
            Ok(submission) => *barrier = Some(submission),
            Err(_) => break,
        }
    }
}

fn publish_decided(database: &WriterCore, status: &Observations, staged: &mut VecDeque<Staged>) {
    status.publish_snapshot(database);
    for Staged { work, write } in staged {
        status.notify_decided(&mut work.origin, write.version.0);
    }
}

pub(super) async fn stage_batch(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, queued: Vec<Work>,
    barrier: &mut Option<Submission>,
) {
    // A recovery that did not finish after an earlier failure is retried by the next write, before it is decided.
    database.writes().recover_after_failure().await;
    let clock = database.monotonic();
    let deciding = clock.now();
    let drained_batch_size = queued.len();
    let mut distinct = Vec::new();
    let mut deferred = Deferred::default();
    let mut keys = BTreeSet::new();
    for mut work in queued {
        work.observe_queue(deciding);
        let key = work.key();
        if keys.contains(&key) {
            deferred = stage_distinct_batch(database, staged, joined, std::mem::take(&mut distinct)).await;
            keys.clear();
        }
        // A staged key already passed retained-receipt lookup and stays reserved through settlement.
        if database.seat.phase.writer().is_some_and(|writer| writer.pipeline.is_deciding(&key)) {
            drop(work.prefetched.take());
            joined.0.entry(key).or_default().push(work);
        } else if !deferred.works.is_empty() {
            deferred.works.push(work);
        } else {
            keys.insert(key);
            distinct.push(work);
        }
    }
    if !distinct.is_empty() {
        deferred = stage_distinct_batch(database, staged, joined, distinct).await;
    }
    if !deferred.works.is_empty() {
        defer_reads(database, barrier, deferred);
    }
    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database, drained_batch_size,
        decide_us_per_write = clock.now().duration_since(deciding).as_secs_f64() * 1_000_000.0 / drained_batch_size as f64);
}

#[derive(Default)]
struct Deferred {
    works: Vec<Work>,
    repair: Option<decisions::Repair>,
}

/// Keep the drained suffix in front of the displaced barrier. One owned task
/// shares one immutable snapshot across at most one intake of preparations.
fn defer_reads(database: &WriterCore, barrier: &mut Option<Submission>, deferred: Deferred) {
    let Deferred { works: mut deferred, mut repair } = deferred;
    tracing::debug!(target: "rtdb::writer::commit", deferred_writes = deferred.len() as u64);
    // End the old time subscription for every member, including those never reached.
    for work in &mut deferred {
        if let Some(prepared) = &mut work.prefetched { prepared.witness = None; }
    }
    let snapshot = database.seat.phase.serving().and_then(|writer| writer.pipeline.decision_snapshot().ok());
    let following = barrier.take();
    let Some(snapshot) = snapshot else {
        for work in &mut deferred { work.preparation = Preparation::Pinned; }
        *barrier = Some(Submission::Buffered(deferred.into(), Box::new(following)));
        return;
    };
    let buffers = Arc::clone(&database.buffers);
    let memory = Arc::clone(&database.options.memory);
    let features = database.write_view().write_features();
    let seat = database.db_log.seat().cloned();
    let remaining = deferred.len();
    let cohort = RefreshCohort::new(seat, remaining);
    let (send, batches) = mpsc::channel(remaining);
    let task = AbortOnDropHandle::new(tokio::spawn(async move {
        use futures::StreamExt;
        let mut prepared = futures::stream::iter(deferred.into_iter().map(|mut work| {
            let (snapshot, cohort, buffers, memory) = (&snapshot, &cohort, &buffers, &memory);
            let partial = repair.take();
            async move {
                if work.preparation != Preparation::Pinned {
                    work.prefetched = work.refresh(snapshot, cohort, partial, features, buffers, memory).await.ok();
                    work.preparation = match (work.preparation, work.prefetched.is_some()) {
                        (Preparation::Initial, true) => Preparation::Refreshed,
                        _ => Preparation::Pinned,
                    };
                }
                work
            }
        })).buffered(remaining).ready_chunks(remaining);
        while let Some(batch) = prepared.next().await {
            if send.send(batch).await.is_err() { break; }
        }
    }));
    *barrier = Some(Submission::Refresh(Box::new(Refresh {
        _task: task, batches, remaining, clock: database.monotonic(), blocked_since: None, following,
    })));
}

/// Stop at the first read miss. Only the decided prefix may leave this intake.
async fn stage_distinct_batch(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, mut queued: Vec<Work>,
) -> Deferred {
    if queued.iter().any(|work| work.request.publication_live_until().is_some() || work.request.fence_read_count().is_some()) {
        for mut work in queued {
            let prefetched = work.prefetched.take();
            let decision = database.writes().decide_one(
                &work.request,
                work.origin.transaction(),
                &work.claims,
                prefetched,
                work.origin.basis_generation(),
            ).await;
            stage(database, staged, joined, work, decision).await;
        }
        return Deferred::default();
    }
    if let Some(writer) = database.seat.phase.serving() {
        for prepared in queued.iter_mut().filter_map(|work| work.prefetched.as_mut()) {
            let from = prepared.durable.cut();
            if from == writer.pipeline.durable().cut() { continue; }
            let reads = std::mem::replace(&mut prepared.durable, ReadSet::empty(from));
            // An unprovable interval or exhausted preparation budget leaves no usable evidence.
            match writer.pipeline.advance_receipts(prepared.mark.generation, reads, &mut prepared.admission) {
                Ok(Some(current)) => prepared.durable = current,
                Ok(None) => {}
                Err(error) => tracing::debug!(code = %error.code.name, "Receipt preparation needs a new snapshot"),
            }
        }
    }
    let requests = queued.iter_mut()
        .map(|work| decisions::DecisionInput {
            request: &work.request,
            prefetched: &mut work.prefetched,
            order: work.origin.transaction(),
            basis: work.origin.basis_generation(),
            preparation: work.preparation,
            claims: &work.claims,
        }).collect();
    // Consume preparation lazily. Stopping at a miss must leave every untouched preparation in its Work.
    let decisions::DecisionBatch { decisions, repair } = database.writes().decide_group(requests).await;
    let deferred = queued.split_off(decisions.len());
    for (work, decision) in queued.into_iter().zip(decisions) {
        stage(database, staged, joined, work, decision).await;
    }
    Deferred { works: deferred, repair }
}

async fn stage(
    database: &WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    work: Work,
    decision: Result<Planned>,
) {
    match decision {
        Ok(Planned::Append(write)) => staged.push_back(Staged {
            work,
            write,
        }),
        Ok(Planned::Answer(receipt)) => joined.answer(database, work, Ok(receipt)).await,
        Err(error) => joined.fail(work, error),
    }
}

#[derive(Default)]
pub(super) struct JoinedRetries(BTreeMap<TxKey, Vec<Work>>);

impl JoinedRetries {
    #[cfg(test)]
    fn len(&self) -> usize { self.0.values().map(Vec::len).sum() }

    pub(super) async fn answer(&mut self, database: &WriterCore, work: Work, result: Result<Receipt>) {
        let receipt = match result {
            Ok(receipt) if receipt.replayed => match database.write_view().disclose_admission(receipt).await {
                Ok(receipt) => receipt,
                Err(error) => return self.fail(work, error),
            },
            Ok(receipt) => receipt,
            Err(error) => return self.fail(work, error),
        };
        if let Some(retries) = self.0.remove(&work.key()) {
            for retry in retries {
                use rtdb_tx::transact::RetryVerdict;
                let view = database.write_view();
                let scope = retry.origin.transaction().authority();
                let answer = match receipt.replay_for(&work.request, &retry.request) {
                    Ok(RetryVerdict::Replay(replayed)) => view.project_receipt(replayed, scope).await.map(rtdb_tx::ledger::ProjectedReceipt::into_receipt),
                    Ok(RetryVerdict::KeyConflict(receipt)) => Err(view.retry_conflict(receipt, scope, &retry.request).await),
                    Err(error) => Err(error),
                };
                retry.origin.reply(database, answer).await;
            }
        }
        let answer = database.write_view().project_receipt(receipt, work.origin.transaction().authority()).await
            .map(rtdb_tx::ledger::ProjectedReceipt::into_receipt);
        work.origin.reply(database, answer).await;
    }

    fn fail(&mut self, work: Work, error: Anomaly) {
        if let Some(retries) = self.0.remove(&work.key()) {
            for retry in retries {
                retry.origin.fail(error.clone());
            }
        }
        work.origin.fail(error);
    }
}

async fn fail(
    database: &mut WriterCore,
    status: &Observations,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    waiters: Vec<Work>,
    error: AttemptError,
) {
    let error = database.writes().append_failed(error).await;
    status.publish(database);
    for work in waiters {
        joined.fail(work, error.clone());
    }
    for Staged { work, .. } in staged.drain(..) {
        joined.fail(work, withdrawn());
    }
    if database.seat.phase.writer().is_some() {
        database.writes().recover_after_failure().await;
    } else if let Err(error) = database.refresh().await {
        tracing::warn!(database = %database.options.database, code = %error.code.name, "Refresh after a failed write did not finish; the next read retries it");
    }
    status.publish(database);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    fn work(
        request: GuardedWrite, epoch: u64, basis: SpeculativeGeneration,
    ) -> (Work, oneshot::Receiver<Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)>>) {
        let (reply, result) = oneshot::channel();
        let origin = Origin::Typed {
            epoch,
            grant: None,
            seal: rtdb_typed::submit::SubmitSeal::ReceiptOnly,
            options: AdapterSubmitOptions { basis_generation: Some(basis), ..Default::default() },
            reply,
        };
        (Work { request, claims: VerifiedClaims::default(), origin, prefetched: None, offered: None, preparation: Preparation::Pinned }, result)
    }

    #[tokio::test]
    async fn a_ready_refresh_prefix_does_not_wait_for_the_tail_or_release_the_barrier() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (first, _first) = work(put(1, 1, "first"), epoch, basis);
        let (last, _last) = work(put(2, 2, "last"), epoch, basis);
        let (send, batches) = mpsc::channel(2);
        let mut barrier = Some(Submission::Refresh(Box::new(Refresh {
            _task: AbortOnDropHandle::new(tokio::spawn(std::future::pending::<()>())),
            batches, remaining: 2, clock: writer.monotonic(), blocked_since: None,
            following: Some(Submission::Flush(oneshot::channel().0)),
        })));
        let first_key = first.key();
        let last_key = last.key();
        let (arrivals, mut input) = mpsc::channel(1);
        arrivals.send(Submission::Flush(oneshot::channel().0)).await.unwrap();
        tokio::select! {
            biased;
            _ = refill(&mut input, &mut barrier) => panic!("a later arrival overtook an unfinished refresh"),
            () = std::future::ready(()) => {}
        }
        send.send(vec![first]).await.unwrap();
        let Some(Submission::Write(prefix)) = refill(&mut input, &mut barrier).await else { panic!("missing prefix") };
        assert_eq!(prefix.key(), first_key);
        assert!(matches!(barrier, Some(Submission::Refresh(_))));
        send.send(vec![last]).await.unwrap();
        let Some(Submission::Write(tail)) = refill(&mut input, &mut barrier).await else { panic!("missing tail") };
        assert_eq!(tail.key(), last_key);
        assert_eq!(input.len(), 1);
        assert!(matches!(barrier, Some(Submission::Flush(_))));
    }

    #[tokio::test]
    async fn a_missing_round_releases_the_ready_prefix_and_keeps_retries_before_flush() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let next = writer.seat.phase.writer().unwrap().next;
        let (first, first_reply) = work(put(1, 1, "prefix"), epoch, basis);
        let request = put(2, 2, "refresh");
        let (mut second, mut second_reply) = work(request.clone(), epoch, basis);
        let (retry, retry_reply) = work(request.clone(), epoch, basis);
        let (later, _later_reply) = work(put(3, 3, "later"), epoch, basis);
        let mut incomplete = writer.writes().prefetch_at_snapshot(&request, &second.claims).await.unwrap();
        incomplete.reads = ReadSet::empty(incomplete.reads.cut());
        second.prefetched = Some(incomplete);
        second.preparation = Preparation::Initial;
        let (input, mut receive) = mpsc::channel(4);
        input.try_send(Submission::Write(second)).unwrap();
        input.try_send(Submission::Write(retry)).unwrap();
        input.try_send(Submission::Flush(oneshot::channel().0)).unwrap();
        input.try_send(Submission::Write(later)).unwrap();
        let (_control, controls) = mpsc::channel(1);
        let mut barrier = None;
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        stage_ready(&mut writer, &mut staged, &mut joined, &mut receive, &mut barrier, &controls, first, 4).await;
        assert_eq!(staged.len(), 1);
        assert!(matches!(barrier, Some(Submission::Refresh(_))));
        assert_eq!(writer.seat.phase.writer().unwrap().next, Lsn(next.0 + 1));
        assert!(!writer.seat.phase.writer().unwrap().pipeline.is_deciding(&TxKey { namespace: None, key: request.key.clone() }));
        assert!(matches!(second_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        let authority = writer.authority().unwrap();
        let Staged { work, write } = staged.pop_front().unwrap();
        let (_, receipts) = writer.writes().commit_one(authority, write).await.unwrap();
        joined.answer(&writer, work, Ok(receipts.into_iter().next().unwrap())).await;
        let prefix = first_reply.await.unwrap().unwrap().0;
        for _ in 0..2 {
            Refresh::ready(&mut barrier).await;
            let resumed = Refresh::pop(&mut barrier).unwrap();
            assert_eq!(resumed.origin.basis_generation(), Some(basis));
            stage_ready(&mut writer, &mut staged, &mut joined, &mut receive, &mut barrier, &controls, resumed, 4).await;
            if !staged.is_empty() { break; }
        }
        assert!(matches!(barrier, Some(Submission::Flush(_))));
        assert_eq!(receive.len(), 1);
        assert_eq!(joined.len(), 1);
        assert_eq!(staged.len(), 1);
        let Staged { work, write } = staged.pop_front().unwrap();
        assert_eq!(write.at, Lsn(next.0 + 1));
        let (_, receipts) = writer.writes().commit_one(authority, write).await.unwrap();
        joined.answer(&writer, work, Ok(receipts.into_iter().next().unwrap())).await;
        let receipt = second_reply.await.unwrap().unwrap().0;
        assert_eq!(receipt.basis.position(), prefix.basis.position() + 1);
        assert_eq!(retry_reply.await.unwrap().unwrap().0, Receipt { replayed: true, ..receipt });
    }

    #[tokio::test]
    async fn repeated_misses_pin_the_turn_and_still_check_the_original_basis() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let next = writer.seat.phase.writer().unwrap().next;
        let (mut queued, reply) = work(put(1, 1, "missing"), epoch, basis);
        queued.preparation = Preparation::Initial;
        let mut barrier = None;
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        for expected in [Preparation::Refreshed, Preparation::Pinned] {
            queued.prefetched = None;
            stage_batch(&mut writer, &mut staged, &mut joined, vec![queued], &mut barrier).await;
            assert!(staged.is_empty());
            Refresh::ready(&mut barrier).await;
            queued = Refresh::pop(&mut barrier).unwrap();
            assert!(queued.preparation == expected);
        }
        writer.seat.phase.writer_mut().unwrap().pipeline.next_generation();
        stage_batch(&mut writer, &mut staged, &mut joined, vec![queued], &mut barrier).await;
        assert!(reply.await.unwrap().unwrap_err().is(&Kind::Conflict(ConflictKind::GenerationEnded)));
        assert!(barrier.is_none());
        assert!(staged.is_empty());
        assert_eq!(writer.seat.phase.writer().unwrap().next, next);
    }

    #[tokio::test]
    async fn a_read_miss_only_consumes_the_visited_prefix_and_renews_all_stamps() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (mut first, _a) = work(put(1, 1, "miss"), epoch, basis);
        let (mut last, _b) = work(put(2, 2, "tail"), epoch, basis);
        for item in [&mut first, &mut last] {
            item.preparation = Preparation::Initial;
            item.prefetched = Some(writer.writes().prefetch_at_snapshot(&item.request, &item.claims).await.unwrap());
        }
        let first_reads = &mut first.prefetched.as_mut().unwrap().reads;
        *first_reads = ReadSet::empty(first_reads.cut());
        cell.at(10_000);
        let tail = last.prefetched.as_mut().unwrap();
        let mark = tail.mark;
        tail.witness = Some(writer.db_log.seat().unwrap().prepare_witness().await.unwrap());
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let suffix = stage_distinct_batch(&mut writer, &mut staged, &mut joined, vec![first, last]).await;
        assert!(staged.is_empty());
        assert_eq!(suffix.works.len(), 2);
        assert!(suffix.repair.as_ref().is_some_and(|repair| !repair.missing.is_empty()));
        assert!(suffix.works[0].prefetched.is_none());
        assert!(suffix.works[1].prefetched.as_ref().unwrap().witness.is_some());
        cell.at(20_000);
        let mut barrier = None;
        defer_reads(&writer, &mut barrier, suffix);
        let mut resumed = Vec::new();
        while barrier.is_some() {
            if matches!(barrier, Some(Submission::Refresh(_))) { Refresh::ready(&mut barrier).await; }
            resumed.push(Refresh::pop(&mut barrier).unwrap());
        }
        assert_eq!(resumed.len(), 2);
        let tail = resumed[1].prefetched.as_mut().unwrap();
        assert_eq!(tail.mark, mark);
        let stamp = tail.witness.take().unwrap();
        let time = writer.seat.phase.serving().unwrap().keeper_time.consume(stamp).unwrap();
        assert_eq!(time.lower(), Timestamp(20_000));
        stage_batch(&mut writer, &mut staged, &mut joined, resumed, &mut barrier).await;
        assert_eq!(staged.len(), 1);
        Refresh::ready(&mut barrier).await;
        let tail = Refresh::pop(&mut barrier).unwrap();
        assert!(tail.preparation == Preparation::Pinned);
        assert!(tail.prefetched.as_ref().unwrap().witness.is_some());
        stage_batch(&mut writer, &mut staged, &mut joined, vec![tail], &mut barrier).await;
        assert_eq!(staged.len(), 2);
        assert!(barrier.is_none());
    }

    #[tokio::test]
    async fn a_refresh_cohort_has_finite_membership_and_one_interval() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let cohort = RefreshCohort::new(writer.db_log.seat().cloned(), 2);
        let clock = &writer.seat.phase.serving().unwrap().keeper_time;
        cell.at(10_000);
        let first = cohort.witness().await.unwrap();
        cell.at(20_000);
        let second = cohort.witness().await.unwrap();
        assert!(cohort.witness().await.is_none());
        assert_eq!(clock.consume(first).unwrap().upper(), Timestamp(10_000));
        assert_eq!(clock.consume(second).unwrap().upper(), Timestamp(10_000));
    }

    #[test]
    fn refill_requires_publication_and_stops_at_the_turn_budget() {
        let mut intake = Intake::new(8, 3, &Turn::Foreground(None));
        assert_eq!(intake.limit(0), 8);
        assert_eq!(intake.limit(8), 0);
        intake.published = 2;
        assert_eq!(intake.limit(8), 2);
        intake.published = 18;
        assert_eq!(intake.limit(23), 1);
        assert_eq!(intake.limit(24), 0);
    }

    #[test]
    fn maintenance_turn_never_recycles_and_one_slot_cannot_split() {
        let mut intake = Intake::new(5, 2, &Turn::BeforePublication);
        assert_eq!(intake.limit(0), 5);
        intake.published = 3;
        assert_eq!(intake.limit(3), 2);
        assert_eq!(intake.limit(5), 0);
        assert_eq!(Intake::new(1, 16, &Turn::Foreground(None)).limit(0), 1);
        assert_eq!(Intake::new(64, 1, &Turn::Foreground(None)).limit(0), 64);
    }

    #[test]
    fn burst_retries_busy_after_one_landing_but_drains_after_a_refusal() {
        assert!(SendGate::Busy.after_landing(2) == SendGate::Open);
        assert!(SendGate::Drain.after_landing(1) == SendGate::Drain);
        assert!(SendGate::Drain.after_landing(0) == SendGate::Open);
    }

    #[tokio::test]
    async fn burst_charges_replayed_receipts_even_without_an_append() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "original");
        writer.apply_transaction(&request).await.unwrap();
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (first, _reply) = work(request.clone(), epoch, basis);
        let (second, _second_reply) = work(request.clone(), epoch, basis);
        let (third, _third_reply) = work(request, epoch, basis);
        let (input, mut receive) = mpsc::channel(2);
        let (_control, controls) = mpsc::channel(1);
        input.try_send(Submission::Write(second)).unwrap();
        input.try_send(Submission::Write(third)).unwrap();
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let admitted = stage_ready(&mut writer, &mut staged, &mut joined, &mut receive, &mut None, &controls, first, 2).await;
        assert_eq!(admitted, 2);
        assert!(staged.is_empty());
        assert_eq!(receive.len(), 1);
    }

    #[tokio::test]
    async fn burst_groups_arrivals_during_decision_up_to_the_first_barrier() {
        use std::sync::Mutex;

        struct Arrivals {
            input: mpsc::Sender<Submission>,
            queued: Mutex<Vec<Submission>>,
        }

        #[async_trait::async_trait]
        impl crate::CensusFenceReader for Arrivals {
            async fn read(&self, _: &rtdb_store::register::Cell, _: Db) -> Result<Option<i64>> {
                for submission in self.queued.lock().unwrap().drain(..) {
                    self.input.try_send(submission).unwrap();
                }
                Ok(None)
            }
        }

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (first, first_reply) = work(put(1, 1, "first"), epoch, basis);
        let (second, second_reply) = work(put(2, 2, "second"), epoch, basis);
        let (third, mut third_reply) = work(put(3, 3, "third"), epoch, basis);
        let (input, mut receive) = mpsc::channel(3);
        let (_control, mut controls) = mpsc::channel(1);
        writer.options.census_fence_reader = Some(Arc::new(Arrivals {
            input,
            queued: Mutex::new(vec![
                Submission::Write(second),
                Submission::Flush(oneshot::channel().0),
                Submission::Write(third),
            ]),
        }));
        let status = Observations {
            status: watch::channel(WriterStatus::of(&writer)).0,
            fresh: Arc::new(Mutex::new(None)),
            snapshot: watch::channel(None).0,
        };
        let mut revocations = RevocationPoll::new(writer.monotonic().now());
        let mut barrier = None;
        burst(&mut writer, &status, &mut receive, &mut barrier, &mut controls, &mut None, &mut revocations, first, Turn::Foreground(None)).await;

        assert!(matches!(barrier, Some(Submission::Flush(_))));
        assert!(matches!(third_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert!(matches!(receive.try_recv(), Ok(Submission::Write(_))));
        use crate::pipeline::cut_evidence::HomeFrameLookup;
        let first = first_reply.await.unwrap().unwrap().0.basis;
        let second = second_reply.await.unwrap().unwrap().0.basis;
        assert_eq!(second.position(), first.position() + 1);
        let view = writer.write_view();
        let first_frame = view.original_home_frame(first, view.cut_lsn(first.version()).unwrap(), HomeFrameLookup::Acknowledged)
            .await.unwrap().unwrap();
        let second_frame = view.original_home_frame(second, view.cut_lsn(second.version()).unwrap(), HomeFrameLookup::Acknowledged)
            .await.unwrap().unwrap();
        assert_eq!(first_frame.witness, second_frame.witness);
    }

    #[tokio::test]
    async fn a_queued_group_replays_a_retained_receipt_after_the_basis_ends() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "once");
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let pipeline = &writer.seat.phase.writer().unwrap().pipeline;
        let old_basis = pipeline.generation();
        let applied = writer.apply_serial_transaction(&request, TransactionOrder::Bound { epoch }, Some(old_basis))
            .await.unwrap().receipt;
        let pipeline = &mut writer.seat.phase.writer_mut().unwrap().pipeline;
        pipeline.next_generation();
        let current_basis = pipeline.generation();
        let (current, current_reply) = work(request.clone(), epoch, current_basis);
        let (ended, ended_reply) = work(request, epoch, old_basis);
        let (fresh, mut fresh_reply) = work(put(2, 2, "fresh"), epoch, current_basis);
        let (vacant, vacant_reply) = work(put(3, 3, "refused"), epoch, old_basis);
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();

        stage_batch(&mut writer, &mut staged, &mut joined, vec![current, ended, fresh, vacant], &mut None).await;

        let expected = Receipt { replayed: true, ..applied };
        assert_eq!(current_reply.await.unwrap().unwrap().0, expected);
        assert_eq!(ended_reply.await.unwrap().unwrap().0, expected);
        let refusal = vacant_reply.await.unwrap().unwrap_err();
        assert!(refusal.is(&Kind::Conflict(ConflictKind::GenerationEnded)));
        assert!(refusal.prior_use_unknown());
        assert!(matches!(fresh_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert_eq!(staged.len(), 1);
        assert_eq!(writer.head().cut().basis, expected.basis);
    }

    #[tokio::test]
    async fn a_write_retries_the_recovery_an_earlier_interrupted_publication_left_unfinished() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let interrupted = writer.seat.phase.writer().unwrap().pipeline.generation();
        writer.seat.phase.set_mode(crate::pipeline::seat::WriterMode::Recovering);
        assert!(writer.authority().is_err());
        let (queued, reply) = work(put(1, 1, "decided before recovery"), epoch, interrupted);
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();

        stage_batch(&mut writer, &mut staged, &mut joined, vec![queued], &mut None).await;

        assert!(!writer.seat.phase.recovering());
        assert!(writer.authority().is_ok());
        let refusal = reply.await.unwrap().unwrap_err();
        assert!(refusal.is(&Kind::Conflict(ConflictKind::GenerationEnded)), "{refusal:?}");
        assert!(refusal.prior_use_unknown());
        let current = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (retried, mut retried_reply) = work(put(1, 1, "decided before recovery"), epoch, current);
        stage_batch(&mut writer, &mut staged, &mut joined, vec![retried], &mut None).await;
        assert_eq!(staged.len(), 1);
        assert!(matches!(retried_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    }

    #[tokio::test]
    async fn a_queued_retry_joins_the_original_decision_after_the_basis_ends() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let request = put(1, 1, "once");
        let (original, original_reply) = work(request.clone(), epoch, basis);
        let (mut retry, mut retry_reply) = work(request, epoch, basis);
        retry.prefetched = Some(writer.writes().prefetch_at_snapshot(&retry.request, &retry.claims).await.unwrap());
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();

        stage_batch(&mut writer, &mut staged, &mut joined, vec![original], &mut None).await;
        assert_eq!(staged.len(), 1);
        writer.seat.phase.writer_mut().unwrap().pipeline.next_generation();
        stage_batch(&mut writer, &mut staged, &mut joined, vec![retry], &mut None).await;
        assert_eq!(staged.len(), 1);
        assert_eq!(joined.len(), 1);
        assert!(joined.0.values().flatten().all(|work| work.prefetched.is_none()));
        assert!(matches!(retry_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));

        let Staged { work, write } = staged.pop_front().unwrap();
        let authority = writer.authority().unwrap();
        let (_, receipts) = writer.writes().commit_one(authority, write).await.unwrap();
        let [applied]: [Receipt; 1] = receipts.try_into().unwrap();
        joined.answer(&writer, work, Ok(applied.clone())).await;

        assert_eq!(original_reply.await.unwrap().unwrap().0, applied);
        assert_eq!(retry_reply.await.unwrap().unwrap().0, Receipt { replayed: true, ..applied });
    }
}
