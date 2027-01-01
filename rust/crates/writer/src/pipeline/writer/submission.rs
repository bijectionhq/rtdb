//! Orders queued submissions, stages distinct requests and settles exact append groups.

use super::*;
use {rtdb_value::outcome::OutcomeEffect, rtdb_domain::retry_identity::RetryIdentity};
use super::route_step::{Route, Standing, route};
use super::stages::{Published, queue};
#[cfg(test)]
use super::stages::{reply, sparse};
use super::submission_time::{BurstTime, FrontierEvent};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod burst_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod burst_stage;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod group_budget;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod intake_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_span;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission_w41_step;
use burst_stage::BurstStage;
use group_budget::{GroupBudget, Intake, estimate_bytes};
use burst_step::{Ended, holds_none, retry_step, write_state};
#[cfg(test)]
use burst_step::SendGate;
use receipt_span::Examined;
use submission_w29_step::{Seal, first_window, gives_way, spent};

pub(super) type Staged = queue::Staged<Work, Append>;

impl QueuedWrite {
    pub(super) fn batchable(&self) -> bool {
        intake_step::joins_burst(
            self.request.uses_erasure(), self.request.validates_only(), self.request.ticket().is_some(),
        )
    }
}

/// One batch of a burst in flight (Logkeeper API-v1 §5.4): the writes it carries, in position order, and its outcome.
struct InFlight {
    waiters: Vec<Work>,
    writer_epoch: AppendAuthority,
    sent: Sent,
    sent_at: Tick,
    through: Lsn,
    bytes: u64,
}

/// What one writer has in flight at most. A batch is sent only while both bounds have room, and one batch may pass the bytes.
pub(in crate::pipeline) struct AppendWindow {
    pub(in crate::pipeline) batches: usize,
    pub(in crate::pipeline) bytes: u64,
}

pub(in crate::pipeline) const APPEND_WINDOW: AppendWindow = AppendWindow { batches: 8, bytes: 4 * rtdb_log::MAX_APPEND_BYTES as u64 };

impl AppendWindow {
    fn has_room(&self, batches: usize, bytes: u64) -> bool { burst_step::has_room(batches, bytes, self.batches, self.bytes) }
}

fn flight_bytes(flight: &VecDeque<InFlight>) -> u64 {
    flight.iter().map(|batch| batch.bytes).fold(0u64, u64::saturating_add)
}

/// One group encoding and validating off the writer actor while earlier batches are in flight.
/// Waiters stay on the actor so cancellation on failure settles them in exact submission order.
struct Preparing {
    waiters: Vec<Work>,
    through: Lsn,
    started: Tick,
    task: AbortOnDropHandle<(Authority, std::result::Result<Prepared, AttemptError>)>,
}

fn submitted(flight: &VecDeque<InFlight>) -> Option<(WriterEpoch, Lsn)> {
    flight.back().map(|batch| (batch.writer_epoch.epoch, batch.through))
}

impl<A, P, W, E> BurstStage<A, P, W, E> {
    fn authority_mut(&mut self) -> Option<&mut A> {
        match self {
            Self::Ready { authority, .. } => Some(authority),
            Self::Idle | Self::Preparing { .. } | Self::Stopped { .. } => None,
        }
    }

    fn preparing_mut(&mut self) -> Option<&mut P> {
        match self {
            Self::Preparing { preparing, .. } => Some(preparing),
            Self::Idle | Self::Ready { .. } | Self::Stopped { .. } => None,
        }
    }

    #[cfg(test)]
    fn pending_waiter_count(&self, preparing_waiters: impl Fn(&P) -> usize) -> usize {
        match self {
            Self::Idle | Self::Ready { .. } => 0,
            Self::Preparing { preparing, .. } => preparing_waiters(preparing),
            Self::Stopped { waiters, .. } => waiters.len(),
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
            Self::Foreground(Some(cut)) => cut.is_finished(),
            Self::Foreground(None) => {
                // This hint can only stop intake. The writer reacquires settlement after the burst.
                let Some(state) = database.seat.phase.prefix() else { return true };
                database.flush_start(state, super::super::flush::Trigger::Policy).is_some()
            }
        }
    }
}

/// Soft byte bound per submit group, keeping groups below Logkeeper's 4 MiB `APPEND_BYTES`.
const MAX_GROUP_BYTES: u64 = 2 * 1024 * 1024;

impl Turn<'_> {
    /// What a burst of this turn may take in, over a pipeline of `depth` groups.
    fn intake(&self, capacity: usize, depth: usize) -> Intake {
        let is_before = matches!(self, Self::BeforePublication);
        Intake::over(capacity, submission_step::turn_intake_depth(is_before, depth))
    }
}

/// Count the submitted work even after the prefetched proof is consumed.
/// Both branches can require reads, while applying either is still one transaction.
fn mutations(request: &GuardedWrite) -> u64 {
    if let Some((_, submit)) = request.adapter_submit() {
        return intake_step::mutation_cost(submit.decision_records());
    }
    use rtdb_tx::transact::RowEffect;
    let records = request.then.rows.iter().chain(&request.otherwise.rows).map(|effect| match effect {
        RowEffect::Put { rows, .. } => rows.len(),
        RowEffect::Delete { ids, .. } | RowEffect::Erase { ids, .. } => ids.len(),
        RowEffect::DeletePlaced { rows, .. } | RowEffect::ErasePlaced { rows, .. } => rows.len(),
    }).fold(0usize, usize::saturating_add);
    intake_step::mutation_cost(records)
}

impl Staged {
    fn estimated_cost(&self) -> (u64, u64) {
        let count = mutations(&self.work.request);
        let requested = self.write.transaction().and_then(|tx| tx.requested_bytes());
        (estimate_bytes(count, requested.map(|bytes| bytes as u64)), count)
    }
}

impl GroupBudget {
    fn open(database: &WriterCore, staged: &VecDeque<Staged>) -> Self {
        let mut budget = Self::of(MAX_GROUP_BYTES, database.flush_cut.flow.mutation_limit());
        for item in staged {
            let (bytes, count) = item.estimated_cost();
            budget.charge(bytes, count);
            if budget.full() { break; }
        }
        budget
    }

    fn admit(&mut self, work: &QueuedWrite) {
        let count = mutations(&work.request);
        let canonical = work.prefetched.as_ref().and_then(|p| p.resolved.as_ref())
            .and_then(|resolved| resolved.admission_bytes(&work.request));
        self.charge(estimate_bytes(count, canonical), count);
    }
}

/// Decides a bounded stream of batchable writes starting with `first`, in decision order on
/// the speculative head, and keeps several of their batches in flight (Logkeeper API-v1 §5.4): each batch claims its
/// positions when it is sent, in position order, and is published when it lands, oldest first, each write answered
/// with its own receipt.
///
/// - The writer bounds the batches in flight ([`APPEND_WINDOW`]). The log itself waits for room, and takes them in order.
/// - A batch that found the log at a roll is sealed again for the new generation, with every batch behind it.
/// - When a batch fails, every later batch in flight fails behind it. If the log holds none of them, they are sent
///   again from the first one's position, as prepared: after a roll always, and after another refusal once per burst. A batch
///   refused meanwhile is sent after them. Otherwise each later batch's writes are withdrawn (definite) or unknown,
///   and the writer recovers once, settles every claim, and appends again after the end of the log.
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
    let pipeline_depth = APPEND_WINDOW.batches;
    let clock = database.monotonic();
    let started = clock.now();
    let mut time = BurstTime::default();
    let before = database.write_state.unpublished.unpublished();
    drive(database, status, input, barrier, controls, pending, revocations, first, turn, pipeline_depth, &mut time).await;
    // Every write of the burst returned. Control work goes first, and a successor resolves what this writer leaves.
    if pending.is_none() && Box::pin(database.erasure_work().resolve_after_burst()).await {
        status.publish(database);
    }
    #[cfg(feature = "test-support")]
    drop(database.write_state.observe_pair.take());
    let elapsed = clock.now().saturating_duration_since(started);
    let after = database.write_state.unpublished.unpublished();
    database.flush_cut.flow.observe_turn(after.saturating_sub(before), elapsed);
    time.report(&database.options.database, elapsed, pipeline_depth);
}

/// The actor has already published. A missing or misdirected answer cannot certify non-application.
pub(super) fn applied_receipt(
    key: &RetryIdentity, position: Lsn, receipts: Published,
) -> Result<Answer> {
    receipts.only(key, position).ok_or_else(missing_receipt)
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
    let depth = intake_step::nonempty_window(pipeline_depth);
    // A request sent to side refresh may own no unpublished reservation yet.
    // Bind the entire resident population, including those requests, to the
    // opening byte window. Only successful publication renews a resident slot.
    let resident = intake_step::nonempty_window(decision_window(database, capacity));
    let mut intake = turn.intake(resident, depth);
    let mut staged = VecDeque::new();
    let mut joined = JoinedRetries::default();
    let mut side = SideRefresh::default();
    let mut admitted = 0usize;
    let mut pending_first: Option<(Work, usize, Tick)> = Some((first, intake.limit(0), deciding));
    let mut stage: BurstStage<Authority, Preparing, Work, AttemptError> = BurstStage::Idle;
    // Batches prepared and not claimed yet, in position order: refused behind others, or sent again after a failure.
    let mut unclaimed: VecDeque<(Vec<Work>, Prepared)> = VecDeque::new();
    let mut flight: VecDeque<InFlight> = VecDeque::new();
    let mut resent = false;
    let mut input_open = true;
    let mut controls_open = true;
    loop {
        if let Some((first, first_limit, deciding)) = pending_first.take() {
            // Charge intake, including joins, immediate answers and refusals, exactly once per ordered submission.
            admitted += stage_ready(database, &mut staged, &mut joined, input, barrier, controls, first, first_limit, &mut side).await;
            time.stage(clock.now() - deciding, admitted - time.admitted);
            publish_decided(database, status, &mut staged);
            FrontierEvent::Decided.report(database, submitted(&flight));
        }
        while stage.can_dispatch(flight.len(), pipeline_depth) && APPEND_WINDOW.has_room(flight.len(), flight_bytes(&flight)) {
            // A record the decision stage appended on its own moved the log past the authority kept from the last landing.
            if intake_step::append_idle(!flight.is_empty(), !unclaimed.is_empty())
                && let (Some(authority), Some(front)) = (stage.authority(), staged.front())
                && authority.next != front.write.at
            {
                stage.clear_to_idle();
            }
            if stage.is_idle() {
                let Some(front) = staged.front() else { break };
                match database.write_view().append_authority(front.write.entry.epoch) {
                    Ok(fresh) => stage.acquire(fresh),
                    Err(error) => {
                        stage.stop(Vec::new(), AttemptError::Local(error));
                        break;
                    }
                }
            }
            let (waiters, batch) = match unclaimed.pop_front() {
                Some(unclaimed) => unclaimed,
                None => {
                    if staged.is_empty() { break; }
                    let Some((waiters, writes, through)) = queue::drain(
                        &mut staged, capacity, MAX_GROUP_BYTES, Append::stamp, |item| item.estimated_cost().0,
                    ) else {
                        stage.stop(Vec::new(), AttemptError::Local(order_error("No positive append interval fits the staged head")));
                        break;
                    };
                    let preparing_at = clock.now();
                    if !flight.is_empty() {
                        let lent = stage.start_preparing(|mut auth| {
                            let task = AbortOnDropHandle::new(rtdb_effects::task::spawn(async move {
                                let prepared = auth.prepare(writes).await;
                                (auth, prepared)
                            }));
                            Preparing { waiters, through, started: preparing_at, task }
                        });
                        #[allow(clippy::unreachable, reason = "The burst holds an authority here. Without it nothing says what may be sent, so the writer must stop.")]
                        if !lent { unreachable!("a group is prepared under an authority"); }
                        break;
                    }
                    let Some(auth) = stage.authority_mut() else {
                        stage.stop(waiters, AttemptError::Local(order_error("The burst holds no append authority")));
                        break;
                    };
                    let prepared = auth.prepare(writes).await;
                    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                        through = through.0, group_size = waiters.len(), batches_in_flight = flight.len(), pipeline_depth,
                        prepare_us = clock.now().duration_since(preparing_at).as_secs_f64() * 1_000_000.0);
                    match prepared {
                        Ok(batch) => (waiters, batch),
                        Err(error) => {
                            stage.stop(waiters, error);
                            break;
                        }
                    }
                }
            };
            let through = batch.cut.through;
            let encoded_group_bytes = batch.charge();
            if tracing::event_enabled!(target: "rtdb::writer::commit", tracing::Level::DEBUG) {
                tracing::debug!(target: "rtdb::writer::commit", encoded_group_bytes,
                    in_flight_byte_budget = APPEND_WINDOW.bytes, pending_groups = flight.len() as u64);
            }
            #[cfg(feature = "test-support")]
            #[allow(clippy::indexing_slicing, reason = "The condition counts two members in both lists.")]
            if let Some(observe) = database.write_state.observe_pair.take()
                && waiters.len() == 2 && batch.records.len() == 2
            {
                let _ = observe.send(std::array::from_fn(|i| PreparedMember {
                    key: waiters[i].request.key.clone(),
                    position: batch.records[i].at,
                    commitment: batch.records[i].digest,
                    retained_charge: batch.member_charge(i),
                }));
            }
            let submitting = clock.now();
            let Some(authority) = stage.authority() else {
                stage.stop(waiters, AttemptError::Local(order_error("The burst holds no append authority")));
                break;
            };
            let writer_epoch = authority.writer_epoch;
            let sending = authority.send(batch).await;
            match sending {
                Sending::Sent(sent) => {
                    let group_size = waiters.len();
                    time.sent(group_size, flight.len() + 1);
                    let sent_at = clock.now();
                    if tracing::event_enabled!(target: "rtdb::writer::burst", tracing::Level::DEBUG) {
                        let oldest = waiters.iter().filter_map(|work| work.timing?.ready()).min();
                        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                            through = through.0, group_size, submit_us = (sent_at - submitting).as_micros() as u64,
                            decided_to_submit_us = oldest.map(|at| submitting.saturating_duration_since(at).as_micros() as u64));
                    }
                    flight.push_back(InFlight { waiters, writer_epoch, sent, sent_at, through, bytes: encoded_group_bytes });
                    FrontierEvent::Submitted.report(database, submitted(&flight));
                    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                        through = through.0, group_size, batches_in_flight = flight.len(), pipeline_depth);
                }
                Sending::Refused(error, Some(batch)) => {
                    stage.on_send_refused(waiters, *batch, error, !flight.is_empty(), &mut unclaimed);
                    break;
                }
                Sending::Refused(error, None) => {
                    stage.stop(waiters, error);
                    break;
                }
            }
        }
        debug_assert!(stage.agrees(flight.len(), unclaimed.len()), "the stage of a burst agrees with what is in flight");
        if flight.is_empty() {
            if let Some((waiters, error)) = stage.take_stopped() {
                status.snapshot.send_replace(None);
                withdraw_unclaimed(&mut joined, &mut unclaimed);
                abort_burst(database, status, &mut staged, &mut joined, &mut flight, &mut unclaimed, &mut side, Vec::new(), waiters, error, time, clock.as_ref()).await;
                return;
            }
            if intake_step::burst_drained(
                stage.is_preparing(), !unclaimed.is_empty(), !staged.is_empty(), !side.is_empty(),
            ) {
                joined.release(database).await;
                joined.withdraw_held();
                return;
            }
            // Nothing is in flight, so what waits is sent now.
            if !unclaimed.is_empty() { continue; }
        }
        let limit = if intake_step::intake_open(
            stage.allows_intake(), pending.is_some(), barrier.is_some(), !side.held.is_empty(),
        )
            && !turn.yield_due(database) && !GroupBudget::open(database, &staged).full() && database.takes_group()
        {
            decision_window(database, intake.limit(admitted))
        } else { 0 };
        let waiting = clock.now();
        enum BurstWake {
            Landed(std::result::Result<Appended, AppendFailed>),
            SideBatch(Vec<Work>, Tick),
            Continue,
        }
        let wake = tokio::select! {
            biased;
            landed = async {
                match flight.front_mut() {
                    Some(front) => (&mut front.sent).await,
                    None => std::future::pending().await,
                }
            } => BurstWake::Landed(landed),
            prepared = async {
                match stage.preparing_mut() {
                    Some(preparing) => (&mut preparing.task).await,
                    None => std::future::pending().await,
                }
            }, if stage.is_preparing() => {
                time.quorum += clock.now() - waiting;
                #[allow(clippy::expect_used, reason = "The task that just ended is the one this stage holds. Without it the prepared writes have no callers, so the writer must stop.")]
                let (Preparing { waiters, through, started, .. }, gate) = stage.take_preparing().expect("checked preparing");
                let group_size = waiters.len();
                let outcome = match prepared {
                    Ok(result) => Ok(result),
                    Err(_) => Err(AttemptError::Local(pipeline_closed())),
                };
                if outcome.is_ok() {
                    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                        through = through.0, group_size, batches_in_flight = flight.len(), pipeline_depth,
                        prepare_us = clock.now().duration_since(started).as_secs_f64() * 1_000_000.0);
                }
                stage.finish_preparing(gate, waiters, outcome, &mut unclaimed);
                BurstWake::Continue
            }
            (epoch, observation) = revocations.next(database), if pending.is_none() && barrier.is_none() => {
                time.quorum += clock.now() - waiting;
                *barrier = Some(Submission::RevocationPoll(epoch, observation));
                BurstWake::Continue
            }
            control = controls.recv(), if controls_open && pending.is_none() => {
                time.quorum += clock.now() - waiting;
                controls_open = control.is_some();
                *pending = control;
                BurstWake::Continue
            }
            queued = side.ready(), if stage.allows_intake() && !side.is_empty() => {
                let deciding = clock.now();
                time.quorum += deciding - waiting;
                if queued.is_empty() {
                    side.start_pending(database);
                    BurstWake::Continue
                } else {
                    BurstWake::SideBatch(queued, deciding)
                }
            }
            submission = input.recv(), if input_open
                && limit > 0 && !database.row_expiry_delay().is_some_and(|delay| delay.is_zero()) => {
                let deciding = clock.now();
                time.quorum += deciding - waiting;
                classify_submission(submission, &side, barrier, &mut pending_first, limit, deciding, &mut input_open);
                BurstWake::Continue
            }
        };
        let landed = match wake {
            BurstWake::Landed(landed) => landed,
            BurstWake::SideBatch(queued, deciding) => {
                stage_batch_boxed(database, &mut staged, &mut joined, queued, &mut side).await;
                time.stage(clock.now() - deciding, 0);
                publish_decided(database, status, &mut staged);
                FrontierEvent::Decided.report(database, submitted(&flight));
                continue;
            }
            BurstWake::Continue => continue,
        };
        let landed_at = clock.now();
        // Preserve the claimed extent even when this is the last batch or a failure drains the FIFO.
        let claimed = submitted(&flight);
        #[allow(clippy::expect_used, reason = "The wait above polled the front batch, and nothing took it since. A landing of no batch leaves the log ahead of the writer, so it must stop.")]
        let InFlight { waiters, writer_epoch, sent_at, through, .. } = flight.pop_front().expect("the batch that landed");
        time.quorum += landed_at - waiting;
        time.settled(sent_at, landed_at);
        stage.on_landing(flight.len());
        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
            through = through.0, group_size = waiters.len(), batches_in_flight = flight.len(), pipeline_depth, landed_ok = landed.is_ok(),
            send_to_land_us = landed_at.duration_since(sent_at).as_secs_f64() * 1_000_000.0,
            log_wait_us = landed_at.duration_since(waiting).as_secs_f64() * 1_000_000.0);
        let Appended { accepted, .. } = match landed {
            Ok(appended) => appended,
            Err(failed) => {
                if handle_append_failure(
                    database, status, &mut stage, &mut staged, &mut joined, &mut unclaimed, &mut flight, &mut side,
                    waiters, failed, claimed, &mut resent, time, clock.as_ref(),
                ).await {
                    continue;
                }
                return;
            }
        };
        let publication = match LoggedGroup::confirm(writer_epoch, accepted, waiters, through) {
            Ok(logged) => {
                FrontierEvent::QuorumConfirmed(writer_epoch.epoch, through).report(database, claimed);
                let publishing = clock.now();
                publish_staged_burst_boxed(database, logged).await.map(|(waiters, applied)| (waiters, applied, publishing))
            }
            Err(failure) => Err(failure),
        };
        let (waiters, applied, publishing) = match publication {
            Ok(result) => result,
            Err((waiters, error)) => {
                status.snapshot.send_replace(None);
                let pending_waiters = stage.drain_pending_waiters(|prep| prep.waiters);
                abort_burst(database, status, &mut staged, &mut joined, &mut flight, &mut unclaimed, &mut side, pending_waiters, waiters, AttemptError::Unresolved(error), time, clock.as_ref()).await;
                return;
            }
        };
        let mut answers = applied.slots();
        status.publish(database);
        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
            through = through.0, group_size = waiters.len(), batches_in_flight = flight.len(), pipeline_depth,
            publish_us = clock.now().duration_since(publishing).as_secs_f64() * 1_000_000.0);
        FrontierEvent::Applied(writer_epoch.epoch).report(database, submitted(&flight));
        if intake_step::append_idle(!flight.is_empty(), !unclaimed.is_empty()) {
            // Nothing of this authority's is in flight: refresh against the published head and keep the interests.
            if let Some(auth) = stage.authority_mut() && auth.refresh_published(database.write_view()).is_err() {
                stage.clear_to_idle();
            }
        }
        let replying = clock.now();
        intake.publish(waiters.len());
        for work in waiters {
            let key = work.key();
            let result = answers.answer(&key.key).ok_or_else(missing_receipt);
            let QueuedWrite { origin, timing, .. } = *work;
            joined.answer_parts(database, key, origin, timing, result).await;
        }
        joined.release(database).await;
        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
            through = through.0, reply_group_us = (clock.now() - replying).as_micros() as u64);
    }
}

#[inline(never)]
fn publish_staged_burst_boxed<'a>(
    database: &'a mut WriterCore,
    logged: LoggedGroup,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = std::result::Result<(Vec<Work>, Published), (Vec<Work>, Anomaly)>> + Send + 'a>> {
    Box::pin(async move { database.writes().publish_staged_burst(logged).await })
}

#[inline(never)]
fn stage_batch_boxed<'a>(
    database: &'a mut WriterCore,
    staged: &'a mut VecDeque<Staged>,
    joined: &'a mut JoinedRetries,
    queued: Vec<Work>,
    side: &'a mut SideRefresh,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(stage_batch(database, staged, joined, queued, side))
}

#[inline(never)]
fn classify_submission(
    submission: Option<Submission>,
    side: &SideRefresh,
    barrier: &mut Option<Submission>,
    pending_first: &mut Option<(Work, usize, Tick)>,
    limit: usize,
    deciding: Tick,
    input_open: &mut bool,
) {
    let Some(submission) = submission else {
        *input_open = false;
        return;
    };
    match submission {
        Submission::Write(work) if begins_batch(side, &work) => *pending_first = Some((work, limit, deciding)),
        submission => *barrier = Some(submission),
    }
}

/// Whether a batch may begin with `work`. While a refresh runs, only a write that may pass it does.
fn begins_batch(side: &SideRefresh, work: &QueuedWrite) -> bool { (side.is_empty() || can_bypass(work)) && work.batchable() }

/// Waits for what the log says of one batch in flight, and answers the failure where it did not land.
async fn quorum_failure(
    sent: Sent, sent_at: Tick, time: &mut BurstTime, clock: &dyn bijection_effects::Monotonic,
) -> Option<AppendFailed> {
    let waiting = clock.now();
    let failed = sent.await.err();
    let observed = clock.now();
    time.quorum += observed - waiting;
    time.settled(sent_at, observed);
    failed
}

fn committed_behind_failure() -> AppendFailed {
    AppendFailed::Unknown(AttemptError::Local(order_error("A batch committed behind one that failed")))
}

/// Whether one of the batches did not fit the log's segment, and goes again under the next generation.
fn holds_rolled(failures: &[(Vec<Work>, AppendFailed)]) -> bool {
    failures.iter().any(|(_, failed)| matches!(failed, AppendFailed::Rolled(_)))
}

/// Puts the batches that the log does not hold ahead of those that were prepared behind them, in position order.
fn requeue(unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>, failures: Vec<(Vec<Work>, AppendFailed)>) {
    for (waiters, failed) in failures.into_iter().rev() {
        if let AppendFailed::Definite { batch, .. } | AppendFailed::Rolled(batch) = failed {
            unclaimed.push_front((waiters, *batch));
        }
    }
}

/// Abandons in-flight/pending/side work and fails the burst on a cold error path.
#[cold]
#[allow(clippy::too_many_arguments)]
fn abort_burst<'a>(
    database: &'a mut WriterCore,
    status: &'a Observations,
    staged: &'a mut VecDeque<Staged>,
    joined: &'a mut JoinedRetries,
    flight: &'a mut VecDeque<InFlight>,
    unclaimed: &'a mut VecDeque<(Vec<Work>, Prepared)>,
    side: &'a mut SideRefresh,
    pending_waiters: Vec<Work>,
    waiters: Vec<Work>,
    error: AttemptError,
    time: &'a mut BurstTime,
    clock: &'a dyn bijection_effects::Monotonic,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        if submission_step::abort_needs_abandon(flight.is_empty(), unclaimed.is_empty(), pending_waiters.is_empty()) {
            abandon(joined, flight, unclaimed, pending_waiters, time, clock).await;
        }
        side.withdraw().await;
        fail(database, status, staged, joined, waiters, error).await;
    })
}

async fn drain_failed_appends(
    database: &WriterCore, flight: &mut VecDeque<InFlight>, waiters: Vec<Work>, failed: AppendFailed,
    claimed: Option<(WriterEpoch, Lsn)>, time: &mut BurstTime, clock: &dyn bijection_effects::Monotonic,
) -> (Vec<(Vec<Work>, AppendFailed)>, Vec<Ended>) {
    // Every later batch in flight fails behind it, in position order.
    let mut failures = vec![(waiters, failed)];
    while let Some(InFlight { waiters, sent, sent_at, .. }) = flight.pop_front() {
        let failed = match quorum_failure(sent, sent_at, time, clock).await {
            Some(failed) => failed,
            None => committed_behind_failure(),
        };
        failures.push((waiters, failed));
    }
    let ends: Vec<Ended> = failures.iter().map(|(_, failed)| ended(failed)).collect();
    if holds_none(&ends) {
        FrontierEvent::Rewound.report(database, submitted(flight));
    } else {
        FrontierEvent::Unknown.report(database, claimed);
    }
    (failures, ends)
}

fn adopt_generation(database: &WriterCore) {
    if let Some(seat) = database.db_log.seat() { seat.adopt_generation(); }
}

async fn reopen_after_refusal(
    database: &WriterCore, stage: &mut BurstStage<Authority, Preparing, Work, AttemptError>,
    unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>,
) {
    stage.reopen_gate();
    // Also before the writes are decided again: a task that still runs holds the room that they reserve anew.
    join_preparation(stage, unclaimed).await;
    // §2.10-H.15.1: nothing past the acknowledged end was appended; the re-sends below are new gated
    // sends, each checked again and raising the sent extent afresh (H.19 U3). A lease that cannot be
    // republished keeps its higher extent, which only delays a settle.
    if let Some(writer) = database.seat.phase.writer()
        && let Some(gate) = stage.authority().and_then(|authority| authority.hold_gate.as_ref())
            .or(writer.hold_gate.as_ref())
        && let Err(error) = gate.settle_recovered(rtdb_storage_encoding::coord::Lsn(writer.acknowledged.0)).await
    {
        tracing::warn!(code = error.code.name, "Could not republish the family hold lease after a definite refusal");
    }
}

async fn withdraw_failed_tail(
    status: &Observations, stage: &mut BurstStage<Authority, Preparing, Work, AttemptError>, joined: &mut JoinedRetries,
    unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>, side: &mut SideRefresh, failures: Vec<(Vec<Work>, AppendFailed)>,
) -> (Vec<Work>, AppendFailed) {
    let mut failures = failures.into_iter();
    #[allow(clippy::expect_used, reason = "The list starts with the batch that this call was given. Its failure decides the recovery, so it must not be lost.")]
    let (waiters, failed) = failures.next().expect("the batch that failed first");
    status.snapshot.send_replace(None);
    for (later, failed) in failures {
        let error = failed_behind(failed);
        for work in later {
            joined.fail(work, error.clone());
        }
    }
    for work in stage.drain_pending_waiters(|prep| prep.waiters) {
        joined.fail(work, withdrawn());
    }
    withdraw_unclaimed(joined, unclaimed);
    side.withdraw().await;
    (waiters, failed)
}

/// Handles a failed in-flight append batch: drains later in-flight batches, retries definite refusals
/// once per burst, or fails the burst cleanly. Returns `true` to continue the burst loop.
#[cold]
#[allow(clippy::too_many_arguments)]
fn handle_append_failure<'a>(
    database: &'a mut WriterCore,
    status: &'a Observations,
    stage: &'a mut BurstStage<Authority, Preparing, Work, AttemptError>,
    staged: &'a mut VecDeque<Staged>,
    joined: &'a mut JoinedRetries,
    unclaimed: &'a mut VecDeque<(Vec<Work>, Prepared)>,
    flight: &'a mut VecDeque<InFlight>,
    side: &'a mut SideRefresh,
    waiters: Vec<Work>,
    failed: AppendFailed,
    claimed: Option<(WriterEpoch, Lsn)>,
    resent: &'a mut bool,
    time: &'a mut BurstTime,
    clock: &'a dyn bijection_effects::Monotonic,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
    Box::pin(async move {
        let (failures, ends) = drain_failed_appends(database, flight, waiters, failed, claimed, time, clock).await;
        let rolled = holds_rolled(&failures);
        if let Some(next_resent) = retry_step(&ends, rolled, *resent, stage.is_stopped()) {
            if rolled { adopt_generation(database); }
            reopen_after_refusal(database, stage, unclaimed).await;
            *resent = next_resent;
            requeue(unclaimed, failures);
            return true;
        }
        let (waiters, failed) = withdraw_failed_tail(status, stage, joined, unclaimed, side, failures).await;
        fail(database, status, staged, joined, waiters, failed.into_error()).await;
        false
    })
}

fn ended(failed: &AppendFailed) -> Ended {
    match failed {
        AppendFailed::Definite { .. } | AppendFailed::Rolled(_) => Ended::Absent,
        AppendFailed::Unknown(_) => Ended::MayHold,
    }
}

/// The reply to a write whose batch was in flight behind one that failed: withdrawn when the log
/// does not hold its batch, and unknown, never refused, when it may.
fn failed_behind(failed: AppendFailed) -> Anomaly {
    match write_state(ended(&failed)).effect() {
        OutcomeEffect::NotApplied => withdrawn(),
        OutcomeEffect::MayHaveApplied => interrupted(failed.into_error().into_anomaly()),
    }
}

/// A discarded speculative decision whose append definitely did not land.
pub(super) fn withdrawn() -> Anomaly {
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
    pending_waiters: Vec<Work>,
    time: &mut BurstTime,
    clock: &dyn bijection_effects::Monotonic,
) {
    while let Some(InFlight { waiters, sent, sent_at, .. }) = flight.pop_front() {
        let error = match quorum_failure(sent, sent_at, time, clock).await {
            Some(failed) => failed_behind(failed),
            None => interrupted(order_error("The batch landed after the writer stopped publishing")),
        };
        joined.fail_all(waiters, &error);
    }
    joined.fail_all(pending_waiters, &withdrawn());
    withdraw_unclaimed(joined, unclaimed);
}

fn decision_window(database: &WriterCore, slots: usize) -> usize {
    let budget = &database.write_state.unpublished;
    database.flush_cut.flow.window(budget.limits().unpublished_bytes, budget.unpublished(), slots)
}

/// Extend the contiguous staged prefix from ready arrivals without waiting for a timer.
/// Every pass spends resident credit even if every request replays. A queued barrier,
/// due deadline or control closes the group before another pass can start.
/// With no cut to release space the first request can always attempt exact admission.
async fn stage_ready(
    database: &mut WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    controls: &mpsc::Receiver<Control>,
    first: Work,
    limit: usize,
    side: &mut SideRefresh,
) -> usize {
    let mut budget = GroupBudget::open(database, staged);
    budget.admit(&first);
    let window = first_window(decision_window(database, limit));
    let mut queued = Vec::with_capacity(window.min(input.len().saturating_add(1)));
    queued.push(first);
    fill(input, barrier, &mut queued, window, side, &mut budget);
    let mut admitted = queued.len();
    let seal = loop {
        stage_batch_boxed(database, staged, joined, queued, side).await;
        let ended = spent(admitted, limit, budget.full(), barrier.is_some()).map(seal_name);
        if let Some(seal) = ended.or_else(|| held_back(database, input, controls, side)) { break seal; }
        let window = decision_window(database, limit - admitted);
        if window == 0 { break "unpublished_pressure"; }
        let mut arrivals = Vec::with_capacity(window.min(input.len()));
        fill(input, barrier, &mut arrivals, window, side, &mut budget);
        if arrivals.is_empty() { break "barrier"; }
        admitted += arrivals.len();
        queued = arrivals;
    };
    tracing::debug!(target: "rtdb::writer::commit", seal, ready_at_seal = input.len() as u64, staged_at_seal = staged.len() as u64);
    admitted
}

fn waiting_seal(
    database: &WriterCore, input: &mpsc::Receiver<Submission>, controls: &mpsc::Receiver<Control>, side: &SideRefresh,
) -> Option<Seal> {
    let expiry = duty_step::is_due(database.row_expiry_delay().map(|delay| delay.as_nanos()));
    gives_way(side.has_priority(), input.is_empty(), !controls.is_empty(), expiry)
}

/// What the group gives way to although it has room.
fn held_back(
    database: &WriterCore, input: &mpsc::Receiver<Submission>, controls: &mpsc::Receiver<Control>, side: &SideRefresh,
) -> Option<&'static str> {
    if !database.takes_group() { return Some("family_erase"); }
    waiting_seal(database, input, controls, side).map(seal_name)
}

fn seal_name(seal: Seal) -> &'static str {
    match seal {
        Seal::ResidentLimit => "resident_limit",
        Seal::CostLimit => "cost_limit",
        Seal::Barrier => "barrier",
        Seal::Refresh => "refresh",
        Seal::Idle => "idle",
        Seal::Control => "control",
        Seal::Expiry => "expiry",
    }
}

fn joins_intake(side: &SideRefresh, work: &QueuedWrite) -> bool {
    use submission_step::Arrival;
    match submission_step::arrival(work.batchable(), side.is_empty()) {
        Arrival::Queue => true,
        Arrival::Barrier => false,
        Arrival::CheckRefresh => can_bypass(work),
    }
}

fn fill(
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    queued: &mut Vec<Work>,
    limit: usize,
    side: &SideRefresh,
    budget: &mut GroupBudget,
) {
    while intake_step::can_fill(queued.len(), limit, budget.full(), barrier.is_some(), side.has_priority()) {
        let Ok(submission) = input.try_recv() else { break };
        match submission {
            Submission::Write(work) if joins_intake(side, &work) => { budget.admit(&work); queued.push(work); }
            submission => *barrier = Some(submission),
        }
    }
}

fn publish_decided(database: &WriterCore, status: &Observations, staged: &mut VecDeque<Staged>) {
    status.publish_snapshot(database);
    for Staged { work, write } in staged {
        status.notify_decided(&mut work.origin, write.version.0);
    }
}

/// Waits for the preparation that still runs and files what it gave. A task that stopped without an answer fails its group.
async fn join_preparation(
    stage: &mut BurstStage<Authority, Preparing, Work, AttemptError>, unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>,
) {
    let Some((prep, gate)) = stage.take_preparing() else { return };
    let outcome = prep.task.await.map_err(|_| AttemptError::Local(pipeline_closed()));
    stage.finish_preparing(gate, prep.waiters, outcome, unclaimed);
}

/// What the writer held when it began to stage a group.
struct StagingStart {
    unpublished: u64,
    staged: usize,
    deciding: Tick,
    operations: u64,
}

impl StagingStart {
    /// Reports the group to the flow control of the writer, now that `staged` writes wait for their append.
    fn observe(&self, database: &mut WriterCore, staged: usize) {
        let after = database.write_state.unpublished.unpublished();
        let added = submission_w41_step::staged_more(self.staged, staged);
        let growth = submission_w41_step::grown(self.unpublished, after);
        let elapsed = database.monotonic().now().saturating_duration_since(self.deciding);
        database.flush_cut.flow.observe_group(growth, added);
        if submission_w41_step::samples_decision(added) { database.flush_cut.flow.observe_decision(elapsed, self.operations); }
        tracing::debug!(target: "rtdb::writer::flow", database = %database.options.database,
            before_bytes = self.unpublished, after_bytes = after, staged_writes = added,
            decision_batch_us = elapsed.as_micros() as u64, mutations = self.operations,
            cost_limit = database.flush_cut.flow.mutation_limit(), reserved_bytes = growth,
            live_bytes = database.seat.phase.prefix().map_or(0, |state| state.transactions.head().live().live_batch_bytes()));
    }
}

/// Routes every write of `queued`, and stages those of distinct keys up to each key that comes again. Answers the rest.
async fn stage_up_to_last(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, queued: Vec<Work>,
    side: &mut SideRefresh, deferred: &mut Deferred, deciding: Tick,
) -> Vec<Work> {
    let (mut distinct, mut keys) = (Vec::with_capacity(queued.len()), BTreeSet::new());
    for mut work in queued {
        work.observe_queue(deciding);
        let key = work.key();
        if keys.contains(&key) {
            Box::pin(stage_distinct_batch(database, staged, joined, std::mem::take(&mut distinct), deferred)).await;
            keys.clear();
        }
        route_work(database, joined, side, deferred, &mut keys, &mut distinct, (key, work));
    }
    distinct
}

pub(super) async fn stage_batch(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, queued: Vec<Work>,
    side: &mut SideRefresh,
) {
    // A recovery that did not finish after an earlier failure is retried by the next write, before it is decided.
    if database.seat.phase.recovering() {
        Box::pin(database.writes().recover_after_failure()).await;
    }
    let clock = database.monotonic();
    let deciding = clock.now();
    let drained_batch_size = queued.len();
    let start = StagingStart {
        unpublished: database.write_state.unpublished.unpublished(), staged: staged.len(), deciding,
        operations: queued.iter().map(|work| mutations(&work.request)).fold(0u64, u64::saturating_add),
    };
    let mut deferred = Deferred::default();
    let distinct = stage_up_to_last(database, staged, joined, queued, side, &mut deferred, deciding).await;
    if !distinct.is_empty() {
        stage_distinct_batch(database, staged, joined, distinct, &mut deferred).await;
    }
    start.observe(database, staged.len());
    side.enqueue(database, deferred);
    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database, drained_batch_size,
        decide_us_per_write = clock.now().duration_since(deciding).as_secs_f64() * 1_000_000.0 / drained_batch_size as f64);
}

fn route_work(
    database: &WriterCore, joined: &mut JoinedRetries, side: &mut SideRefresh, deferred: &mut Deferred,
    keys: &mut BTreeSet<TxKey>, distinct: &mut Vec<Work>, (key, work): (TxKey, Work),
) {
    match route(standing(database, side, deferred, &key, &work)) {
        Route::Join => joined.join(key, work),
        Route::Hold => deferred.held.push(work),
        Route::Wait => side.blocked_keys.entry(key).or_default().push(work),
        Route::Miss => deferred.missed.push((work, None)),
        Route::Decide => { keys.insert(key); distinct.push(work); }
    }
}

/// Where the key of `work` stands among the writes before it. A staged key already passed retained-receipt lookup and
/// stays reserved through settlement.
fn standing(database: &WriterCore, side: &SideRefresh, deferred: &Deferred, key: &TxKey, work: &QueuedWrite) -> Standing {
    Standing {
        deciding: database.seat.phase.writer().is_some_and(|writer| writer.pipeline.is_deciding(key)),
        held: !deferred.held.is_empty(),
        missed: !deferred.missed.is_empty(),
        passes: can_bypass(work),
        refreshing: side.blocked_keys.contains_key(key),
        blocked: deferred.blocked_keys.contains(key),
    }
}

fn can_bypass(work: &QueuedWrite) -> bool {
    let individual = work.request.publication_live_until().is_some();
    intake_step::bypasses_refresh(work.preparation == Preparation::Pinned, individual, work.batchable())
}

#[derive(Default)]
struct Deferred {
    missed: Vec<(Work, Option<decisions::Repair>)>,
    blocked_keys: BTreeSet<TxKey>,
    held: Vec<Work>,
}

struct Refresh {
    _task: AbortOnDropHandle<()>,
    batches: mpsc::Receiver<Vec<Work>>,
    remaining: usize,
    clock: Arc<dyn bijection_effects::Monotonic>,
    blocked_since: Option<Tick>,
    hold_tail: bool,
}

/// All members retain their original Intake slot through reentry.
/// Each blocked key owns its waiting retries until its leader returns to ordering.
#[derive(Default)]
pub(super) struct SideRefresh {
    active: Option<Refresh>,
    pending: Vec<(Work, Option<decisions::Repair>)>,
    blocked_keys: BTreeMap<TxKey, Vec<Work>>,
    held: Vec<Work>,
}

impl SideRefresh {
    fn is_empty(&self) -> bool {
        submission_step::side_refresh_is_empty(self.active.is_some(), self.pending.is_empty(), self.held.is_empty())
    }

    fn has_priority(&self) -> bool {
        intake_step::refresh_priority(
            !self.held.is_empty(), self.active.as_ref().is_some_and(|job| !job.batches.is_empty()),
        )
    }

    fn enqueue(&mut self, database: &WriterCore, deferred: Deferred) {
        let Deferred { missed, held, .. } = deferred;
        if !missed.is_empty() {
            tracing::debug!(target: "rtdb::writer::commit", side_refresh_deferred = missed.len() as u64,
                deferred_writes = missed.len() as u64);
            for (work, repair) in missed { self.defer(work, repair); }
        }
        if !held.is_empty() { self.hold(held); }
        self.start_pending(database);
    }

    /// Holds the writes behind a pinned member, which closes intake and precedes any trailing chunks of this round.
    fn hold(&mut self, held: Vec<Work>) {
        if self.held.is_empty() {
            self.held = held;
        } else {
            self.held.splice(..0, held);
        }
        if let Some(job) = &mut self.active { job.hold_tail = true; }
    }

    /// Lets `work` wait for a refresh, or for the write that already refreshes its key.
    fn defer(&mut self, work: Work, repair: Option<decisions::Repair>) {
        use std::collections::btree_map::Entry;
        match self.blocked_keys.entry(work.key()) {
            Entry::Vacant(slot) => {
                slot.insert(Vec::new());
                self.pending.push((work, repair));
            }
            Entry::Occupied(mut slot) => slot.get_mut().push(work),
        }
    }

    fn start_pending(&mut self, database: &WriterCore) {
        if !intake_step::start_refresh(self.active.is_some(), !self.pending.is_empty()) { return; }
        let deferred = std::mem::take(&mut self.pending);
        let snapshot = database.seat.phase.serving().and_then(|writer| writer.pipeline.decision_snapshot().ok());
        let Some(snapshot) = snapshot else {
            self.pin(deferred);
            return;
        };
        let buffers = Arc::clone(&database.buffers);
        let memory = Arc::clone(&database.write_state.prefetch_memory);
        let features = database.write_view().write_features();
        let epoch = database.authority().ok().map(|held| held.epoch);
        let remaining = deferred.len();
        let (send, batches) = mpsc::channel(remaining);
        let task = AbortOnDropHandle::new(rtdb_effects::task::spawn(async move {
            use futures::StreamExt;
            let mut prepared = futures::stream::iter(deferred.into_iter().map(|(mut work, partial)| {
                let (snapshot, buffers, memory) = (&snapshot, &buffers, &memory);
                async move {
                    work.prefetched = work.refresh(snapshot, epoch, partial, features, buffers, memory).await.ok();
                    work.preparation = work.preparation.after_refresh(work.prefetched.is_some());
                    work
                }
            })).buffered(remaining).ready_chunks(remaining);
            while let Some(batch) = prepared.next().await {
                if send.send(batch).await.is_err() { break; }
            }
        }));
        self.active = Some(Refresh {
            _task: task, batches, remaining, clock: database.monotonic(), blocked_since: None, hold_tail: false,
        });
    }

    /// Holds the writes that no snapshot can refresh, ahead of those held before. They are decided where they stand.
    fn pin(&mut self, deferred: Vec<(Work, Option<decisions::Repair>)>) {
        let mut pinned = Vec::with_capacity(deferred.len() + self.held.len());
        for (mut work, _) in deferred {
            work.preparation = Preparation::Pinned;
            self.release(work, &mut pinned);
        }
        pinned.append(&mut self.held);
        self.held = pinned;
    }

    fn release(&mut self, work: Work, queued: &mut Vec<Work>) {
        // Waiting retries live only in this map, so a key without an entry has none.
        let retries = self.blocked_keys.remove(&work.key()).unwrap_or_default();
        queued.push(work);
        queued.extend(retries);
    }

    /// The receiver and wait start survive cancellation by an older landing.
    async fn ready(&mut self) -> Vec<Work> {
        let Some(job) = &mut self.active else { return std::mem::take(&mut self.held) };
        let started = *job.blocked_since.get_or_insert_with(|| job.clock.now());
        let Some(batch) = job.batches.recv().await else {
            // A stopped child closed its own replies. Settle the waiting retries and pending work too.
            self.withdraw().await;
            return Vec::new();
        };
        let elapsed = job.clock.now() - started;
        job.blocked_since = None;
        tracing::debug!(target: "rtdb::writer::commit",
            refresh_block_us = elapsed.as_micros() as u64, remaining = job.remaining);
        let hold_tail = job.hold_tail;
        let (next_remaining, done) = submission_step::side_refresh_advance(job.remaining, batch.len());
        job.remaining = next_remaining;
        if done { self.active = None; }
        self.release_batch(batch, hold_tail)
    }

    /// Returns a refreshed batch to ordering with the retries of its keys. Nothing goes back while the tail is held.
    fn release_batch(&mut self, batch: Vec<Work>, hold_tail: bool) -> Vec<Work> {
        let mut queued = if hold_tail { std::mem::take(&mut self.held) } else { Vec::new() };
        queued.reserve(batch.len());
        for work in batch { self.release(work, &mut queued); }
        if hold_tail {
            self.held = queued;
            return Vec::new();
        }
        queued
    }

    fn fail_pending_and_held(&mut self, error: &Anomaly) {
        let pending = std::mem::take(&mut self.pending).into_iter().map(|(work, _)| work);
        let blocked = std::mem::take(&mut self.blocked_keys).into_values().flatten();
        for work in pending.chain(blocked).chain(std::mem::take(&mut self.held)) { work.origin.fail(error.clone()); }
    }

    async fn withdraw(&mut self) {
        // Unordered work may not yet have checked the retained receipt.
        let error = withdrawn().with_prior_use_unknown();
        if let Some(mut job) = self.active.take() {
            while let Some(batch) = job.batches.recv().await {
                for work in batch { work.origin.fail(error.clone()); }
            }
        }
        self.fail_pending_and_held(&error);
    }
}

async fn stage_distinct_batch(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, mut queued: Vec<Work>,
    deferred: &mut Deferred,
) {
    if holds_publication(&queued) {
        Box::pin(stage_distinct_batch_individual(database, staged, joined, queued)).await;
        return;
    }
    let requests = group_inputs(database, &mut queued);
    let decisions = database.writes().decide_group(requests).await;
    let mut works = queued.into_iter();
    for decision in decisions {
        #[allow(clippy::expect_used, reason = "`decide_group` answers each request at most once. A decision with no request may be staged with no caller, so the writer must stop.")]
        let work = works.next().expect("each decision belongs to one request");
        match decision {
            decisions::GroupDecision::Decided(result) => stage_decided(database, staged, joined, !deferred.missed.is_empty(), work, result).await,
            decisions::GroupDecision::Missed(repair) => {
                deferred.blocked_keys.insert(work.key());
                deferred.missed.push((work, repair));
            }
        }
    }
    deferred.held.extend(works);
}

fn holds_publication(queued: &[Work]) -> bool {
    queued.iter().any(|work| work.request.publication_live_until().is_some())
}

/// Stages one decision of a group. `bypasses` says that it passes a write of the group that waits for a refresh.
async fn stage_decided(
    database: &WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, bypasses: bool, work: Work,
    result: Result<Planned>,
) {
    if bypasses { tracing::debug!(target: "rtdb::writer::commit", occ_bypasses = 1u64); }
    if let Some(unsent) = stage_sync(database, staged, joined, work, result) {
        Box::pin(joined.answer_unsent(database, unsent)).await;
    }
}

fn group_inputs<'a>(database: &WriterCore, queued: &'a mut [Work]) -> Vec<decisions::DecisionInput<'a>> {
    if let Some(writer) = database.seat.phase.serving() {
        advance_prepared_receipts(&writer.pipeline, queued);
    }
    queued.iter_mut()
        .map(|work| decisions::DecisionInput {
            request: &work.request,
            prefetched: &mut work.prefetched,
            order: work.origin.transaction(),
            premises: work.origin.premises(),
            preparation: work.preparation,
            claims: &work.claims,
        }).collect()
}

#[cold]
async fn stage_distinct_batch_individual(
    database: &mut WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    queued: Vec<Work>,
) {
    for mut work in queued {
        let prefetched = work.prefetched.take();
        let decision = database.writes().decide_one(
            &work.request,
            work.origin.transaction(),
            &work.claims,
            prefetched,
            work.origin.premises(),
        ).await;
        stage(database, staged, joined, work, decision).await;
    }
}

/// None when no receipt needs to move. Stale reads with no candidate position still need individual advancement.
fn collect_receipt_positions(pipeline: &SpeculativeHead, queued: &[Work]) -> Option<Vec<u64>> {
    let durable_cut = pipeline.durable().cut();
    let generation = pipeline.generation();
    let mut positions = Vec::new();
    let mut current = true;
    for prepared in queued.iter().filter_map(|work| work.prefetched.as_ref()) {
        let read = prepared.durable.cut();
        let pos = read.basis.position();
        let same_cut = read == durable_cut;
        current &= same_cut;
        if submission_step::receipt_position_candidate(
            prepared.mark.generation == generation, same_cut, pos, durable_cut.basis.position(),
        ) && positions.last() != Some(&pos) {
            positions.push(pos);
        }
    }
    if current { return None; }
    positions.sort_unstable();
    positions.dedup();
    Some(positions)
}

fn rebase_untouched_receipt(
    pipeline: &SpeculativeHead,
    work: &mut QueuedWrite,
    examined: Examined,
    is_untouched: impl FnOnce(rtdb_storage_encoding::id::Iid, u64) -> bool,
) -> bool {
    let Some(prepared) = work.prefetched.as_mut() else { return true };
    let durable_cut = pipeline.durable().cut();
    let from = prepared.durable.cut();
    if from == durable_cut { return true; }
    let pos = from.basis.position();
    let (same_generation, covered) = (prepared.mark.generation == pipeline.generation(), examined.covers(pos));
    let (anchor, namespace, key) = (work.request.anchor, work.origin.receipt_namespace(), work.request.key.as_bytes());
    let untouched = same_generation && covered
        && is_untouched(pipeline.durable().anchored_receipt_iid(&work.request.key, namespace, anchor), pos);
    submission_step::receipt_fast_advance_eligible(same_generation, covered, untouched)
        && rebase_receipt(prepared, (anchor, namespace, key), durable_cut)
}

/// Moves the receipt reads that nothing wrote since to `cut`. Reads that refuse that stay, and the write needs a new snapshot.
fn rebase_receipt(
    prepared: &mut Prefetched, (anchor, namespace, key): (rtdb_storage_encoding::id::Place, Option<[u8; 32]>, &[u8]),
    cut: rtdb_storage_encoding::coord::TimedCut,
) -> bool {
    if !prepared.durable.advance_untouched_receipt(anchor, namespace, key, cut) { return false; }
    let from = prepared.durable.cut();
    let reads = std::mem::replace(&mut prepared.durable, ReadSet::empty(from));
    install_advanced(prepared, reads.rebase(cut, ReadSet::empty(cut)).map(Some));
    true
}

/// Keeps the receipt reads that were brought forward. Without them the write needs a new snapshot.
fn install_advanced(prepared: &mut Prefetched, advanced: Result<Option<ReadSet>>) {
    match advanced {
        Ok(Some(current)) => prepared.durable = current,
        Ok(None) => {}
        Err(error) => tracing::debug!(code = error.code.name, "Receipt preparation needs a new snapshot"),
    }
}

/// The first of `positions` from which on the footprint index knows each decision that is kept.
fn indexed_from(pipeline: &SpeculativeHead, positions: &[u64], durable_pos: u64) -> Option<u64> {
    let generation = pipeline.generation();
    positions.iter().copied().find(|&min_pos| {
        pipeline.has_retained_range(SnapshotMark { generation, position: min_pos }, durable_pos)
            && !pipeline.footprint_index().has_everything_after(min_pos)
    })
}

fn try_indexed_receipt_advance(
    pipeline: &SpeculativeHead,
    queued: &mut [Work],
    positions: &[u64],
) -> bool {
    let durable_pos = pipeline.durable_position();
    let Some(min_pos) = indexed_from(pipeline, positions, durable_pos) else { return false };
    let examined = Examined { from: min_pos, through: durable_pos, any: 0 };
    let mut all_advanced = true;
    for work in queued.iter_mut() {
        all_advanced &= rebase_untouched_receipt(pipeline, work, examined, |iid, pos| {
            !pipeline.footprint_index().receipt_iid_touched_after(iid, pos)
        });
    }
    all_advanced
}

/// Notes the receipts that the decision at `pos` wrote, or that nothing read before it may be brought past it.
fn scan_write(
    write: &rtdb_fold_persisted::live::StagedWrite, pos: u64, receipts_table: &rtdb_storage_encoding::id::TableRef,
    receipt_pos: &mut std::collections::BTreeMap<rtdb_storage_encoding::id::Iid, u64>, unsafe_pos: &mut u64,
) {
    if submission_step::receipt_write_invalidates_scan(!write.index_changes().is_empty(), write.renews_tables()) {
        *unsafe_pos = pos;
        return;
    }
    if let Some(ledger) = write.tables().get(receipts_table) { record_receipt_headers(ledger, pos, receipt_pos, unsafe_pos); }
}

fn scan_receipt_range(
    pipeline: &SpeculativeHead,
    min_pos: u64,
    durable_pos: u64,
    generation: SpeculativeGeneration,
    receipts_table: &rtdb_storage_encoding::id::TableRef,
) -> Option<(Examined, std::collections::BTreeMap<rtdb_storage_encoding::id::Iid, u64>)> {
    let (written, staged) = pipeline.staged_since(SnapshotMark { generation, position: min_pos })?;
    let mut unsafe_pos = 0u64;
    let mut receipt_pos = std::collections::BTreeMap::new();
    for (footprint, write) in written.into_iter().zip(staged.into_iter()) {
        let pos = footprint.position();
        if submission_step::receipt_scan_past_durable(pos, durable_pos) { break; }
        scan_write(write, pos, receipts_table, &mut receipt_pos, &mut unsafe_pos);
    }
    Some((Examined { from: min_pos, through: durable_pos, any: unsafe_pos }, receipt_pos))
}

fn scan_receipt_summary(
    pipeline: &SpeculativeHead,
    positions: Vec<u64>,
) -> Option<(Examined, std::collections::BTreeMap<rtdb_storage_encoding::id::Iid, u64>)> {
    let durable_pos = pipeline.durable().cut().basis.position();
    let generation = pipeline.generation();
    let receipts_table = rtdb_fold_core::temporal::time_map::receipts_table_ref();
    positions.into_iter().find_map(|min_pos| scan_receipt_range(pipeline, min_pos, durable_pos, generation, receipts_table))
}

fn record_receipt_headers(
    ledger: &rtdb_fold_persisted::live::TableWrite,
    pos: u64,
    receipt_pos: &mut std::collections::BTreeMap<rtdb_storage_encoding::id::Iid, u64>,
    unsafe_pos: &mut u64,
) {
    match ledger.batch() {
        Some(batch) => {
            for header in batch.headers() {
                receipt_pos.insert(header.iid, pos);
            }
        }
        None => *unsafe_pos = pos,
    }
}

fn advance_single_receipt(
    pipeline: &SpeculativeHead,
    work: &mut QueuedWrite,
    summary: Option<&(Examined, std::collections::BTreeMap<rtdb_storage_encoding::id::Iid, u64>)>,
) {
    if let Some((examined, receipt_pos)) = summary
        && rebase_untouched_receipt(pipeline, work, *examined, |iid, pos| {
            examined.untouched(pos, receipt_pos.get(&iid).copied())
        })
    {
        return;
    }
    let durable_cut = pipeline.durable().cut();
    let Some(prepared) = work.prefetched.as_mut() else { return };
    let from = prepared.durable.cut();
    if from == durable_cut { return; }
    let reads = std::mem::replace(&mut prepared.durable, ReadSet::empty(from));
    let advanced = pipeline.advance_receipts(prepared.mark.generation, reads, &mut prepared.admission);
    install_advanced(prepared, advanced);
}

/// Advances prefetched durable receipt reads across intervening acknowledged commits in O(H + N)
/// by scanning receipt `EventHeader` iids once for the entire batch instead of decoding Arrow
/// receipt rows per write via `bring_forward`, falling back to `SpeculativeHead::advance_receipts`
/// whenever a receipt iid was written or an index/renewal change occurred.
fn advance_prepared_receipts(pipeline: &SpeculativeHead, queued: &mut [Work]) {
    let Some(positions) = collect_receipt_positions(pipeline, queued) else { return };
    if try_indexed_receipt_advance(pipeline, queued, &positions) {
        return;
    }
    let summary = scan_receipt_summary(pipeline, positions);
    for work in queued.iter_mut() {
        advance_single_receipt(pipeline, work, summary.as_ref());
    }
}

fn fail_staged_work(joined: &mut JoinedRetries, work: Work, error: Anomaly) {
    let key = work.key();
    joined.unleased.remove(&key);
    JoinedRetries::fail_parts(joined.retries.remove(&key), work.origin, error);
}

fn stage_append(database: &WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, mut work: Work, write: Append) {
    if let Some(timing) = &mut work.timing { timing.decide(database.options.monotonic.now()); }
    if database.leased_receipts().is_none() { joined.unleased.insert(work.key()); }
    staged.push_back(Staged { work, write });
}

fn stage_sync(
    database: &WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    work: Work,
    decision: Result<Planned>,
) -> Option<Held> {
    match decision {
        Ok(Planned::Append(write)) => {
            stage_append(database, staged, joined, work, write);
            None
        }
        Ok(Planned::Answer(unsent)) => {
            let QueuedWrite { origin, timing, .. } = *work;
            Some(Held { origin, timing, unsent })
        }
        Err(error) => {
            fail_staged_work(joined, work, error);
            None
        }
    }
}

async fn stage(
    database: &WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    work: Work,
    decision: Result<Planned>,
) {
    let decision = database.answer_decided(&work.request, decision).await;
    if let Some(unsent) = stage_sync(database, staged, joined, work, decision) {
        joined.answer_unsent(database, unsent).await;
    }
}

/// A decision that appended nothing, and the caller it answers.
struct Held {
    origin: Origin,
    timing: Option<submission_time::WriteTime>,
    unsent: Unsent,
}

#[derive(Default)]
pub(super) struct JoinedRetries {
    retries: BTreeMap<TxKey, Vec<Work>>,
    /// The keys of writes staged with no head lease. Nothing showed that their missed lookups read every record, and a
    /// successor that recorded such a key makes the log refuse the append. So a definite failure of one leaves its key
    /// unknown.
    unleased: BTreeSet<TxKey>,
    /// Refusals judged on a staged write the log has not acknowledged, in decision order. A refusal names what it was
    /// judged on, so it leaves only once that write is acknowledged, and is withdrawn when the write is.
    held: VecDeque<Held>,
}

impl JoinedRetries {
    #[cfg(test)]
    fn len(&self) -> usize { self.retries.values().map(Vec::len).sum() }

    #[cfg(test)]
    pub(super) async fn answer(&mut self, database: &WriterCore, work: Work, result: Result<Receipt>) {
        let key = work.key();
        let QueuedWrite { origin, timing, .. } = *work;
        self.answer_parts(database, key, origin, timing, result.map(Answer::fixture)).await;
    }

    async fn answer_unsent(&mut self, database: &WriterCore, held: Held) {
        if held.unsent.awaits(database) {
            self.held.push_back(held);
            return;
        }
        let Held { origin, timing, unsent } = held;
        // No retry joins an answer without an append: a retry of its key is decided on its own, and one that is staged
        // meanwhile keeps the retries that joined it.
        match unsent.answer(database).await {
            Ok(answer) => Self::settle_parts(database, None, origin, timing, answer).await,
            Err(error) => origin.fail(error),
        }
    }

    /// Answers the refusals whose judged version the writer has acknowledged. Decisions follow one another, so their
    /// versions never fall and the front is the lowest.
    async fn release(&mut self, database: &WriterCore) {
        while let Some(held) = self.held.pop_front() {
            if held.unsent.awaits(database) {
                self.held.push_front(held);
                return;
            }
            self.answer_unsent(database, held).await;
        }
    }

    /// The writes these refusals were judged on were discarded or are unknown. A refusal wrote nothing, so the caller
    /// may simply ask again.
    fn withdraw_held(&mut self) {
        for Held { origin, .. } in self.held.drain(..) {
            origin.fail(withdrawn());
        }
    }

    async fn answer_parts(
        &mut self,
        database: &WriterCore,
        key: TxKey,
        origin: Origin,
        timing: Option<submission_time::WriteTime>,
        result: Result<Answer>,
    ) {
        self.unleased.remove(&key);
        let retries = self.retries.remove(&key);
        let answer = match result {
            Ok(answer) => answer,
            Err(error) => return Self::fail_parts(retries, origin, error),
        };
        Self::settle_parts(database, retries, origin, timing, answer).await;
    }

    async fn settle_parts(
        database: &WriterCore,
        retries: Option<Vec<Work>>,
        origin: Origin,
        timing: Option<submission_time::WriteTime>,
        answer: Answer,
    ) {
        let owes_frame = matches!(origin, Origin::Typed { .. });
        // A replay carries the admission its receipt row holds, so it needs no read before it answers.
        if submission_step::settle_parts_fast_path(retries.is_some(), owes_frame) {
            if let Some(timing) = timing { timing.report(database.options.monotonic.now()); }
            origin.reply_sync(database, Ok(answer));
            return;
        }
        Self::answer_parts_slow(database, retries, origin, timing, answer).await;
    }

    #[cold]
    fn answer_parts_slow<'a>(
        database: &'a WriterCore,
        retries: Option<Vec<Work>>,
        origin: Origin,
        timing: Option<submission_time::WriteTime>,
        answer: Answer,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Some(retries) = retries {
                Self::answer_joined_retries(database, retries).await;
            }
            let answer = Ok(answer);
            if let Some(timing) = timing { timing.report(database.options.monotonic.now()); }
            origin.reply(database, answer).await;
        })
    }

    /// A retry that joined made no lookup of its own, and the error speaks of the write it joined. A successor can have
    /// recorded the key between that write's decision and the retry, so the retry's key stays unknown.
    fn fail_parts(joined: Option<Vec<Work>>, origin: Origin, error: Anomaly) {
        for work in joined.into_iter().flatten() { work.origin.fail(error.clone().with_prior_use_unknown()); }
        origin.fail(error);
    }

    /// A retry can join after its group was stored and before the writer publishes it, so the group's append is no
    /// evidence for it. One evidence taken here follows every retry that joined.
    #[cold]
    async fn answer_joined_retries(database: &WriterCore, retries: Vec<Work>) {
        let current = database.current_receipts().await;
        for work in retries { Self::answer_joined(database, work, &current).await; }
    }

    async fn answer_joined(database: &WriterCore, work: Work, current: &Result<crate::pipeline::receipt_evidence::ReceiptsNow>) {
        let answer = Self::replayed(database, &work, current).await;
        if let Some(timing) = work.timing { timing.report(database.options.monotonic.now()); }
        work.origin.reply(database, answer).await;
    }

    /// What a write that joined hears. Joining reserves a turn, not an outcome. The committed row at the anchor of the
    /// write decides even when a later member of the acknowledged group redacted the body.
    async fn replayed(database: &WriterCore, work: &QueuedWrite, current: &Result<crate::pipeline::receipt_evidence::ReceiptsNow>) -> Result<Answer> {
        let view = database.write_view();
        let scope = work.origin.transaction().authority();
        let current = current.as_ref().map_err(Clone::clone)?;
        let verdict = view.retry_receipt(&work.request, scope, None).await.map_err(Anomaly::with_prior_use_unknown)?;
        match verdict.map(|recorded| Answer::retried(recorded, current)).transpose()? {
            Some(Ok(found)) => Ok(found),
            Some(Err(found)) => Err(view.retry_conflict(found).await),
            None => Err(Anomaly::from_code(rtdb_tx_contract::errors::UNKNOWN_TRANSACTION,
                "The joined request has no receipt at its selected anchor").with_prior_use_unknown()),
        }
    }

    /// Lets `work` wait for the outcome of the write that holds its key.
    fn join(&mut self, key: TxKey, mut work: Work) {
        drop(work.prefetched.take());
        self.retries.entry(key).or_default().push(work);
    }

    fn fail_all(&mut self, works: Vec<Work>, error: &Anomaly) {
        for work in works { self.fail(work, error.clone()); }
    }

    /// Fails a write the burst staged and did not see stored.
    fn fail(&mut self, work: Work, error: Anomaly) {
        let key = work.key();
        let error = if self.unleased.remove(&key) { error.with_prior_use_unknown() } else { error };
        Self::fail_parts(self.retries.remove(&key), work.origin, error);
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
    let error = database.writes().begin_write_recovery(error);
    status.publish(database);
    joined.fail_all(waiters, &error);
    for Staged { work, .. } in staged.drain(..) {
        joined.fail(work, withdrawn());
    }
    joined.withdraw_held();
    if database.seat.phase.writer().is_some() {
        database.writes().recover_after_failure().await;
    } else if let Err(error) = database.refresh().await {
        tracing::warn!(database = %database.options.database, code = error.code.name, "Refresh after a failed write did not finish; the next read retries it");
    }
    status.publish(database);
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use super::*;
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    fn work(
        request: GuardedWrite, epoch: u64, basis: SpeculativeGeneration,
    ) -> (Work, oneshot::Receiver<Result<(Receipt, Option<rtdb_log::CommittedPacket>)>>) {
        let (reply, result) = oneshot::channel();
        let origin = Origin::Typed {
            epoch,
            grant: None,
            options: AdapterSubmitOptions { basis_generation: Some(basis), ..Default::default() },
            reply,
        };
        (Box::new(QueuedWrite { request: Arc::new(request), claims: VerifiedClaims::default(), origin, prefetched: None, timing: None, preparation: Preparation::Pinned }), result)
    }

    #[tokio::test]
    async fn intake_charges_whole_typed_requests_across_passes_without_consuming_the_next_arrival() {
        use rtdb_submit::submit::{Mutation, Submit};
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.serving().unwrap().pipeline.generation();
        let adds = |count| (0..count).map(|id: u8| {
            let mut add = super::super::transact_kind_tests::add();
            add.key.suffix = vec![id];
            add
        });
        let typed = |key, ops| GuardedWrite::adapter([4; 32], Submit {
            blinding: None, database_id: [1; 32],
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap(),
            guards: vec![], within: None, ops,
        });
        let (first, _) = work(typed(1, adds(50).map(Mutation::AtomicAdd).collect()), epoch, basis);
        let (second, _) = work(typed(2, adds(100).map(Mutation::AtomicAdd).collect()), epoch, basis);
        let (third, _) = work(put(3, 3, "next"), epoch, basis);
        let (send, mut input) = mpsc::channel(3);
        let address = std::ptr::from_ref(second.as_ref());
        send_boxed_work(send.try_reserve().unwrap(), second);
        send.try_send(Submission::Write(third)).unwrap();
        send.try_send(Submission::Flush(oneshot::channel().0)).unwrap();
        let side = SideRefresh::default();
        let mut budget = GroupBudget::of(MAX_GROUP_BYTES, 120);
        budget.admit(&first);
        assert_eq!(budget.mutations, 70);
        let mut barrier = None;
        let mut arrivals = Vec::new();
        fill(&mut input, &mut barrier, &mut arrivals, 3, &side, &mut budget);
        assert_eq!(arrivals.len(), 1);
        assert_eq!(std::ptr::from_ref(arrivals[0].as_ref()), address);
        assert_eq!(mutations(&arrivals[0].request), 100);
        assert_eq!(budget.bytes, MAX_GROUP_BYTES - 2 * 1024 - 150 * 512);
        assert!(budget.full());
        fill(&mut input, &mut barrier, &mut arrivals, 3, &side, &mut budget);
        assert_eq!(input.len(), 2);
        assert!(barrier.is_none());
        let mut next = GroupBudget::open(&writer, &VecDeque::new());
        let mut rest = Vec::new();
        fill(&mut input, &mut barrier, &mut rest, 3, &side, &mut next);
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].request.key, put(3, 3, "next").key);
        assert!(matches!(barrier, Some(Submission::Flush(_))));
    }

    #[tokio::test]
    async fn a_ready_queue_larger_than_the_window_leaves_the_tail_in_fifo_order() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let generation = writer.seat.phase.writer().unwrap().pipeline.generation();
        let queued = |id| work(put(id, i64::from(id), "ready"), epoch, generation).0;
        let (send, mut input) = mpsc::channel(10);
        for id in 2..=11 { send.try_send(Submission::Write(queued(id))).unwrap(); }
        let (_control, controls) = mpsc::channel(1);
        let mut staged = VecDeque::new();
        let admitted = stage_ready(
            &mut writer, &mut staged, &mut JoinedRetries::default(), &mut input, &mut None, &controls,
            queued(1), 7, &mut SideRefresh::default(),
        ).await;
        assert_eq!(admitted, 7);
        assert!(staged.iter().map(|item| item.work.key()).eq((1..=7).map(|id| queued(id).key())));
        for id in 8..=11 {
            let Submission::Write(next) = input.try_recv().unwrap() else { unreachable!() };
            assert_eq!(next.key(), queued(id).key());
        }
        assert!(input.is_empty());
    }

    #[tokio::test]
    async fn staged_group_uses_canonical_size_after_consuming_read_evidence() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.serving().unwrap().pipeline.generation();
        let (first, _) = work(put(1, 1, &"x".repeat(8192)), epoch, basis);
        let expected = first.request.canonical_request().unwrap().as_bytes().len() as u64;
        let mut staged = VecDeque::new();
        stage_batch(&mut writer, &mut staged, &mut JoinedRetries::default(), vec![first], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1);
        let (bytes, count) = staged[0].estimated_cost();
        assert_eq!((bytes, count), (expected, 1));
        let mut budget = GroupBudget::of(1024, 1);
        budget.charge(bytes, count);
        assert!(budget.full());
        assert_eq!(queue::drain(&mut staged, 1, 1024, Append::stamp, |item| item.estimated_cost().0)
            .unwrap().0.len(), 1);
    }

    /// The successor recorded the key and the deposed writer has not seen it. The writer stages the retry, and the log then
    /// refuses its append. That refusal used to say that the write was not applied.
    #[tokio::test]
    async fn a_burst_that_staged_with_no_head_lease_fails_its_keys_as_unknown() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut displaced = cell.writer(DATABASE, 1).await;
        let local = |request| {
            let (reply, result) = oneshot::channel();
            (Box::new(QueuedWrite {
                request: Arc::new(request), claims: VerifiedClaims::default(), origin: Origin::Local(reply),
                prefetched: None, timing: None, preparation: Preparation::Pinned,
            }), result)
        };
        let mut successor = cell.writer(DATABASE, 2).await;
        successor.apply_transaction(&put(1, 1, "applied by the successor")).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(!displaced.db_log.seat().unwrap().leads());

        let (retry, reply) = local(put(1, 1, "applied by the successor"));
        let (mut staged, mut joined) = (VecDeque::new(), JoinedRetries::default());
        stage_batch(&mut displaced, &mut staged, &mut joined, vec![retry], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1, "the deposed writer misses the key and decides an append");
        for Staged { work, .. } in staged.drain(..) { joined.fail(work, withdrawn()); }
        assert!(reply.await.unwrap().unwrap_err().prior_use_unknown());

        let (leased, reply) = local(put(2, 2, "staged under the lease"));
        let (retry, joined_reply) = local(put(2, 2, "staged under the lease"));
        joined.retries.insert(leased.key(), vec![retry]);
        joined.fail(leased, withdrawn());
        assert!(!reply.await.unwrap().unwrap_err().prior_use_unknown());
        assert!(joined_reply.await.unwrap().unwrap_err().prior_use_unknown(), "the retry that joined had no lookup of its own");
    }

    #[test]
    fn held_refreshes_reuse_the_tail_and_keep_each_retry_next_to_its_leader() {
        let generation = SpeculativeGeneration { incarnation: [1; 16], generation: 1 };
        let queued = |id| work(put(id, i64::from(id), "held"), 1, generation).0;
        let mut side = SideRefresh::default();
        let mut tail = Vec::with_capacity(8);
        tail.extend([queued(3), queued(4)]);
        let allocation = tail.as_ptr();
        side.hold(tail);
        for id in [1, 5, 6] {
            side.blocked_keys.insert(queued(id).key(), vec![queued(id)]);
        }
        assert!(side.release_batch(vec![queued(5), queued(6)], true).is_empty());
        assert_eq!(side.held.as_ptr(), allocation);
        assert_eq!(side.blocked_keys.len(), 1);
        side.hold(vec![queued(2)]);
        side.pin(vec![(queued(1), None)]);
        assert!(side.blocked_keys.is_empty());
        let expected = [1, 1, 2, 3, 4, 5, 5, 6, 6].map(|id| queued(id).key());
        assert_eq!(side.held.iter().map(|item| item.key()).collect::<Vec<_>>(), expected);
    }

    #[tokio::test]
    async fn a_refresh_holds_matching_arrivals_and_its_ready_prefix_precedes_new_intake() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (first, _first) = work(put(1, 1, "first"), epoch, basis);
        let (last, _last) = work(put(2, 2, "last"), epoch, basis);
        let (send, batches) = mpsc::channel(2);
        let mut side = SideRefresh::default();
        side.active = Some(Refresh {
            _task: AbortOnDropHandle::new(tokio::spawn(std::future::pending::<()>())),
            batches, remaining: 2, clock: writer.monotonic(), blocked_since: None, hold_tail: false,
        });
        side.blocked_keys.insert(first.key(), Vec::new());
        side.blocked_keys.insert(last.key(), Vec::new());
        let (mut retry, _retry) = work(first.request.as_ref().clone(), epoch, basis);
        let (mut ready, _ready) = work(put(3, 3, "ready"), epoch, basis);
        for item in [&mut retry, &mut ready] {
            item.preparation = Preparation::Initial;
            item.prefetched = Some(writer.writes().prefetch_at_snapshot(&item.request, &item.claims).await.unwrap());
        }
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let mut barrier = None;
        let (arrivals, mut input) = mpsc::channel(2);
        arrivals.try_send(Submission::Write(retry)).unwrap();
        arrivals.try_send(Submission::Write(ready)).unwrap();
        let mut arrivals_batch = Vec::new();
        let mut budget = GroupBudget::open(&writer, &staged);
        fill(&mut input, &mut barrier, &mut arrivals_batch, 2, &side, &mut budget);
        stage_batch(&mut writer, &mut staged, &mut joined, arrivals_batch, &mut side).await;
        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].work.request.key, put(3, 3, "ready").key);
        assert_eq!(side.blocked_keys[&first.key()].len(), 1);
        arrivals.try_send(Submission::Flush(oneshot::channel().0)).unwrap();
        send.send(vec![first]).await.unwrap();
        fill(&mut input, &mut barrier, &mut Vec::new(), 1, &side, &mut budget);
        assert!(barrier.is_none());
        assert_eq!(input.len(), 1);
        let prefix = side.ready().await;
        assert_eq!(prefix.len(), 2);
        assert_eq!(prefix[0].key(), prefix[1].key());
        assert!(!side.is_empty());
        send.send(vec![last]).await.unwrap();
        assert_eq!(side.ready().await.len(), 1);
        assert!(side.is_empty());
    }

    #[tokio::test]
    async fn flush_waits_for_a_refresh_even_without_an_append_in_flight() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (mut first, mut reply) = work(put(1, 1, "miss"), epoch, basis);
        first.preparation = Preparation::Initial;
        let (later, mut later_reply) = work(put(2, 2, "later"), epoch, basis);
        let (input, mut receive) = mpsc::channel(2);
        input.try_send(Submission::Flush(oneshot::channel().0)).unwrap();
        input.try_send(Submission::Write(later)).unwrap();
        let (_control, mut controls) = mpsc::channel(1);
        let status = Observations {
            status: watch::channel(WriterStatus::of(&writer)).0,
            snapshot: watch::channel(None).0,
        };
        let mut revocations = RevocationPoll::new(writer.monotonic().now());
        let mut barrier = None;
        burst(&mut writer, &status, &mut receive, &mut barrier, &mut controls, &mut None, &mut revocations,
            first, Turn::Foreground(None)).await;
        let receipt = reply.try_recv().unwrap().unwrap().0;
        assert_eq!(writer.head().cut().basis, receipt.basis);
        assert!(matches!(barrier, Some(Submission::Flush(_))));
        assert_eq!(receive.len(), 1);
        assert!(matches!(later_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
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
        let (mut retry, retry_reply) = work(request.clone(), epoch, basis);
        retry.preparation = Preparation::Initial;
        retry.prefetched = Some(writer.writes().prefetch_at_snapshot(&request, &retry.claims).await.unwrap());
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
        let mut side = SideRefresh::default();
        stage_ready(&mut writer, &mut staged, &mut joined, &mut receive, &mut barrier, &controls, first, 4, &mut side).await;
        assert_eq!(staged.len(), 1);
        assert_eq!(side.blocked_keys.len(), 1);
        assert_eq!(side.blocked_keys.values().next().unwrap().len(), 1);
        assert!(matches!(barrier, Some(Submission::Flush(_))));
        assert_eq!(writer.seat.phase.writer().unwrap().next, Lsn(next.0 + 1));
        assert!(!writer.seat.phase.writer().unwrap().pipeline.is_deciding(&TxKey { namespace: None, key: request.key.clone() }));
        assert!(matches!(second_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        let authority = writer.authority().unwrap();
        let Staged { work, write } = staged.pop_front().unwrap();
        let receipts = writer.writes().commit_one(authority, write).await.unwrap().receipts();
        joined.answer(&writer, work, Ok(receipts.into_iter().next().unwrap())).await;
        let prefix = first_reply.await.unwrap().unwrap().0;
        while !side.is_empty() {
            let resumed = side.ready().await;
            assert_eq!(resumed[0].origin.premises().generation, Some(basis));
            stage_batch(&mut writer, &mut staged, &mut joined, resumed, &mut side).await;
        }
        assert!(matches!(barrier, Some(Submission::Flush(_))));
        assert_eq!(receive.len(), 1);
        assert_eq!(joined.len(), 1);
        assert_eq!(staged.len(), 1);
        let Staged { work, write } = staged.pop_front().unwrap();
        assert_eq!(write.at, Lsn(next.0 + 1));
        let receipts = writer.writes().commit_one(authority, write).await.unwrap().receipts();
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
        let mut side = SideRefresh::default();
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        for expected in [Preparation::Refreshed, Preparation::Pinned] {
            queued.prefetched = None;
            stage_batch(&mut writer, &mut staged, &mut joined, vec![queued], &mut side).await;
            assert!(staged.is_empty());
            queued = side.ready().await.pop().unwrap();
            assert!(queued.preparation == expected);
        }
        writer.seat.phase.writer_mut().unwrap().pipeline.next_generation();
        stage_batch(&mut writer, &mut staged, &mut joined, vec![queued], &mut side).await;
        assert!(reply.await.unwrap().unwrap_err().has_detail(public::GENERATION_ENDED));
        assert!(side.is_empty());
        assert!(staged.is_empty());
        assert_eq!(writer.seat.phase.writer().unwrap().next, next);
    }

    #[tokio::test]
    async fn disjoint_ready_writes_keep_their_witnesses_and_only_the_miss_refreshes() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        cell.at(1_000);
        writer.apply_transaction(&put(200, 0, "seed")).await.unwrap();
        let authority = writer.authority().unwrap();
        let pipeline = writer.write_view().new_pipeline().unwrap();
        writer.seat.phase.writer_mut().unwrap().pipeline = pipeline;
        let epoch = authority.epoch.0;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (mut c, c_reply) = work(put(1, 1, "miss"), epoch, basis);
        let (mut d, d_reply) = work(put(2, 2, "ready"), epoch, basis);
        let (mut e, e_reply) = work(put(3, 3, "ready"), epoch, basis);
        for (item, at) in [(&mut c, 9_000), (&mut d, 10_000), (&mut e, 11_000)] {
            cell.at(at);
            item.preparation = Preparation::Initial;
            let reads = writer.writes().prefetch_at_snapshot(&item.request, &item.claims).await.unwrap();
            item.prefetched = Some(reads);
        }
        let reads = &mut c.prefetched.as_mut().unwrap().reads;
        *reads = ReadSet::empty(reads.cut());
        let keys = [c.key(), d.key(), e.key()];
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let mut side = SideRefresh::default();
        cell.at(20_000);
        stage_batch(&mut writer, &mut staged, &mut joined, vec![c, d, e], &mut side).await;
        assert_eq!(staged.len(), 2);
        assert_eq!(staged[0].work.key(), keys[1]);
        assert_eq!(staged[1].work.key(), keys[2]);
        assert_eq!(side.blocked_keys.len(), 1);
        assert!(side.blocked_keys.contains_key(&keys[0]));
        let resumed = side.ready().await;
        assert_eq!(resumed.len(), 1);
        assert!(resumed[0].preparation == Preparation::Refreshed);
        assert!(resumed[0].prefetched.is_some());
        cell.at(30_000);
        stage_batch(&mut writer, &mut staged, &mut joined, resumed, &mut side).await;
        assert!(side.is_empty());
        assert_eq!(staged.len(), 3);
        assert_eq!(staged[2].work.key(), keys[0]);
        let (works, writes): (Vec<_>, Vec<_>) = staged.into_iter().map(|s| (s.work, s.write)).unzip();
        let receipts = writer.writes().commit_group(authority, writes).await.unwrap().receipts();
        for (work, receipt) in works.into_iter().zip(receipts) {
            joined.answer(&writer, work, Ok(receipt)).await;
        }
        // Ready writes decide in the 20s wave; only the miss refreshes into the 30s wave.
        let d = d_reply.await.unwrap().unwrap().0.system_time.0;
        let e = e_reply.await.unwrap().unwrap().0.system_time.0;
        let c = c_reply.await.unwrap().unwrap().0.system_time.0;
        assert!(d >= 20_000 && d < e && e < 30_000 && c >= 30_000, "d={d}, e={e}, c={c}");
    }

    #[tokio::test]
    async fn a_second_miss_pins_the_request_ahead_of_ready_work() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (mut first, _first) = work(put(1, 1, "miss"), epoch, basis);
        let (later, _later) = work(put(2, 2, "later"), epoch, basis);
        first.preparation = Preparation::Initial;
        let key = first.key();
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let mut side = SideRefresh::default();
        stage_batch(&mut writer, &mut staged, &mut joined, vec![first], &mut side).await;
        let mut resumed = side.ready().await;
        assert!(resumed[0].preparation == Preparation::Refreshed);
        resumed[0].prefetched = None;
        resumed.push(later);
        stage_batch(&mut writer, &mut staged, &mut joined, resumed, &mut side).await;
        assert!(staged.is_empty());
        assert_eq!(side.held.len(), 1);
        let mut pinned = side.ready().await;
        assert!(pinned[0].preparation == Preparation::Pinned);
        pinned[0].prefetched = None;
        stage_batch(&mut writer, &mut staged, &mut joined, pinned, &mut side).await;
        assert_eq!(staged[0].work.key(), key);
        let tail = side.ready().await;
        stage_batch(&mut writer, &mut staged, &mut joined, tail, &mut side).await;
        assert_eq!(staged.len(), 2);
        assert!(side.is_empty());
    }

    #[tokio::test]
    async fn withdrawal_settles_active_pending_and_same_key_refresh_waiters() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (mut first, first_reply) = work(put(1, 1, "first"), epoch, basis);
        let (mut retry, retry_reply) = work(first.request.as_ref().clone(), epoch, basis);
        let (mut next, next_reply) = work(put(2, 2, "pending"), epoch, basis);
        for item in [&mut first, &mut retry, &mut next] { item.preparation = Preparation::Initial; }
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let mut side = SideRefresh::default();
        stage_batch(&mut writer, &mut staged, &mut joined, vec![first], &mut side).await;
        stage_batch(&mut writer, &mut staged, &mut joined, vec![retry, next], &mut side).await;
        assert_eq!(side.active.as_ref().unwrap().remaining, 1);
        assert_eq!(side.pending.len(), 1);
        assert_eq!(side.blocked_keys.len(), 2);
        side.withdraw().await;
        assert!(side.is_empty());
        assert!(side.blocked_keys.is_empty());
        for mut reply in [first_reply, retry_reply, next_reply] {
            let error = reply.try_recv().unwrap().unwrap_err();
            assert_eq!(error.code, withdrawn().code);
            assert!(error.prior_use_unknown());
        }
    }

    #[test]
    fn refill_requires_publication_and_stops_at_the_turn_budget() {
        let mut intake = Turn::Foreground(None).intake(8, 3);
        assert_eq!(intake.limit(0), 8);
        assert_eq!(intake.limit(8), 0);
        intake.publish(2);
        assert_eq!(intake.limit(8), 2);
        intake.publish(16);
        assert_eq!(intake.limit(23), 1);
        assert_eq!(intake.limit(24), 0);
    }

    #[test]
    fn maintenance_turn_never_recycles_and_one_slot_cannot_split() {
        let mut intake = Turn::BeforePublication.intake(5, 2);
        assert_eq!(intake.limit(0), 5);
        intake.publish(3);
        assert_eq!(intake.limit(3), 2);
        assert_eq!(intake.limit(5), 0);
        assert_eq!(Turn::Foreground(None).intake(1, 16).limit(0), 1);
        assert_eq!(Turn::Foreground(None).intake(64, 1).limit(0), 64);
    }

    #[test]
    fn burst_drains_after_a_refusal() {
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
        let admitted = stage_ready(&mut writer, &mut staged, &mut joined, &mut receive, &mut None, &controls, first, 2, &mut SideRefresh::default()).await;
        assert_eq!(admitted, 2);
        assert!(staged.is_empty());
        assert_eq!(receive.len(), 1);
    }

    #[tokio::test]
    async fn hot_delta_single_seal_stops_at_zero() {
        hot_delta_burst(false, 48).await;
    }

    #[tokio::test]
    #[ignore = "release throughput comparison with 64 outstanding requests"]
    async fn hot_delta_compare_guarded_put() {
        hot_delta_burst(true, 64).await;
        hot_delta_burst(false, 64).await;
    }

    async fn hot_delta_burst(guarded: bool, balance: i64) {
        use super::super::decisions::tests::{typed_items_def, typed_items_table, typed_put, typed_submit};
        use rtdb_read::filter::{Predicate, ValidSelect};
        use rtdb_submit::submit::{Evidence, AtomicAdd, Guard, Mutation, Refusal};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.flush_cut.policy.max_age = std::time::Duration::from_secs(60);
        cell.at(10_000);
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let id = writer.database_id();
        let vis = rtdb_domain::scope::DecisionScope::unrestricted();
        let define = typed_submit(id, 1, vec![Mutation::Define(typed_items_def())], None);
        writer.writes().adapter_submit(epoch, [4; 32], define, vis.clone()).await.unwrap();
        let put = |n| typed_put(b"p", b"hot", b"same", n);
        let seed = typed_submit(id, 2, vec![put(balance)], None);
        let (send, mut input) = mpsc::channel(64);
        let (_control, mut controls) = mpsc::channel(1);
        let status = Observations {
            status: watch::channel(WriterStatus::of(&writer)).0,
            snapshot: watch::channel(None).0,
        };
        let mut revocations = RevocationPoll::new(writer.monotonic().now());
        // A cold writer admits at most 32 requests until it measures a group's retained bytes.
        let seed_request = GuardedWrite::adapter_admitted([4; 32], seed, vis.clone());
        let (first, mut seeded) = work(seed_request, epoch, writer.seat.phase.writer().unwrap().pipeline.generation());
        burst(&mut writer, &status, &mut input, &mut None, &mut controls, &mut None,
            &mut revocations, first, Turn::Foreground(None)).await;
        let since = seeded.try_recv().unwrap().unwrap().0.basis.position();
        writer.flush_cut.flow.clear_decision_cost();
        assert!(decision_window(&writer, writer.write_view().burst_capacity()) >= 64);
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let delta = |amount, max| Mutation::AtomicAdd(AtomicAdd {
            table: typed_items_table(), key: rtdb_schema::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"hot".to_vec() }, column: "count".into(),
            delta: amount, min: Some(0), max,
        });
        let mut replies = Vec::new();
        for i in 0..64 {
            let op = if guarded { put(balance - 1) } else { delta(-1, None) };
            let mut submit = typed_submit(id, 3 + i, vec![op], None);
            if guarded {
                submit.guards.push(Guard::Unchanged { since, predicate: Predicate {
                    table: typed_items_table(), partition_in: [b"p".to_vec()].into(),
                    partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
                } });
            }
            let request = GuardedWrite::adapter_admitted([4; 32], submit, vis.clone());
            let (client, reply) = work(request, epoch, basis);
            send.try_send(Submission::Write(client)).unwrap();
            replies.push(reply);
        }
        cell.at(20_000);
        let Submission::Write(first) = input.try_recv().unwrap() else { unreachable!() };
        let start = std::time::Instant::now();
        burst(&mut writer, &status, &mut input, &mut None, &mut controls, &mut None,
            &mut revocations, first, Turn::Foreground(None)).await;
        let elapsed = start.elapsed();
        assert!(input.is_empty());
        let mut accepted = Vec::new();
        for (i, mut reply) in replies.into_iter().enumerate() {
            let receipt = reply.try_recv().unwrap().unwrap().0;
            match receipt.adapter {
                Some(Evidence::Applied { head, .. }) => {
                    assert_eq!(i, accepted.len());
                    assert_eq!((head.cut.through, head.time), (receipt.basis.version(), Some(receipt.system_time)));
                    accepted.push((receipt.basis, receipt.system_time));
                }
                Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. })) if guarded => {}
                Some(Evidence::Unrecorded(Refusal::CounterBound { mutation: 0 })) if !guarded => {}
                other => panic!("client {i}: {other:?}"),
            }
        }
        assert_eq!(accepted.len(), if guarded { 1 } else { balance as usize });
        let view = writer.write_view();
        let mut packet = None;
        for (i, (cut, _)) in accepted.iter().copied().enumerate() {
            assert_eq!(cut.position(), accepted[0].0.position() + i as u64, "a reply names its own write, not its group");
            let found = view.adapter_cut_evidence(cut.position()).await.unwrap().unwrap();
            assert_eq!(packet.get_or_insert_with(|| found.clone()), &found);
        }
        let expected = balance - accepted.len() as i64;
        let probe = typed_submit(id, 90, vec![delta(-expected, Some(0))], None);
        let exact = writer.writes().adapter_submit(epoch, [4; 32], probe, vis).await.unwrap();
        assert!(matches!(exact.adapter, Some(Evidence::Applied { .. })), "{:?}", exact.adapter);
        let conflicts = if guarded { 64 - accepted.len() } else { 0 };
        eprintln!("guarded={guarded} initial={balance} conflicts={conflicts}/64 applied={} elapsed_ns={} commits/s={:.2}",
            accepted.len(), elapsed.as_nanos(), accepted.len() as f64 / elapsed.as_secs_f64());
    }

    #[tokio::test]
    async fn burst_groups_arrivals_during_decision_up_to_the_first_barrier() {
        use std::sync::Mutex;

        /// Hands in the queued submissions when the decision of the first write reads the monotonic clock.
        struct Arrivals {
            monotonic: Arc<dyn bijection_effects::Monotonic>,
            calls: std::sync::atomic::AtomicUsize,
            input: mpsc::Sender<Submission>,
            queued: Mutex<Vec<Submission>>,
        }

        impl bijection_effects::Monotonic for Arrivals {
            fn now(&self) -> bijection_effects::Tick {
                if self.calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= 2 {
                    for submission in self.queued.lock().unwrap().drain(..) {
                        self.input.try_send(submission).unwrap();
                    }
                }
                self.monotonic.now()
            }

            fn sleep_until(&self, deadline: bijection_effects::Tick) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
                self.monotonic.sleep_until(deadline)
            }

            fn yield_now(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
                self.monotonic.yield_now()
            }

            fn cooperate(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
                self.monotonic.cooperate()
            }
        }

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (first, first_reply) = work(put(1, 1, "first"), epoch, basis);
        let (mut second, _) = work(put(2, 2, "second"), epoch, basis);
        let (local, second_reply) = oneshot::channel();
        second.origin = Origin::Local(local);
        let (third, mut third_reply) = work(put(3, 3, "third"), epoch, basis);
        let (input, mut receive) = mpsc::channel(3);
        let (_control, mut controls) = mpsc::channel(1);
        let arrivals = Arc::new(Arrivals {
            monotonic: writer.monotonic(),
            calls: std::sync::atomic::AtomicUsize::new(0),
            input,
            queued: Mutex::new(vec![
                Submission::Write(second),
                Submission::Flush(oneshot::channel().0),
                Submission::Write(third),
            ]),
        });
        let status = Observations {
            status: watch::channel(WriterStatus::of(&writer)).0,
            snapshot: watch::channel(None).0,
        };
        let mut revocations = RevocationPoll::new(writer.monotonic().now());
        let mut barrier = None;
        writer.options.monotonic = arrivals;
        burst(&mut writer, &status, &mut receive, &mut barrier, &mut controls, &mut None, &mut revocations, first, Turn::Foreground(None)).await;

        assert!(matches!(barrier, Some(Submission::Flush(_))));
        assert!(matches!(third_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert!(matches!(receive.try_recv(), Ok(Submission::Write(_))));
        let a = first_reply.await.unwrap().unwrap().0;
        let b = second_reply.await.unwrap().unwrap();
        let (first, second) = (a.basis, b.basis);
        assert_eq!(second.position(), first.position() + 1);
        let stream = writer.state().stream;
        let left = stream.lsn(first.version()).unwrap();
        let right = stream.lsn(second.version()).unwrap();
        let answers = |rows| {
            let mut slots = Published::fixture(writer.database_id(), (left.0, right.0), rows).slots();
            let mut answer = |key| slots.answer(key).map(Answer::into_receipt);
            let pair = (answer(&a.key), answer(&b.key));
            assert_eq!(answer(&a.key), None);
            pair
        };
        assert_eq!(answers(vec![a.clone(), b.clone()]), (Some(a.clone()), Some(b.clone())));
        assert_eq!(answers(vec![b.clone()]), (None, Some(b.clone())));
        assert_eq!(answers(vec![a.clone()]), (Some(a.clone()), None));
        let wrong = Receipt { key: b.key.clone(), ..a.clone() };
        assert_eq!(answers(vec![wrong, b.clone()]), (None, Some(b.clone())));
        let mut guarded = b.clone();
        guarded.reservation_guard = Some(rtdb_submit::submit::Guard::Global {
            record: rtdb_submit::submit::GlobalRef::Named(vec![1]), generation: Version(1),
        });
        for rows in [
            vec![], vec![b.clone(), a.clone()], vec![a.clone(), b.clone(), b.clone()],
            vec![a.clone(), guarded],
            vec![a.clone(), Receipt { basis: Basis::new([0xff; 16], b.basis.position()), ..b.clone() }],
            vec![a.clone(), Receipt { basis: Basis::new(b.basis.database_id(), b.basis.position() + 1), ..b.clone() }],
            vec![a.clone(), Receipt { replayed: true, ..b.clone() }],
        ] {
            assert_eq!(answers(rows), (None, None));
        }
        let view = writer.write_view();
        let first_packet = view.adapter_cut_evidence(first.position()).await.unwrap().unwrap();
        let second_packet = view.adapter_cut_evidence(second.position()).await.unwrap().unwrap();
        assert_eq!(first_packet, second_packet);
    }

    #[tokio::test]
    async fn a_concurrent_retry_with_stale_epochs_joins_the_original_and_a_distinct_key_refuses() {
        use rtdb_domain::table_versions::{VersionExpectation, VersionMismatch};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let generation = database.seat.phase.serving().unwrap().pipeline.generation();
        let writer = WriterHandle::new(database);
        let request = put(1, 1, "same");
        let (first, original) = work(request.clone(), epoch, generation);
        let (mut retry, joined) = work(request.clone(), epoch, generation);
        let (mut fresh, refused) = work(put(2, 2, "other"), epoch, generation);
        for pending in [&mut retry, &mut fresh] {
            let Origin::Typed { options, .. } = &mut pending.origin else { unreachable!() };
            options.versions = VersionExpectation::new(Some(u64::MAX - 1), None, vec![]);
        }
        writer.enqueue_ready_writes([
            (Arc::unwrap_or_clone(first.request), first.origin),
            (Arc::unwrap_or_clone(retry.request), retry.origin),
            (Arc::unwrap_or_clone(fresh.request), fresh.origin),
        ]).await;
        let receipt = original.await.unwrap().unwrap().0;
        let replay = joined.await.unwrap().unwrap().0;
        assert!(replay.replayed);
        assert_eq!(replay.basis, receipt.basis);
        assert!(VersionMismatch::of_anomaly(&refused.await.unwrap().err().unwrap()).unwrap().changed.catalog);
        writer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_version_mismatch_leaves_the_key_fresh() {
        use rtdb_domain::table_versions::{VersionExpectation, VersionMismatch};
        use rtdb_tx_contract::premises::FreshPremises;
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let generation = writer.seat.phase.serving().unwrap().pipeline.generation();
        let (first, _) = work(put(1, 1, "same"), epoch, generation);
        let stale = VersionExpectation::new(Some(u64::MAX), None, vec![]).unwrap();
        let premises = |versions| FreshPremises { generation: Some(generation), versions: Some(versions) };
        let error = writer.apply_serial_transaction(&first.request, TransactionOrder::Bound { epoch }, premises(&stale))
            .await.err().unwrap();
        let mismatch = VersionMismatch::of_anomaly(&error).unwrap();
        assert!(mismatch.changed.catalog);
        let fresh = VersionExpectation::new(Some(mismatch.observed.catalog), None, vec![]).unwrap();
        let receipt = writer.apply_serial_transaction(&first.request, TransactionOrder::Bound { epoch }, premises(&fresh)).await.unwrap().into_receipt();
        let replay = writer.apply_serial_transaction(&first.request, TransactionOrder::Bound { epoch }, premises(&stale)).await.unwrap().into_receipt();
        assert_eq!(receipt.basis, replay.basis);
    }

    #[tokio::test]
    async fn only_the_original_at_the_waiters_offset_can_answer_publication() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let generation = writer.seat.phase.serving().unwrap().pipeline.generation();
        let (first, _) = work(put(1, 1, "same"), epoch, generation);
        let (other, _) = work(put(2, 1, "same"), epoch, generation);
        let receipt = writer.apply_serial_transaction(&first.request, TransactionOrder::Bound { epoch },
            rtdb_tx_contract::premises::FreshPremises { generation: Some(generation), versions: None }).await.unwrap().into_receipt();
        let at = writer.state().stream.lsn(receipt.basis.version()).unwrap();
        let key = first.key();
        let group = |rows| Published::fixture(writer.database_id(), (at.0, at.0 + 1), rows);
        assert_eq!(applied_receipt(&key.key, at, group(vec![receipt.clone()])).unwrap().into_receipt(), receipt);
        let database = writer.database_id();
        let at_version = |version| Receipt { basis: Basis::new(database, version), ..receipt.clone() };
        for (physical, offset, logical) in [(1, 2, 3), (5, -2, 3), (3 + (1 << 63), i64::MIN, 3)] {
            let row = at_version(logical);
            assert_eq!(reply::unique(vec![row.clone()], database, offset, physical, &key.key), Some(row.clone()));
            let mut cursor = sparse::slots(VecDeque::from([row.clone()]), physical, physical, database, offset);
            assert_eq!(cursor.answer(&key.key), Some(row));
            assert_eq!(cursor.answer(&key.key), None);
        }
        // Either endpoint can translate outside the logical domain.
        // A representable neighbour must still be answered at its slot.
        let mut low = sparse::slots(VecDeque::from([at_version(0)]), 1, 2, database, -2);
        assert_eq!(low.answer(&key.key), None);
        assert_eq!(low.answer(&key.key), Some(at_version(0)));
        assert_eq!(reply::unique(vec![at_version(0)], database, -2, 1, &key.key), None);
        let mut holes = sparse::slots(VecDeque::from([at_version(5), at_version(9)]), 1, 50, database, 4);
        assert_eq!(holes.answer(&other.key().key), None);
        for _ in 0..3 {
            assert_eq!(holes.answer(&key.key), None);
        }
        assert_eq!(holes.answer(&key.key), Some(at_version(9)));
        for _ in 0..50 {
            assert_eq!(holes.answer(&key.key), None);
        }
        let mut high = sparse::slots(VecDeque::from([at_version(u64::MAX)]), u64::MAX - 1, u64::MAX, database, 1);
        assert_eq!(high.answer(&key.key), Some(at_version(u64::MAX)));
        assert_eq!(high.answer(&key.key), None);
        assert_eq!(reply::unique(vec![at_version(u64::MAX)], database, 1, u64::MAX, &key.key), None);
        let foreign = Receipt { basis: Basis::new([0xff; 16], receipt.basis.position()), ..receipt.clone() };
        assert_eq!(applied_receipt(&key.key, at, group(vec![foreign.clone(), receipt.clone()])).unwrap().into_receipt(), receipt);
        for refusal in [
            applied_receipt(&key.key, at, group(vec![foreign])),
            applied_receipt(&key.key, at, group(vec![receipt.clone(), receipt.clone()])),
            applied_receipt(&key.key, at, group(vec![])),
            applied_receipt(&key.key, Lsn(at.0 + 1), group(vec![receipt.clone()])),
            applied_receipt(&key.key, at, Published::fixture(database, (at.0 + 1, at.0 + 2), vec![receipt.clone()])),
            applied_receipt(&key.key, at, Published::fixture([0xff; 16], (at.0, at.0 + 1), vec![receipt.clone()])),
            applied_receipt(&other.key().key, at, group(vec![receipt.clone()])),
            applied_receipt(&key.key, at, group(vec![Receipt { replayed: true, ..receipt }])),
        ] {
            let error = refusal.unwrap_err();
            assert_eq!(error.code, crate::errors::MISSING_RECEIPT);
            assert!(error.prior_use_unknown());
        }
    }

    #[tokio::test]
    async fn missing_publication_evidence_settles_joined_retries_even_after_a_receiver_drops() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let basis = writer.seat.phase.serving().unwrap().pipeline.generation();
        let request = put(1, 1, "same");
        let (original, mut primary) = work(request.clone(), epoch, basis);
        let (cancelled, lost) = work(request.clone(), epoch, basis);
        let (retry, mut remaining) = work(request, epoch, basis);
        let mut joined = JoinedRetries::default();
        joined.retries.insert(original.key(), vec![cancelled, retry]);
        drop(lost);

        joined.answer(&writer, original, Err(missing_receipt())).await;

        assert_eq!(joined.len(), 0);
        for reply in [&mut primary, &mut remaining] {
            let error = reply.try_recv().unwrap().unwrap_err();
            assert_eq!(error.code, crate::errors::MISSING_RECEIPT);
            assert!(error.prior_use_unknown());
        }
    }

    #[tokio::test]
    async fn lost_interior_reply_replays_from_the_successors_checkpoint() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        database.options.flush_max_age = std::time::Duration::from_secs(60);
        database.flush_cut.policy.max_age = std::time::Duration::from_secs(60);
        database.apply_transaction(&put(99, 99, "seed")).await.unwrap();
        let stream = database.state().stream;
        let seat = database.db_log.seat().unwrap().clone();
        let writer = WriterHandle::new(database);
        let (left, first) = oneshot::channel();
        let (middle, lost) = oneshot::channel();
        let (right, last) = oneshot::channel();
        let (duplicate, joined) = oneshot::channel();
        let request = put(2, 2, "same");
        writer.enqueue_ready_writes([
            (put(1, 1, "same"), Origin::Local(left)),
            (request.clone(), Origin::Local(middle)),
            (put(3, 3, "same"), Origin::Local(right)),
            (request.clone(), Origin::Local(duplicate)),
        ]).await;
        drop(lost);
        let first = first.await.unwrap().unwrap();
        let last = last.await.unwrap().unwrap();
        let original = writer.tx_status(&request.key).await.unwrap();
        let duplicate = joined.await.unwrap().unwrap();
        assert!(duplicate.replayed);
        assert_eq!((&duplicate.key, duplicate.basis, duplicate.system_time), (&original.key, original.basis, original.system_time));
        let at = stream.lsn(original.basis.version()).unwrap();
        let packet = writer.adapter_cut_evidence(original.basis.position()).await.unwrap().unwrap();
        assert_eq!(stream.lsn(first.basis.version()), Some(Lsn(at.0 - 1)));
        assert_eq!(stream.lsn(last.basis.version()), Some(Lsn(at.0 + 1)));
        assert!(packet.first().0 <= at.0 - 1 && packet.last().0 >= at.0 + 1);
        let checkpoint = writer.retained_root(None).await.unwrap();
        assert!(checkpoint.0 >= packet.last().0);
        writer.shutdown().await.unwrap();
        let mut successor = cell.writer(DATABASE, 2).await;
        assert!(successor.seat_status().opened_checkpoint().unwrap().0 >= checkpoint.0);
        let before = successor.head().cut();
        for member in [&first, &original, &last] {
            let found = successor.writes().tx_status(&member.key).await.unwrap();
            assert_eq!((&found.key, found.basis, found.system_time, &found.outcome),
                (&member.key, member.basis, member.system_time, &member.outcome));
        }
        let conflict = successor.writes().transact(&put(2, 2, "changed")).await.unwrap_err();
        assert_eq!(conflict.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
        let replay = successor.writes().transact(&request).await.unwrap();
        assert!(replay.replayed);
        assert_eq!((replay.key, replay.basis, replay.system_time, replay.outcome),
            (original.key, original.basis, original.system_time, original.outcome));
        assert_eq!(successor.head().cut(), before);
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
        let applied = writer.apply_serial_transaction(&request, TransactionOrder::Bound { epoch }, rtdb_tx_contract::premises::FreshPremises { generation: Some(old_basis), ..rtdb_tx_contract::premises::FreshPremises::NONE })
            .await.unwrap().into_receipt();
        let pipeline = &mut writer.seat.phase.writer_mut().unwrap().pipeline;
        pipeline.next_generation();
        let current_basis = pipeline.generation();
        let (current, current_reply) = work(request.clone(), epoch, current_basis);
        let (ended, ended_reply) = work(request, epoch, old_basis);
        let (fresh, mut fresh_reply) = work(put(2, 2, "fresh"), epoch, current_basis);
        let (vacant, vacant_reply) = work(put(3, 3, "refused"), epoch, old_basis);
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();

        stage_batch(&mut writer, &mut staged, &mut joined, vec![current, ended, fresh, vacant], &mut SideRefresh::default()).await;

        let expected = Receipt { replayed: true, ..applied };
        assert_eq!(current_reply.await.unwrap().unwrap().0, expected);
        assert_eq!(ended_reply.await.unwrap().unwrap().0, expected);
        let refusal = vacant_reply.await.unwrap().unwrap_err();
        assert!(refusal.has_detail(public::GENERATION_ENDED));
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
        writer.seat.phase.recover();
        assert!(writer.authority().is_err());
        let (queued, reply) = work(put(1, 1, "decided before recovery"), epoch, interrupted);
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();

        stage_batch(&mut writer, &mut staged, &mut joined, vec![queued], &mut SideRefresh::default()).await;

        assert!(!writer.seat.phase.recovering());
        assert!(writer.authority().is_ok());
        let refusal = reply.await.unwrap().unwrap_err();
        assert!(refusal.has_detail(public::GENERATION_ENDED), "{refusal:?}");
        assert!(refusal.prior_use_unknown());
        let current = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (retried, mut retried_reply) = work(put(1, 1, "decided before recovery"), epoch, current);
        stage_batch(&mut writer, &mut staged, &mut joined, vec![retried], &mut SideRefresh::default()).await;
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

        stage_batch(&mut writer, &mut staged, &mut joined, vec![original], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1);
        writer.seat.phase.writer_mut().unwrap().pipeline.next_generation();
        stage_batch(&mut writer, &mut staged, &mut joined, vec![retry], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1);
        assert_eq!(joined.len(), 1);
        assert!(joined.retries.values().flatten().all(|work| work.prefetched.is_none()));
        assert!(matches!(retry_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));

        let Staged { work, write } = staged.pop_front().unwrap();
        let authority = writer.authority().unwrap();
        let receipts = writer.writes().commit_one(authority, write).await.unwrap().receipts();
        let [applied]: [Receipt; 1] = receipts.try_into().unwrap();
        joined.answer(&writer, work, Ok(applied.clone())).await;

        assert_eq!(original_reply.await.unwrap().unwrap().0, applied);
        assert_eq!(retry_reply.await.unwrap().unwrap().0, Receipt { replayed: true, ..applied });
    }

    /// The second delta is refused because the first one took the last unit, and the first is only staged. Until the log
    /// acknowledges the first, the refusal names a write that may never be stored.
    #[tokio::test]
    async fn a_refusal_judged_on_a_staged_write_waits_for_that_write() {
        use super::super::decisions::tests::{typed_items_def, typed_items_table, typed_put, typed_submit};
        use rtdb_submit::submit::{Evidence, AtomicAdd, Mutation, Refusal};
        for stored in [true, false] {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
            let id = writer.database_id();
            let vis = rtdb_domain::scope::DecisionScope::unrestricted();
            for setup in [
                typed_submit(id, 1, vec![Mutation::Define(typed_items_def())], None),
                typed_submit(id, 2, vec![typed_put(b"p", b"hot", b"same", 1)], None),
            ] {
                writer.writes().adapter_submit(epoch, [4; 32], setup, vis.clone()).await.unwrap();
            }
            let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
            let take = |key| {
                let delta = Mutation::AtomicAdd(AtomicAdd {
                    table: typed_items_table(), key: rtdb_schema::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"hot".to_vec() }, column: "count".into(),
                    delta: -1, min: Some(0), max: None,
                });
                work(GuardedWrite::adapter_admitted([4; 32], typed_submit(id, key, vec![delta], None), vis.clone()), epoch, basis)
            };
            let (first, first_reply) = take(3);
            let (second, mut second_reply) = take(4);
            let mut staged = VecDeque::new();
            let mut joined = JoinedRetries::default();
            stage_batch(&mut writer, &mut staged, &mut joined, vec![first, second], &mut SideRefresh::default()).await;
            assert_eq!((staged.len(), joined.held.len()), (1, 1));
            joined.release(&writer).await;
            assert!(matches!(second_reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));

            let Staged { work, write } = staged.pop_front().unwrap();
            if stored {
                let authority = writer.authority().unwrap();
                let receipts = writer.writes().commit_one(authority, write).await.unwrap().receipts();
                let [applied]: [Receipt; 1] = receipts.try_into().unwrap();
                joined.answer(&writer, work, Ok(applied.clone())).await;
                joined.release(&writer).await;
                assert_eq!(first_reply.await.unwrap().unwrap().0, applied);
                let refused = second_reply.await.unwrap().unwrap().0;
                assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::CounterBound { mutation: 0 })));
                assert_eq!(refused.basis, applied.basis);
            } else {
                joined.fail(work, withdrawn());
                joined.withdraw_held();
                for reply in [first_reply, second_reply] {
                    let error = reply.await.unwrap().unwrap_err();
                    assert!(error.is(&Kind::Interrupted(rtdb_value::error::InterruptedKind::Withdrawn)), "{error:?}");
                }
            }
            assert!(joined.held.is_empty());
        }
    }

    /// The group is stored before the successor claims the head, and the retry joins before the writer publishes it. The
    /// group's own waiter is answered. The retry follows the successor, which may have undone the receipt by then.
    #[tokio::test]
    async fn a_retry_that_joined_a_deposed_writer_is_unknown_and_the_original_still_answers() {
        for deposed in [true, false] {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
            let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
            let request = put(1, 1, "once");
            let (original, original_reply) = work(request.clone(), epoch, basis);
            let (retry, retry_reply) = work(request, epoch, basis);
            let mut staged = VecDeque::new();
            let mut joined = JoinedRetries::default();
            for arrival in [original, retry] {
                stage_batch(&mut writer, &mut staged, &mut joined, vec![arrival], &mut SideRefresh::default()).await;
            }
            assert_eq!((staged.len(), joined.len()), (1, 1));

            let Staged { work, write } = staged.pop_front().unwrap();
            let authority = writer.authority().unwrap();
            let [applied]: [Receipt; 1] = writer.writes().commit_one(authority, write).await.unwrap().receipts().try_into().unwrap();
            let _successor = if deposed { Some(cell.writer(DATABASE, 2).await) } else { None };
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            assert!(!writer.db_log.seat().unwrap().leads());
            joined.answer(&writer, work, Ok(applied.clone())).await;

            assert_eq!(original_reply.await.unwrap().unwrap().0, applied);
            let retried = retry_reply.await.unwrap();
            if deposed {
                let refused = retried.unwrap_err();
                assert_eq!(refused.code.name, "rtdb/no-writer");
                assert!(refused.prior_use_unknown());
            } else {
                assert_eq!(retried.unwrap().0, Receipt { replayed: true, ..applied });
            }
        }
    }

    #[tokio::test]
    async fn pipelined_preparation_commits_groups_in_order_and_handles_retry_with_preparing_batch() {
        use std::time::Duration;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let database = cell.writer(DATABASE, 1).await;
        let preparations = Arc::clone(&database.write_state.preparations);
        let writer = WriterHandle::new(database);

        let (r1_tx, r1_rx) = oneshot::channel();
        let (r2_tx, r2_rx) = oneshot::channel();
        let (r3_tx, r3_rx) = oneshot::channel();
        writer.enqueue_ready_writes([(put(1, 1, "first"), Origin::Local(r1_tx))]).await;
        let first = tokio::time::timeout(Duration::from_secs(5), r1_rx).await.unwrap().unwrap().unwrap();

        preparations.arm();
        let releaser = tokio::spawn(async move {
            preparations.started.subscribe().wait_for(|started| *started >= 1).await.unwrap();
            preparations.release();
        });
        writer.enqueue_ready_writes([
            (put(2, 2, "second"), Origin::Local(r2_tx)),
            (put(3, 3, "third"), Origin::Local(r3_tx)),
        ]).await;
        let second = tokio::time::timeout(Duration::from_secs(5), r2_rx).await.unwrap().unwrap().unwrap();
        let third = tokio::time::timeout(Duration::from_secs(5), r3_rx).await.unwrap().unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(5), releaser).await.unwrap().unwrap();
        assert!(second.basis.position() > first.basis.position());
        assert_eq!(third.basis.position(), second.basis.position() + 1);
        assert!(first.system_time < second.system_time);
        assert!(second.system_time < third.system_time);
    }

    #[tokio::test]
    async fn burst_stage_drain_pending_cancels_preparing_task_and_returns_waiters() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        let basis = writer.seat.phase.writer().unwrap().pipeline.generation();
        let (item, reply) = work(put(1, 1, "preparing"), epoch.epoch.0, basis);
        let (started_tx, started_rx) = oneshot::channel();
        let (dropped_tx, dropped_rx) = oneshot::channel::<()>();
        let mut stage: BurstStage<Authority, Preparing, Work, AttemptError> = BurstStage::Preparing {
            preparing: Preparing {
                waiters: vec![item],
                through: Lsn(2),
                started: writer.monotonic().now(),
                task: AbortOnDropHandle::new(tokio::spawn(async move {
                    let _guard = dropped_tx;
                    let _ = started_tx.send(());
                    std::future::pending::<(Authority, std::result::Result<Prepared, AttemptError>)>().await
                })),
            },
            gate: SendGate::Open,
        };
        started_rx.await.unwrap();
        let mut joined = JoinedRetries::default();
        for work in stage.drain_pending_waiters(|prep| prep.waiters) {
            joined.fail(work, withdrawn());
        }
        assert!(stage.is_idle());
        let error = reply.await.unwrap().unwrap_err();
        assert_eq!(error.code, withdrawn().code);
        assert!(dropped_rx.await.is_err());
    }

    #[test]
    fn burst_stage_interleaving_simulation_preserves_waiters_order_and_liveness() {
        use std::collections::BTreeSet;

        #[derive(Clone, Copy)]
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                let mut x = self.0;
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                self.0 = x;
                x
            }
            fn pick(&mut self, upper: usize) -> usize { (self.next() as usize) % upper }
            fn chance(&mut self, num: u64, den: u64) -> bool { (self.next() % den) < num }
        }

        #[derive(Clone, Copy, Debug)]
        struct SimAuth;
        #[derive(Clone, Debug)]
        struct SimBatch {
            lsns: Vec<u64>,
        }
        #[derive(Debug)]
        struct SimPrep {
            waiters: Vec<usize>,
            batch: SimBatch,
        }
        #[derive(Debug)]
        struct SimFlight {
            waiters: Vec<usize>,
            batch: SimBatch,
            holds: bool,
        }
        #[derive(Clone, Copy, Debug)]
        enum SimErr {
            Local,
            Unreachable,
            Unknown,
        }

        fn check_accounting(
            total_admitted: usize,
            committed_lsn: u64,
            stage: &BurstStage<SimAuth, SimPrep, usize, SimErr>,
            staged: &VecDeque<(usize, u64)>,
            unclaimed: &VecDeque<(Vec<usize>, SimBatch)>,
            flight: &VecDeque<SimFlight>,
            settled_ok: &[(usize, u64)],
            settled_err: &[usize],
        ) {
            assert!(stage.agrees(flight.len(), unclaimed.len()));
            let mut seen = BTreeSet::new();
            let mut record = |id: usize| {
                assert!(id < total_admitted, "waiter id {id} out of range {total_admitted}");
                assert!(seen.insert(id), "waiter id {id} duplicated");
            };
            for (id, _) in staged { record(*id); }
            for (ws, _) in unclaimed { for id in ws { record(*id); } }
            for f in flight { for id in &f.waiters { record(*id); } }
            match stage {
                BurstStage::Idle | BurstStage::Ready { .. } => {}
                BurstStage::Preparing { preparing, .. } => { for id in &preparing.waiters { record(*id); } }
                BurstStage::Stopped { waiters, .. } => { for id in waiters { record(*id); } }
            }
            for (id, _) in settled_ok { record(*id); }
            for id in settled_err { record(*id); }
            assert_eq!(seen.len(), total_admitted, "waiter accounting leak");
            let live_count = staged.len()
                + unclaimed.iter().map(|(w, _)| w.len()).sum::<usize>()
                + stage.pending_waiter_count(|p| p.waiters.len())
                + flight.iter().map(|f| f.waiters.len()).sum::<usize>();
            assert_eq!(live_count + settled_ok.len() + settled_err.len(), total_admitted);

            // Flight + unclaimed LSNs must be contiguous starting immediately after committed_lsn,
            // except after a head-of-line send refusal that moved the failed batch into `Stopped`
            // (which the loop immediately drains together with `unclaimed`).
            if !matches!(stage, BurstStage::Stopped { .. }) {
                let mut expected_lsn = committed_lsn + 1;
                for f in flight {
                    for &lsn in &f.batch.lsns {
                        assert_eq!(lsn, expected_lsn, "in-flight LSN order mismatch");
                        expected_lsn += 1;
                    }
                }
                for (_, b) in unclaimed {
                    for &lsn in &b.lsns {
                        assert_eq!(lsn, expected_lsn, "unclaimed LSN order mismatch");
                        expected_lsn += 1;
                    }
                }
            }
        }

        for seed in 1u64..=256 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).max(1));
            let pipeline_depth = [1usize, 2, 3, 4][rng.pick(4)];
            let group_cap = [1usize, 2, 3][rng.pick(3)];
            let max_admitted = 4 + rng.pick(16);

            let mut stage: BurstStage<SimAuth, SimPrep, usize, SimErr> = BurstStage::Idle;
            let mut staged: VecDeque<(usize, u64)> = VecDeque::new();
            let mut unclaimed: VecDeque<(Vec<usize>, SimBatch)> = VecDeque::new();
            let mut flight: VecDeque<SimFlight> = VecDeque::new();
            let mut settled_ok: Vec<(usize, u64)> = Vec::new();
            let mut settled_err: Vec<usize> = Vec::new();

            let mut committed_lsn = 0u64;
            let mut next_lsn = 1u64;
            let mut total_admitted = 0usize;
            let mut resent = false;
            let mut flush_due = false;

            let initial = 1 + rng.pick(4);
            for _ in 0..initial.min(max_admitted) {
                staged.push_back((total_admitted, next_lsn));
                total_admitted += 1;
                next_lsn += 1;
            }

            let mut steps = 0usize;
            let mut terminated = false;
            while steps < 10_000 {
                steps += 1;
                check_accounting(total_admitted, committed_lsn, &stage, &staged, &unclaimed, &flight, &settled_ok, &settled_err);

                // Dispatch loop mirroring drive()
                while stage.can_dispatch(flight.len(), pipeline_depth) {
                    if stage.is_idle() {
                        if staged.is_empty() { break; }
                        if rng.chance(1, 20) {
                            stage.stop(Vec::new(), SimErr::Local);
                            break;
                        }
                        stage.acquire(SimAuth);
                    }
                    let (waiters, batch) = match unclaimed.pop_front() {
                        Some(pair) => pair,
                        None => {
                            if staged.is_empty() { break; }
                            let mut waiters = Vec::new();
                            let mut lsns = Vec::new();
                            while waiters.len() < group_cap && !staged.is_empty() {
                                let (id, lsn) = staged.pop_front().unwrap();
                                waiters.push(id);
                                lsns.push(lsn);
                            }
                            let batch = SimBatch {
                                lsns,
                            };
                            if !flight.is_empty() {
                                assert!(stage.start_preparing(|_auth| SimPrep { waiters, batch }));
                                break;
                            }
                            if rng.chance(1, 20) {
                                stage.stop(waiters, SimErr::Local);
                                break;
                            }
                            (waiters, batch)
                        }
                    };
                    // Simulate send outcome
                    let _ = stage.authority().expect("Ready holds authority");
                    match rng.pick(10) {
                        0..=8 => {
                            let holds = rng.chance(1, 8);
                            flight.push_back(SimFlight { waiters, batch, holds });
                        }
                        _ => {
                            stage.on_send_refused(waiters, batch, SimErr::Unreachable, !flight.is_empty(), &mut unclaimed);
                            break;
                        }
                    }
                }

                check_accounting(total_admitted, committed_lsn, &stage, &staged, &unclaimed, &flight, &settled_ok, &settled_err);

                if flight.is_empty() {
                    if let Some((waiters, _error)) = stage.take_stopped() {
                        for (ws, _) in unclaimed.drain(..) { settled_err.extend(ws); }
                        settled_err.extend(waiters);
                        for (id, _) in staged.drain(..) { settled_err.push(id); }
                        terminated = true;
                        break;
                    }
                    if !stage.is_preparing() && unclaimed.is_empty() && staged.is_empty() {
                        terminated = true;
                        break;
                    }
                    if !unclaimed.is_empty() && stage.authority().is_some() {
                        // authority.ready().await completes -> retry send
                        continue;
                    }
                }

                // Choose one enabled async event from select!
                let can_land = !flight.is_empty();
                let can_prep = stage.is_preparing();
                let can_arrive = stage.allows_intake() && !flush_due && total_admitted < max_admitted;
                let mut choices = Vec::new();
                if can_land { choices.push(0); }
                if can_prep { choices.push(1); }
                if can_arrive { choices.push(2); }
                assert!(!choices.is_empty(), "deadlock in simulation seed {seed}");

                match choices[rng.pick(choices.len())] {
                    2 => {
                        if rng.chance(1, 5) {
                            flush_due = true;
                        } else {
                            let count = 1 + rng.pick(3).min(max_admitted - total_admitted);
                            for _ in 0..count {
                                staged.push_back((total_admitted, next_lsn));
                                total_admitted += 1;
                                next_lsn += 1;
                            }
                        }
                    }
                    1 => {
                        let (prep, gate) = stage.take_preparing().unwrap();
                        let outcome = match rng.pick(12) {
                            0 => Ok((SimAuth, Err(SimErr::Local))),
                            1 => Err(SimErr::Local),
                            _ => Ok((SimAuth, Ok(prep.batch))),
                        };
                        stage.finish_preparing(gate, prep.waiters, outcome, &mut unclaimed);
                    }
                    0 => {
                        let landed = flight.pop_front().unwrap();
                        stage.on_landing(flight.len());
                        match rng.pick(12) {
                            0..=7 => {
                                // Ok landing -> publish
                                if rng.chance(1, 20) {
                                    // publish_staged_burst failed -> abandon & fail
                                    let pending = stage.drain_pending_waiters(|p| p.waiters);
                                    for f in flight.drain(..) { settled_err.extend(f.waiters); }
                                    settled_err.extend(pending);
                                    for (ws, _) in unclaimed.drain(..) { settled_err.extend(ws); }
                                    settled_err.extend(landed.waiters);
                                    for (id, _) in staged.drain(..) { settled_err.push(id); }
                                    terminated = true;
                                    break;
                                }
                                for (id, lsn) in landed.waiters.into_iter().zip(landed.batch.lsns) {
                                    assert_eq!(lsn, committed_lsn + 1);
                                    committed_lsn = lsn;
                                    settled_ok.push((id, lsn));
                                }
                                if flight.is_empty() && unclaimed.is_empty() && stage.authority_mut().is_some() && rng.chance(1, 8) {
                                    stage.clear_to_idle();
                                }
                            }
                            8 | 9 => {
                                // Definite failure
                                let mut failures = vec![(landed.waiters, landed.batch, SimErr::Unreachable)];
                                let mut all_definite = true;
                                while let Some(later) = flight.pop_front() {
                                    if rng.chance(1, 6) {
                                        all_definite = false;
                                        failures.push((later.waiters, later.batch, SimErr::Unknown));
                                    } else {
                                        failures.push((later.waiters, later.batch, SimErr::Unreachable));
                                    }
                                }
                                if all_definite && !resent && !stage.is_stopped() {
                                    stage.reopen_gate();
                                    if let Some((prep, gate)) = stage.take_preparing() {
                                        let outcome = if rng.chance(1, 6) {
                                            Ok((SimAuth, Err(SimErr::Local)))
                                        } else {
                                            Ok((SimAuth, Ok(prep.batch)))
                                        };
                                        stage.finish_preparing(gate, prep.waiters, outcome, &mut unclaimed);
                                    }
                                    resent = true;
                                    for (w, b, _) in failures.into_iter().rev() {
                                        unclaimed.push_front((w, b));
                                    }
                                } else {
                                    let mut iter = failures.into_iter();
                                    let (first_w, _, _) = iter.next().unwrap();
                                    for (later_w, _, _) in iter { settled_err.extend(later_w); }
                                    settled_err.extend(stage.drain_pending_waiters(|p| p.waiters));
                                    for (ws, _) in unclaimed.drain(..) { settled_err.extend(ws); }
                                    settled_err.extend(first_w);
                                    for (id, _) in staged.drain(..) { settled_err.push(id); }
                                    terminated = true;
                                    break;
                                }
                            }
                            _ => {
                                // Unknown landing -> drain rest of flight and fail
                                let mut all = vec![landed.waiters];
                                while let Some(later) = flight.pop_front() {
                                    all.push(later.waiters);
                                }
                                settled_err.extend(stage.drain_pending_waiters(|p| p.waiters));
                                for (ws, _) in unclaimed.drain(..) { settled_err.extend(ws); }
                                for ws in all { settled_err.extend(ws); }
                                for (id, _) in staged.drain(..) { settled_err.push(id); }
                                terminated = true;
                                break;
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }

            assert!(terminated, "simulation did not terminate for seed {seed}");
            check_accounting(total_admitted, committed_lsn, &stage, &staged, &unclaimed, &flight, &settled_ok, &settled_err);
            assert!(staged.is_empty() && unclaimed.is_empty() && flight.is_empty() && !stage.is_preparing() && !stage.is_stopped());
            assert_eq!(settled_ok.len() + settled_err.len(), total_admitted);
            for (idx, &(_, lsn)) in settled_ok.iter().enumerate() {
                assert_eq!(lsn, (idx as u64) + 1, "committed LSNs must be strictly contiguous 1..=N");
            }
        }
    }

    #[tokio::test]
    async fn burst_pipelines_small_groups_up_to_pipeline_depth_and_coalesces_at_cap() {
        use std::{sync::Mutex, time::Duration};
        use crate::pipeline::test_support::gated::Gate;

        const DEPTH: usize = APPEND_WINDOW.batches;
        let singles = vec![1; DEPTH];
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let gate = Gate::new();
        let mut sent_rx = gate.sent.subscribe();
        let mut database = cell.logs.gated_writer(DATABASE, 1, &gate).await.unwrap();
        database.flush_cut.policy.max_age = Duration::from_secs(60);
        gate.arm();

        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let basis = database.seat.phase.writer().unwrap().pipeline.generation();
        let (input, mut receive) = mpsc::channel(32);
        let (_control, mut controls) = mpsc::channel(1);
        let status = Observations {
            status: watch::channel(WriterStatus::of(&database)).0,
            snapshot: watch::channel(None).0,
        };
        let mut revocations = RevocationPoll::new(database.monotonic().now());
        let mut barrier = None;

        let mut replies = Vec::new();
        let mut items = VecDeque::new();
        for i in 1..=DEPTH as u8 + 3 {
            let (item, reply) = work(put(i, i64::from(i), "coalesced"), epoch, basis);
            items.push_back(item);
            replies.push(reply);
        }
        let first = items.pop_front().unwrap();

        let driver_gate = Arc::clone(&gate);
        let driver = async move {
            let wait_drained = |input: &mpsc::Sender<Submission>| {
                let input = input.clone();
                async move {
                    while input.capacity() < input.max_capacity() {
                        tokio::task::yield_now().await;
                    }
                }
            };
            // Each write goes out on its own while the window has room, without waiting for the one before it.
            sent_rx.wait_for(|count| *count >= 1).await.unwrap();
            for sent in 2..=DEPTH {
                input.send(Submission::Write(items.pop_front().unwrap())).await.unwrap();
                sent_rx.wait_for(|count| *count >= sent).await.unwrap();
            }
            assert_eq!(*driver_gate.group_sizes.lock().unwrap(), singles);

            // The window is full, so the next writes stay staged.
            for _ in 0..3 {
                input.send(Submission::Write(items.pop_front().unwrap())).await.unwrap();
                wait_drained(&input).await;
            }
            assert_eq!(*driver_gate.group_sizes.lock().unwrap(), singles);

            // One answer makes room for a batch, which takes all three.
            driver_gate.release_oldest();
            sent_rx.wait_for(|count| *count > DEPTH).await.unwrap();
            assert_eq!(driver_gate.group_sizes.lock().unwrap()[DEPTH..], [3]);
            for _ in 0..DEPTH { driver_gate.release_oldest(); }
            drop(input);
        };

        let mut pending = None;
        tokio::time::timeout(
            Duration::from_secs(10),
            async {
                bijection_effects::join2(
                    burst(&mut database, &status, &mut receive, &mut barrier, &mut controls, &mut pending, &mut revocations,
                        first, Turn::Foreground(None)),
                    driver,
                ).await;
            },
        ).await.expect("burst must complete without deadlock");

        let mut prev = 0;
        for reply in replies {
            let pos = reply.await.unwrap().unwrap().0.basis.position();
            assert!(pos > prev);
            prev = pos;
        }
        assert_eq!(gate.group_sizes.lock().unwrap().len(), DEPTH + 1);

        let basis = database.seat.phase.writer().unwrap().pipeline.generation();
        let (terminal, lost) = work(put(30, 30, "terminal"), epoch, basis);
        let (sibling, mut received) = work(put(31, 31, "sibling"), epoch, basis);
        let (input, mut receive) = mpsc::channel(1);
        let mut sent = gate.sent.subscribe();
        let split = async {
            sent.wait_for(|count| *count == DEPTH + 2).await.unwrap();
            input.send(Submission::Write(sibling)).await.unwrap();
            sent.wait_for(|count| *count == DEPTH + 3).await.unwrap();
            assert_eq!(&gate.group_sizes.lock().unwrap()[DEPTH + 1..], &[1, 1]);
            gate.releases.lock().unwrap().pop_back().unwrap().send(()).unwrap();
            tokio::task::yield_now().await;
            assert!(matches!(received.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
            gate.release_oldest();
            drop(input);
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            bijection_effects::join2(
                burst(&mut database, &status, &mut receive, &mut barrier, &mut controls, &mut pending, &mut revocations,
                    terminal, Turn::Foreground(None)),
                split,
            ).await;
        }).await.expect("two small appends can overlap");
        drop(lost);
        assert_eq!(received.await.unwrap().unwrap().0.basis.position(), prev + 2);
        let retried = database.apply_transaction(&put(30, 30, "terminal")).await.unwrap();
        assert!(retried.replayed);
        assert_eq!(retried.basis.position(), prev + 1);
    }

    #[test]
    fn the_append_window_closes_at_its_batches_or_at_its_bytes() {
        let AppendWindow { batches, bytes } = APPEND_WINDOW;
        assert!(APPEND_WINDOW.has_room(batches - 1, bytes - 1));
        assert!(!APPEND_WINDOW.has_room(batches, 0));
        assert!(!APPEND_WINDOW.has_room(0, bytes));
    }

    #[test]
    fn intake_allows_pipelined_second_group_while_first_full_group_is_in_flight() {
        let capacity = 256;
        let mut fg = Turn::Foreground(None).intake(capacity, 2);
        assert_eq!(fg.limit(0), capacity);
        // After admitting a 128-write first group, 128 resident slots remain immediately for group 2.
        assert_eq!(fg.limit(128), 128);
        // Once all 256 resident slots are occupied, intake pauses until publication frees slots.
        assert_eq!(fg.limit(capacity), 0);
        fg.publish(128);
        assert_eq!(fg.limit(capacity), 128);

        let before_pub = Turn::BeforePublication.intake(capacity, 2);
        assert_eq!(before_pub.limit(0), capacity);
        assert_eq!(before_pub.limit(capacity), 0);
    }

    #[tokio::test]
    async fn receipt_advancement_probes_only_covered_stale_reads_of_the_live_generation() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        database.apply_transaction(&put(200, 0, "seed")).await.unwrap();
        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let generation = database.seat.phase.writer().unwrap().pipeline.generation();
        let (mut item, _) = work(put(1, 1, "pending"), epoch, generation);
        let (missing, _) = work(put(2, 2, "missing"), epoch, generation);
        item.prefetched = Some(database.writes().prefetch_at_snapshot(&item.request, &item.claims).await.unwrap());
        let pipeline = &database.seat.phase.writer().unwrap().pipeline;
        let mut batch = [item, missing];
        assert_eq!(collect_receipt_positions(pipeline, &batch), None);
        let cut = pipeline.durable().cut();
        let span = Examined { from: 0, through: cut.basis.position(), any: 0 };
        let unused = |_, _| -> bool { panic!("unnecessary receipt probe") };
        for item in &mut batch {
            assert!(rebase_untouched_receipt(pipeline, item, span, unused));
        }
        let mut read = cut;
        read.system_time.0 ^= 1;
        batch[0].prefetched.as_mut().unwrap().durable = ReadSet::empty(read);
        assert_eq!(collect_receipt_positions(pipeline, &batch), Some(vec![]));
        assert!(!rebase_untouched_receipt(pipeline, &mut batch[0], span, unused));
        read.basis = Basis::new(cut.basis.database_id(), 0);
        let prepared = batch[0].prefetched.as_mut().unwrap();
        prepared.durable = ReadSet::empty(read);
        prepared.mark.generation.generation ^= 1;
        assert_eq!(collect_receipt_positions(pipeline, &batch), Some(vec![]));
        assert!(!rebase_untouched_receipt(pipeline, &mut batch[0], span, unused));
        batch[0].prefetched.as_mut().unwrap().mark.generation = generation;
        assert_eq!(collect_receipt_positions(pipeline, &batch), Some(vec![0]));
        let request = &batch[0].request;
        let expected = pipeline.durable().anchored_receipt_iid(&request.key, None, request.anchor);
        let mut probe = None;
        assert!(!rebase_untouched_receipt(pipeline, &mut batch[0], span, |iid, pos| {
            probe = Some((iid, pos));
            false
        }));
        assert_eq!(probe, Some((expected, 0)));
    }

    #[tokio::test]
    async fn advance_prepared_receipts_fast_path_advances_untouched_and_preserves_retry_detection() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        // Commit a seed write so subsequent commits form a contiguous retained interval.
        database.apply_transaction(&put(200, 0, "seed")).await.unwrap();
        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let basis = database.seat.phase.writer().unwrap().pipeline.generation();

        // Prefetch two writes at the seeded durable cut (before commit 2).
        let fresh_req = put(10, 10, "fresh");
        let retry_req = put(1, 1, "original");
        let (mut fresh_work, _) = work(fresh_req.clone(), epoch, basis);
        let (mut retry_work, _) = work(retry_req.clone(), epoch, basis);
        fresh_work.prefetched = Some(database.writes().prefetch_at_snapshot(&fresh_work.request, &fresh_work.claims).await.unwrap());
        retry_work.prefetched = Some(database.writes().prefetch_at_snapshot(&retry_work.request, &retry_work.claims).await.unwrap());

        // Commit retry_req so durable cut advances past the prefetched cut and writes retry_req's receipt.
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let (commit_work, _commit_reply) = work(retry_req.clone(), epoch, basis);
        stage_batch(&mut database, &mut staged, &mut joined, vec![commit_work], &mut SideRefresh::default()).await;
        let Staged { write, .. } = staged.pop_front().unwrap();
        let auth = database.authority().unwrap();
        let accepted = {
            let mut authority = database.write_view().append_authority(auth.epoch).unwrap();
            let Ok(appended) = authority.append(vec![write]).await else {
                panic!("commit append failed");
            };
            appended.accepted
        };
        database.writes().publish_staged(auth, accepted).await.unwrap();

        let durable_cut = database.durable_transactions().unwrap().cut();
        assert!(durable_cut.basis.position() > fresh_work.prefetched.as_ref().unwrap().durable.cut().basis.position());

        let mut batch = vec![fresh_work, retry_work];
        {
            let writer = database.seat.phase.serving().unwrap();
            let from = batch[0].prefetched.as_ref().unwrap().durable.cut().basis.position();
            assert_eq!(collect_receipt_positions(&writer.pipeline, &batch), Some(vec![from]));
            advance_prepared_receipts(&writer.pipeline, &mut batch);
        }

        // Both receipts advanced to the new durable cut: fresh stays absent, retry sees the committed receipt.
        assert_eq!(batch[0].prefetched.as_ref().unwrap().durable.cut(), durable_cut);
        assert_eq!(batch[1].prefetched.as_ref().unwrap().durable.cut(), durable_cut);
        let fresh_receipt = batch[0].prefetched.as_ref().unwrap().durable
            .receipt(fresh_req.anchor, None, fresh_req.key.as_bytes()).unwrap();
        assert!(fresh_receipt.is_none());
        let retry_receipt = batch[1].prefetched.as_ref().unwrap().durable
            .receipt(retry_req.anchor, None, retry_req.key.as_bytes()).unwrap();
        assert!(retry_receipt.is_some());
    }

    /// A write in flight names the receipt, so the index of all decisions cannot answer and the acknowledged ones are scanned.
    #[tokio::test]
    async fn a_receipt_that_only_a_write_in_flight_names_is_absent_at_the_acknowledged_cut() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        database.apply_transaction(&put(200, 0, "seed")).await.unwrap();
        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let basis = database.seat.phase.writer().unwrap().pipeline.generation();
        let (in_flight, acknowledged) = (put(10, 10, "in flight"), put(1, 1, "acknowledged"));
        let mut batch = Vec::new();
        for request in [&in_flight, &acknowledged] {
            let (mut work, _) = work(request.clone(), epoch, basis);
            work.prefetched = Some(database.writes().prefetch_at_snapshot(&work.request, &work.claims).await.unwrap());
            batch.push(work);
        }

        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();
        let (first, _first_reply) = work(acknowledged.clone(), epoch, basis);
        stage_batch(&mut database, &mut staged, &mut joined, vec![first], &mut SideRefresh::default()).await;
        let Staged { write, .. } = staged.pop_front().unwrap();
        let auth = database.authority().unwrap();
        let accepted = {
            let mut authority = database.write_view().append_authority(auth.epoch).unwrap();
            let Ok(appended) = authority.append(vec![write]).await else { panic!("commit append failed") };
            appended.accepted
        };
        database.writes().publish_staged(auth, accepted).await.unwrap();
        let (second, _second_reply) = work(in_flight.clone(), epoch, basis);
        stage_batch(&mut database, &mut staged, &mut joined, vec![second], &mut SideRefresh::default()).await;
        assert_eq!(staged.len(), 1);

        let cut = database.durable_transactions().unwrap().cut();
        advance_prepared_receipts(&database.seat.phase.serving().unwrap().pipeline, &mut batch);
        let known = |work: &QueuedWrite, request: &GuardedWrite| {
            let reads = &work.prefetched.as_ref().unwrap().durable;
            assert_eq!(reads.cut(), cut);
            reads.receipt(request.anchor, None, request.key.as_bytes()).unwrap().is_some()
        };
        assert!(!known(&batch[0], &in_flight));
        assert!(known(&batch[1], &acknowledged));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn isolated_writer_actor_commits_and_shuts_down_cleanly_on_multi_thread_runtime() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let database = cell.writer(DATABASE, 1).await;
        let handle = WriterHandle::new(database);
        let mut receipts = Vec::new();
        for i in 1..=8i64 {
            let receipt = handle.transact(put(i as u8, i, &format!("mt-{i}"))).await.unwrap();
            receipts.push(receipt.basis.position());
        }
        assert!(receipts.windows(2).all(|pair| pair[1] > pair[0]));
        handle.shutdown().await.unwrap();
        drop(handle);
    }
}
