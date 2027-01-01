//! The log of one database as its writer, its readers and its passes share it.
//!
//! The backend owns ordering, rolls and takeover. What stays here is what only this process knows: the generation that the
//! writer decided under, the sends that have not answered, and each claim whose outcome is unknown.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::FutureExt;
use rtdb_domain::{time::TimeOracle, write_fence::WriteRefusal};
use rtdb_log::{
    AppendBatch, AppendOutcome, Claim, Generation, MutationError, RtdbLog, Settlement, State, StorageRefusal, VerifiedAppend, Writer,
};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, WriterEpoch};
use rtdb_tx::record_codec::RecordCodec;
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::{Notify, oneshot};

use crate::{cell_fence::{self, CellFence}, log_end::LedNow, witnessed_time::WitnessedTime};

#[path = "home_log_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod home_log_step;
use home_log_step as step;
pub(crate) use home_log_step::ends_writer;

/// The authority of one tenure of a writer: the epoch of the generation that its takeover won. It stands until the writer
/// leaves the seat. A roll moves the generation, whose epoch its records carry, and never the authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendAuthority {
    pub epoch: WriterEpoch,
}

impl AppendAuthority {
    fn won(generation: Generation) -> Self { Self { epoch: generation.epoch() } }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(epoch: u64) -> Self { Self { epoch: WriterEpoch(epoch) } }
}

#[derive(Clone)]
pub struct HomeLog {
    log: Arc<dyn RtdbLog>,
    codec: Arc<RecordCodec>,
    fence: CellFence,
    seat: Option<Arc<LogSeat>>,
    #[cfg(test)]
    gate: Option<Arc<crate::pipeline::test_support::gated::Gate>>,
}

impl HomeLog {
    pub(crate) fn new(log: Arc<dyn RtdbLog>, codec: RecordCodec, fence: CellFence) -> Self {
        Self {
            log, codec: Arc::new(codec), fence, seat: None,
            #[cfg(test)]
            gate: None,
        }
    }

    pub fn log(&self) -> &Arc<dyn RtdbLog> { &self.log }
    pub fn codec(&self) -> &RecordCodec { &self.codec }
    pub(crate) fn shared_codec(&self) -> Arc<RecordCodec> { Arc::clone(&self.codec) }
    pub fn database(&self) -> uuid::Uuid { self.codec.database() }
    pub fn database_id(&self) -> DatabaseId { self.codec.database_id() }
    /// Has the seats of this log hold back the outcomes of their appends until `gate` releases them.
    #[cfg(test)]
    pub(crate) fn gate_appends(&mut self, gate: Arc<crate::pipeline::test_support::gated::Gate>) { self.gate = Some(gate); }

    #[cfg(test)]
    pub(crate) fn set_fence(&mut self, fence: CellFence) { self.fence = fence; }

    pub(crate) fn fence(&self) -> &CellFence { &self.fence }
    pub(crate) fn seat(&self) -> Option<&Arc<LogSeat>> { self.seat.as_ref() }

    pub(crate) fn seated(&self, seat: LogSeat) -> Self { Self { seat: Some(Arc::new(seat)), ..self.clone() } }

    /// The same log for a reader of this process, which appends nothing.
    pub(crate) fn unseated(&self) -> Self { Self { seat: None, ..self.clone() } }

    /// Has the genesis of this log state `birth`.
    pub(crate) fn set_fork_birth(&mut self, birth: rtdb_history::lineage::ForkedBirth) {
        self.codec = Arc::new(self.codec().clone().with_fork_birth(birth));
    }

    pub(crate) async fn state(&self) -> Result<State> {
        self.log.state(self.database_id()).await.map_err(StorageRefusal::anomaly)?
            .ok_or_else(|| Anomaly::gone("The database has no log"))
    }

    pub(crate) async fn tip(&self) -> Result<Lsn> { self.log.tip(self.database_id()).await.map_err(StorageRefusal::anomaly) }

    /// The end of the log, asked for now. Refuses a database whose log has ended: its keys can be gone, and rows that a reader
    /// already opened would outlive them.
    pub(crate) async fn fresh_end(&self) -> Result<Lsn> {
        let (state, tip) = bijection_effects::join2(self.state(), self.tip()).await;
        match state? {
            State::Writing(_) | State::Parked { .. } => tip,
            State::Closed { .. } | State::Lost { .. } => Err(Anomaly::gone("The database has ended")),
        }
    }

    /// Whether this process has the log now, by the lease of its hold or by a round of its own. Refuses where it has not.
    pub(crate) async fn led_now(&self) -> Result<LedNow> {
        let seat = self.seat().ok_or_else(rtdb_log::errors::no_writer)?;
        if let Some(led) = seat.led() { return Ok(led); }
        match seat.require_current().await {
            Ok(()) => Ok(LedNow::shown(self.database_id())),
            Err(refused) if ends_writer(refused) => Err(rtdb_log::errors::no_writer()),
            Err(refused) => Err(refused.anomaly()),
        }
    }
}

/// The present hold of this process on the log, with what it does not know yet of its own appends.
pub struct LogSeat {
    writer: Writer,
    /// The generation that the takeover won.
    won: Generation,
    log: Arc<dyn RtdbLog>,
    fence: CellFence,
    pub(crate) witnessed: Arc<WitnessedTime>,
    held: Mutex<Held>,
    /// A send answered.
    answered: Notify,
    #[cfg(test)]
    gate: Option<Arc<crate::pipeline::test_support::gated::Gate>>,
}

struct Held {
    /// The generation that the writer seals its frames under. The backend can already hold a newer one after a roll.
    generation: Generation,
    sending: usize,
    /// In the order of their positions.
    unsettled: Vec<Claim>,
    /// The end of the appends that the log committed and that nobody was told of, because the cell could not show then that it
    /// may still write.
    withheld: Option<Lsn>,
    /// The seat takes no more appends.
    closed: bool,
    /// The log refused the key of this process on its last append.
    key_refused: bool,
    /// The last append that the log committed for this seat.
    last: Option<VerifiedAppend>,
}

impl Held {
    fn owes_a_verdict(&self) -> bool { step::owes_verdict(self.unsettled.len(), self.withheld.is_some()) }
}

/// What became of one batch.
#[must_use]
#[derive(Debug)]
pub(crate) enum Landing {
    Committed(VerifiedAppend),
    /// The log holds none of it.
    Refused(StorageRefusal),
    /// The log holds none of it, and its frames have to be sealed again under the generation that the seat holds now.
    Rolled,
    /// The log may hold it. The seat keeps the claim.
    Unknown,
}

/// Why the claims of a seat are not settled.
#[derive(Debug)]
pub(crate) enum Unsettled {
    /// The log does not know yet, so the claim is asked again.
    Pending(Anomaly),
    /// No later question can decide the claim here: the log was lost, or another writer has it.
    Never(Anomaly),
    /// The log contradicts its own evidence.
    Corrupted(Anomaly),
}

/// A batch that was sent. Its outcome reaches the seat also when nobody waits for it here.
pub(crate) struct InFlight(oneshot::Receiver<Landing>);

impl InFlight {
    /// A send that ended without an answer can have landed.
    pub(crate) async fn landed(self) -> Landing { step::received(self.0.await, Landing::Unknown) }
}

/// Counts a send until its outcome is with the seat. A send that ends without one leaves a batch that no claim names, so the
/// seat takes no more appends: only the fence of the next writer decides that batch.
struct Sending {
    seat: Arc<LogSeat>,
    observed: bool,
}

impl Drop for Sending {
    fn drop(&mut self) {
        let mut held = self.seat.held();
        held.sending -= 1;
        held.closed = step::closed_after_send(held.closed, self.observed);
        drop(held);
        self.seat.answered.notify_waiters();
    }
}

impl LogSeat {
    pub(crate) fn new(home: &HomeLog, writer: Writer, witnessed: Arc<WitnessedTime>) -> Self {
        let generation = writer.generation();
        let held = Mutex::new(Held { generation, sending: 0, unsettled: Vec::new(), withheld: None, closed: false, key_refused: false, last: None });
        let (log, fence) = (Arc::clone(home.log()), home.fence().clone());
        Self {
            writer, won: generation, log, fence, witnessed, held, answered: Notify::new(),
            #[cfg(test)]
            gate: home.gate.clone(),
        }
    }

    fn held(&self) -> MutexGuard<'_, Held> { self.held.lock().unwrap_or_else(PoisonError::into_inner) }

    pub(crate) fn database(&self) -> DatabaseId { self.writer.database() }
    pub(crate) fn log(&self) -> &Arc<dyn RtdbLog> { &self.log }
    pub(crate) fn generation(&self) -> Generation { self.held().generation }
    pub(crate) fn authority(&self) -> AppendAuthority { AppendAuthority::won(self.won) }
    pub(crate) fn won(&self) -> Generation { self.won }

    /// Whether the backend rolled past the generation that the writer seals under. A roll takes a new segment, and an edit
    /// beside the log can give the same hold another generation.
    pub(crate) fn rolled(&self) -> bool {
        step::rolled(self.writer.generation().segment().0, self.generation().segment().0)
    }

    /// The word that this process has the log now, while the lease of its hold stands. `None` proves nothing.
    pub(crate) fn led(&self) -> Option<LedNow> {
        step::leased(self.closed(), self.writer.leads()).then(|| LedNow::shown(self.database()))
    }

    /// Whether [`Self::led`] gives its word.
    pub(crate) fn leads(&self) -> bool { self.led().is_some() }

    /// Whether this seat sent what `append` names and still takes appends.
    pub(crate) fn owns(&self, append: &VerifiedAppend) -> bool {
        step::owns_append(self.closed(), append.cursor().database() == self.database())
    }

    /// Whether the log may hold a batch that the writer was told nothing of.
    pub(crate) fn in_doubt(&self) -> bool {
        let held = self.held();
        step::in_doubt(held.sending, held.owes_a_verdict())
    }

    /// Whether the log may hold a batch of which no answer came. A send that is still under way is not one.
    pub(crate) fn unsettled(&self) -> bool { self.held().owes_a_verdict() }

    /// Whether the log refuses the key of this process. The hold stands, and appends go on once the key is accepted again.
    pub(crate) fn key_refused(&self) -> bool { self.held().key_refused }

    pub(crate) fn clear_key_refused(&self) { self.held().key_refused = false; }

    /// The last append that the log committed for this seat.
    pub(crate) fn last_append(&self) -> Option<VerifiedAppend> { self.held().last.clone() }

    /// Takes no more appends. What was sent stays sent.
    pub(crate) fn close(&self) { self.held().closed = true; }

    pub(crate) fn closed(&self) -> bool { self.held().closed }

    /// Tells the gate of a test how many records the next batch holds.
    #[cfg(test)]
    pub(crate) fn note_group(&self, records: usize) { if let Some(gate) = &self.gate { gate.note(records); } }

    /// Asks whether the cell may send a batch now.
    pub(crate) async fn admits(&self) -> std::result::Result<(), WriteRefusal> { self.fence.admits().await }

    /// Asks again once the log committed `append`, before anybody is told of it. The region can have been replaced while the
    /// batch was on its way, and then the replacement may have gone on without it. The outcome is unknown after a refusal.
    pub(crate) async fn admits_answer(&self, append: &VerifiedAppend) -> bool {
        let Err(why) = self.fence.admits().await else { return true };
        let mut held = self.held();
        held.withheld = Some(Lsn(step::withheld_end(held.withheld.map(|lsn| lsn.0), append.cursor().through().0)));
        held.closed = step::after_refusal(held.closed, why == WriteRefusal::Fenced);
        false
    }

    /// Sends `batch` behind every batch that was sent before it.
    pub(crate) fn send(self: &Arc<Self>, generation: Generation, batch: AppendBatch) -> std::result::Result<InFlight, StorageRefusal> {
        let mut sending = self.begin_send()?;
        #[cfg(test)]
        let gated = self.gate.as_ref().and_then(|gate| gate.hold());
        let (tell, told) = oneshot::channel();
        let mut work = async move {
            let outcome = sending.seat.writer.append_on(generation, batch).await;
            #[cfg(test)]
            if let Some(released) = gated { drop(released.await); }
            let landing = sending.seat.observe(outcome);
            sending.observed = true;
            drop(sending);
            drop(tell.send(landing));
        }.boxed();
        // The backend takes appends in the order in which they are first polled. The rest runs in a task of its own, so a
        // caller that leaves loses no claim.
        if (&mut work).now_or_never().is_none() { drop(rtdb_effects::task::spawn(work)); }
        Ok(InFlight(told))
    }

    /// Counts a send, where the seat still takes one.
    fn begin_send(self: &Arc<Self>) -> std::result::Result<Sending, StorageRefusal> {
        let mut held = self.held();
        step::admits_send(held.closed)?;
        held.sending += 1;
        Ok(Sending { seat: Arc::clone(self), observed: false })
    }

    fn observe(&self, outcome: AppendOutcome) -> Landing {
        match outcome {
            AppendOutcome::Committed(verified) => self.note_committed(verified),
            AppendOutcome::Refused(why) => self.note_refused(why),
            AppendOutcome::NeedsRoll(_) => Landing::Rolled,
            AppendOutcome::Unknown(claim) => self.keep_claim(claim),
        }
    }

    fn note_committed(&self, verified: VerifiedAppend) -> Landing {
        let mut held = self.held();
        held.key_refused = false;
        if step::advances_last(held.last.as_ref().map(|last| last.at().0), verified.at().0) {
            held.last = Some(verified.clone());
        }
        Landing::Committed(verified)
    }

    fn note_refused(&self, why: StorageRefusal) -> Landing {
        if step::refuses_key(why) { self.held().key_refused = true; }
        Landing::Refused(why)
    }

    /// Keeps the claims in the order of their places in the log.
    fn keep_claim(&self, claim: Claim) -> Landing {
        let mut held = self.held();
        let place = held.unsettled.partition_point(|earlier| step::before_claim(earlier.at().0, claim.at().0));
        held.unsettled.insert(place, claim);
        Landing::Unknown
    }

    /// Resolves once every send has answered.
    pub(crate) async fn quiet(&self) {
        loop {
            let answered = self.answered.notified();
            tokio::pin!(answered);
            answered.as_mut().enable();
            if step::sends_finished(self.held().sending) { return; }
            answered.await;
        }
    }

    /// Settles every claim, and answers the last position that a settled one landed at. A claim leaves the seat only with a
    /// verdict that decides it, so an interrupted or refused settlement asks again.
    pub(crate) async fn settle(&self) -> std::result::Result<Option<Lsn>, Unsettled> {
        self.quiet().await;
        let owes = step::owes_settlement(self.closed(), self.unsettled()).map_err(|why| Unsettled::Never(why.anomaly()))?;
        if !owes { return Ok(None); }
        self.fence.admits().await.map_err(fence_unsettled)?;
        self.settle_claims().await
    }

    async fn settle_claims(&self) -> std::result::Result<Option<Lsn>, Unsettled> {
        let mut landed: Option<Lsn> = None;
        loop {
            let Some(claim) = self.held().unsettled.first().cloned() else {
                let withheld = self.held().withheld.take();
                return Ok(step::settled_end(landed.map(|lsn| lsn.0), withheld.map(|lsn| lsn.0)).map(Lsn));
            };
            if landed_claim(self.writer.settle(&claim).await.map_err(unsettled)?)? { landed = Some(claim.through()); }
            self.held().unsettled.remove(0);
        }
    }

    /// Takes the generation that the backend holds now for the writer to seal under. The caller has nothing in flight.
    pub(crate) fn adopt_generation(&self) -> Generation {
        let generation = self.writer.generation();
        self.held().generation = generation;
        generation
    }

    /// Refuses where the log names another hold than the one of this seat. A roll can land while the log answers, so the hold
    /// is compared as it was before the question and as it is after it.
    pub(crate) async fn require_current(&self) -> std::result::Result<(), StorageRefusal> {
        let before = self.writer.generation().segment();
        match self.log.state(self.database()).await? {
            Some(State::Writing(current)) if step::current_segment(
                self.closed(), current.segment().0, before.0, self.writer.generation().segment().0,
            ) => Ok(()),
            _ => Err(StorageRefusal::Fenced),
        }
    }

    /// Puts the log at rest on the image that `digest` names. The caller stored the image first.
    pub(crate) async fn park(&self, through: Lsn, digest: [u8; 32]) -> std::result::Result<(), MutationError> {
        self.writer.park(through, digest).await
    }
}

/// Whether a decided claim landed. A claim without a verdict stays with the seat.
fn landed_claim(settlement: Settlement) -> std::result::Result<bool, Unsettled> {
    match settlement {
        Settlement::Admitted => Ok(true),
        Settlement::Excluded => Ok(false),
        Settlement::Undecided => Err(Unsettled::Pending(StorageRefusal::Transient.anomaly())),
        Settlement::DeclaredLoss { .. } => Err(Unsettled::Never(StorageRefusal::Gone.anomaly())),
    }
}

/// A cell that is fenced never settles here. One without a witness can ask again.
fn fence_unsettled(why: WriteRefusal) -> Unsettled {
    let error = cell_fence::refused(why);
    match why {
        WriteRefusal::Fenced => Unsettled::Never(error),
        WriteRefusal::Unwitnessed => Unsettled::Pending(error),
    }
}

fn unsettled(error: MutationError) -> Unsettled {
    match step::settlement_failure(error) {
        step::Failure::Pending => Unsettled::Pending(StorageRefusal::Transient.anomaly()),
        step::Failure::Corrupted => Unsettled::Corrupted(StorageRefusal::IntegrityFault.anomaly()),
        step::Failure::Never(why) => Unsettled::Never(why.anomaly()),
    }
}

impl TimeOracle for HomeLog {
    fn time_window(&self) -> std::pin::Pin<Box<dyn Future<Output = Result<rtdb_domain::time::TimeWindow>> + Send + '_>> {
        self.log.time_window()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closing_a_seat_revokes_even_a_live_lease() {
        assert!(step::leased(false, true));
        assert!(!step::leased(false, false));
        assert!(!step::leased(true, true));
    }

    #[test]
    fn a_closed_seat_neither_sends_nor_settles() {
        assert_eq!(step::admits_send(true), Err(StorageRefusal::Fenced));
        assert_eq!(step::admits_send(false), Ok(()));
        for owed in [false, true] {
            assert_eq!(step::owes_settlement(true, owed), Err(StorageRefusal::Fenced));
            assert_eq!(step::owes_settlement(false, owed), Ok(owed));
        }
    }

    #[test]
    fn an_interrupted_reply_leaves_the_landing_unknown() {
        assert!(matches!(step::received(Err(()), Landing::Unknown), Landing::Unknown));
        assert!(matches!(step::received(Ok::<_, ()>(Landing::Rolled), Landing::Unknown), Landing::Rolled));
    }

    #[test]
    fn only_an_open_seat_may_span_a_roll() {
        for segment in [7, 8] {
            assert!(step::current_segment(false, segment, 7, 8));
            assert!(!step::current_segment(true, segment, 7, 8));
        }
        assert!(!step::current_segment(false, 9, 7, 8));
        assert!(step::rolled(8, 7));
        assert!(!step::rolled(8, 8));
    }

    #[test]
    fn only_a_transient_or_unanswered_settlement_is_asked_again() {
        assert!(matches!(unsettled(MutationError::Unknown), Unsettled::Pending(_)));
        assert!(matches!(unsettled(MutationError::Refused(StorageRefusal::Transient)), Unsettled::Pending(_)));
        assert!(matches!(unsettled(MutationError::Refused(StorageRefusal::IntegrityFault)), Unsettled::Corrupted(_)));
        for never in [StorageRefusal::Fenced, StorageRefusal::Gone, StorageRefusal::Unauthorized] {
            assert!(matches!(unsettled(MutationError::Refused(never)), Unsettled::Never(_)));
        }
    }

    #[test]
    fn a_refusal_of_one_batch_does_not_end_the_writer() {
        for why in [StorageRefusal::Transient, StorageRefusal::Unauthorized, StorageRefusal::TooLarge { max: 1 }, StorageRefusal::OutOfOrder { next: Lsn(4) }] {
            assert!(!ends_writer(why), "{why:?}");
        }
        assert!(ends_writer(StorageRefusal::Fenced));
    }
}
