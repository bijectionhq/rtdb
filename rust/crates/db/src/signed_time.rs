use rtdb_stream_journal::log::TimeWitness;
use rtdb_types::{Anomaly, Result, Timestamp};

/// The time interval a timed or funded write is decided on; the decision clock and timed admission share the one
/// implementation.
pub use rtdb_tx::{ChallengeStamps as StampSource, StampedInterval as SignedTime};

/// The interval the keepers witnessed at one database's newest append: the least and greatest of its acking quorum's
/// clocks. It decides every timed and funded write of the database, at no round trip beyond the appends themselves.
///
/// `lower` is a lower bound on now whatever the append's age, so an "after T" action needs `lower >= T`; `upper` is
/// an upper bound only on the instant that append was acknowledged, so a "before T" action needs the `upper` of an
/// append made after the action was ordered. The witness of each append is folded into the header of the writer's next
/// signed entry, so the interval an action was decided on is in the log at or before the action.
#[derive(Default)]
pub struct WitnessedTime {
    state: std::sync::Mutex<Witnessed>,
}

#[derive(Default)]
struct Witnessed {
    latest: Option<TimeWitness>,
    unfolded: bool,
}

impl WitnessedTime {
    /// Takes `witness` from an append its quorum acknowledged. The lower bound never falls: a keeper whose clock lags
    /// a later quorum's cannot take back an instant an earlier quorum already witnessed.
    pub(crate) fn witnessed(&self, witness: TimeWitness) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let lo = state.latest.as_ref().map_or(witness.lo, |latest| latest.lo.max(witness.lo));
        state.latest = Some(TimeWitness { lo, ..witness });
        state.unfolded = true;
    }

    /// Resumes from the newest interval replay found folded in the log, which no append of this writer has witnessed yet.
    pub(crate) fn resume(&self, witness: Option<TimeWitness>) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.latest.is_none() {
            state.latest = witness;
        }
    }

    /// The interval the next signed entry folds, once per append.
    pub(crate) fn unfolded(&self) -> Option<TimeWitness> {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        std::mem::take(&mut state.unfolded).then(|| state.latest.clone()).flatten()
    }

    pub fn latest(&self) -> Option<TimeWitness> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).latest.clone()
    }
}

/// A witnessed interval answers any challenge: the witness is taken before the append that produced it returns, so it
/// is never older than the newest append that returned before the caller asked.
#[async_trait::async_trait]
impl StampSource for WitnessedTime {
    async fn stamp(&self, challenge: [u8; 32]) -> Result<SignedTime> {
        let witness = self.latest().ok_or_else(|| Anomaly::new(rtdb_types::AnomalyCategory::Unavailable,
            "rtdb.clock/unwitnessed", "No keeper-witnessed interval is available to decide a timed or funded write"))?;
        Ok(SignedTime { challenge, lower: Timestamp(witness.lo), upper: Timestamp(witness.hi) })
    }
}

/// A stamp over a freshly drawn challenge, so its interval was signed after this call began: a stamp answering an
/// older challenge could put the upper bound of a post-acknowledgement stamp before the acknowledgement.
pub(crate) async fn fresh(stamps: &dyn StampSource) -> Result<SignedTime> {
    let mut challenge = [0; 32];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut challenge)
        .map_err(|_| Anomaly::fault("rtdb.clock/challenge", "Could not draw a stamp challenge"))?;
    let stamp = stamps.stamp(challenge).await?;
    if stamp.challenge != challenge || stamp.lower > stamp.upper {
        return Err(Anomaly::fault("rtdb.clock/unanswered-challenge", "The stamp does not answer the drawn challenge"));
    }
    Ok(stamp)
}
