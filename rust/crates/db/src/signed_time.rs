use rtdb_stream_journal::{Lsn, log::TimeWitness};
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
    /// `latest` is not yet in a committed entry: every entry sealed until one is folds it, so an entry withdrawn
    /// after sealing loses nothing.
    unfolded: bool,
    /// The lowest position an entry carrying `latest` was sealed at.
    carried_at: Option<Lsn>,
}

impl WitnessedTime {
    /// Takes `witness` from an append its quorum acknowledged. The lower bound never falls: a keeper whose clock lags
    /// a later quorum's cannot take back an instant an earlier quorum already witnessed.
    pub(crate) fn witnessed(&self, witness: TimeWitness) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let lo = state.latest.as_ref().map_or(witness.lo, |latest| latest.lo.max(witness.lo));
        state.latest = Some(TimeWitness { lo, ..witness });
        state.unfolded = true;
        state.carried_at = None;
    }

    /// The entries at `from..=through` committed: if one of them carried `latest`, it is folded.
    pub(crate) fn committed(&self, from: Lsn, through: Lsn) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.carried_at.is_some_and(|at| from <= at && at <= through) {
            state.unfolded = false;
            state.carried_at = None;
        }
    }

    /// Resumes from the newest interval replay found folded in the log, which no append of this writer has witnessed yet.
    pub(crate) fn resume(&self, witness: Option<TimeWitness>) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.latest.is_none() {
            state.latest = witness;
        }
    }

    /// The interval an entry sealed at `at` folds: the newest, until an entry carrying it commits.
    pub(crate) fn unfolded(&self, at: Lsn) -> Option<TimeWitness> {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.unfolded {
            return None;
        }
        state.carried_at = Some(state.carried_at.map_or(at, |carried| carried.min(at)));
        state.latest.clone()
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

#[cfg(test)]
mod tests {
    use rtdb_stream_journal::log::KeeperId;

    use super::*;

    fn witness(lo: i64, hi: i64) -> TimeWitness {
        TimeWitness { lo, hi, acks: vec![(KeeperId(1), lo), (KeeperId(2), hi)] }
    }

    #[test]
    fn a_witness_whose_entry_was_withdrawn_folds_into_the_next_and_the_lower_bound_never_falls() {
        let time = WitnessedTime::default();
        time.witnessed(witness(1_000, 1_200));
        assert_eq!(time.unfolded(Lsn(5)), Some(witness(1_000, 1_200)));

        // The entry at 5 was withdrawn: the one sealed in its place still carries the witness.
        assert_eq!(time.unfolded(Lsn(5)), Some(witness(1_000, 1_200)));
        time.committed(Lsn(5), Lsn(5));
        assert_eq!(time.unfolded(Lsn(6)), None, "a committed entry folded it");

        time.witnessed(witness(900, 1_300));
        assert_eq!(time.latest().map(|latest| (latest.lo, latest.hi)), Some((1_000, 1_300)));
        assert_eq!(time.unfolded(Lsn(6)).map(|folded| folded.lo), Some(1_000));
    }
}
