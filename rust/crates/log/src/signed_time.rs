use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

use logkeeper_contract::{Clock, IdentityVerifier, Lsn, Scope, TimeWitness};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

/// A time interval the keepers signed over `challenge`: the true time of the witness lies within `[lower, upper]`.
/// A timed or funded write is decided on it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SignedTime {
    pub challenge: [u8; 32],
    pub lower: Timestamp,
    pub upper: Timestamp,
}

/// A keeper-witnessed interval the true time lies within, answering no challenge (Logkeeper's `Clock::bounded_time`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BoundedTime {
    pub lower: Timestamp,
    pub upper: Timestamp,
}

/// The keepers' signed time, each witness over the challenge its caller names; the decision clock and timed admission
/// share the one implementation.
#[async_trait::async_trait]
pub trait WitnessSource: Send + Sync {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<SignedTime>;

    /// A bound on now for a caller that proves nothing about when it asked: it may reuse an interval the keepers
    /// witnessed within Logkeeper's `witness_reuse`, widened at both ends for the time since. The default answers a
    /// fresh challenge.
    async fn bounded_time(&self) -> Result<BoundedTime> {
        let challenge = challenge()?;
        let time = answered(challenge, self.time_witness(challenge).await?)?;
        Ok(BoundedTime { lower: time.lower, upper: time.upper })
    }
}

/// The interval the keepers witnessed at one database's newest append: the least and greatest of its acking quorum's
/// clocks. It answers no challenge: a fresh judgement asks a [`KeeperWitness`].
///
/// A "before T" write is decided by the `hi` of its own append. Every append's witness is folded, named by the last position it
/// committed, into the header of the writer's next committed entry, so replay finds the very witness a write was
/// decided on, whatever else was appended in between.
pub struct WitnessedTime {
    runtime_now: Box<dyn Fn() -> std::time::Instant + Send + Sync>,
    state: std::sync::Mutex<State>,
}

/// One append's witness, named by the last position the append committed: a write's own witness is the first folded
/// one whose `through` reaches it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FoldedWitness {
    pub through: Lsn,
    pub witness: TimeWitness,
}

#[derive(Default)]
struct State {
    latest: Option<TimeWitness>,
    /// Witnesses no committed entry carries yet, oldest first: every entry sealed until one does folds them all, so an
    /// entry withdrawn after sealing loses none.
    unfolded: Vec<Unfolded>,
}

struct Unfolded {
    folded: FoldedWitness,
    /// The lowest position an entry carrying it was sealed at.
    carried_at: Option<Lsn>,
    since: std::time::Instant,
}

impl WitnessedTime {
    pub fn new(runtime_now: impl Fn() -> std::time::Instant + Send + Sync + 'static) -> Self {
        Self { runtime_now: Box::new(runtime_now), state: std::sync::Mutex::default() }
    }

    /// Takes `witness` from the append its quorum acknowledged through `through`. The lower bound never falls: a keeper
    /// whose clock lags a later quorum's cannot take back an instant an earlier quorum already witnessed.
    pub fn witnessed(&self, through: Lsn, witness: TimeWitness) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let lo = state.latest.as_ref().map_or(witness.lo, |latest| latest.lo.max(witness.lo));
        state.latest = Some(TimeWitness { lo, ..witness.clone() });
        state.unfolded.push(Unfolded { folded: FoldedWitness { through, witness }, carried_at: None, since: (self.runtime_now)() });
    }

    /// Whether a witness has waited at least `beta` unfolded, so the writer appends a `Beacon` to fold it.
    pub fn beacon_due(&self, beta: std::time::Duration) -> bool {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.first().is_some_and(|unfolded| (self.runtime_now)().saturating_duration_since(unfolded.since) >= beta)
    }

    /// The entries at `from..=through` committed: the witnesses one of them carried are folded.
    pub fn committed(&self, from: Lsn, through: Lsn) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.retain(|unfolded| !unfolded.carried_at.is_some_and(|at| from <= at && at <= through));
    }

    /// Resumes from the newest interval replay found folded in the log, which no append of this writer has witnessed yet.
    pub fn resume(&self, witness: Option<TimeWitness>) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.latest.is_none() {
            state.latest = witness;
        }
    }

    /// The witnesses an entry sealed at `at` folds: every one no committed entry carries yet.
    pub fn unfolded(&self, at: Lsn) -> Vec<FoldedWitness> {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.iter_mut().map(|unfolded| {
            unfolded.carried_at = Some(unfolded.carried_at.map_or(at, |carried| carried.min(at)));
            unfolded.folded.clone()
        }).collect()
    }

    /// The newest lower bound among the witnesses no committed entry carries yet, without taking any: what the next
    /// entry sealed carries.
    pub fn pending_lower(&self) -> Option<i64> {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.iter().map(|unfolded| unfolded.folded.witness.lo).max()
    }

    pub fn latest(&self) -> Option<TimeWitness> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).latest.clone()
    }
}

/// Keeper-witnessed time for one log's cell, asked anew on every challenge (CONTRACT §2): `Clock::witness` signed over
/// the challenge by keepers in a quorum of zones, checked by `Witnessed::check` under the cell CA's verifier.
/// Clones retain the greatest lower bound from successful bounded reads.
#[derive(Clone)]
pub struct KeeperWitness {
    clock: Arc<dyn Clock>,
    scope: Scope,
    verifier: Arc<dyn IdentityVerifier>,
    lower: Arc<AtomicI64>,
}

impl KeeperWitness {
    pub fn new(log: &crate::DatabaseLog) -> Self {
        Self { clock: Arc::clone(&log.clock), scope: log.scope(), verifier: Arc::clone(&log.verifier),
            lower: Arc::new(AtomicI64::new(i64::MIN)) }
    }
}

#[async_trait::async_trait]
impl WitnessSource for KeeperWitness {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<SignedTime> {
        let witnessed = self.clock.witness(&self.scope, challenge).await.map_err(unwitnessed)?;
        let time = witnessed.check(&self.scope.cell, &challenge, self.verifier.as_ref()).map_err(unwitnessed)?;
        Ok(SignedTime { challenge, lower: Timestamp(time.lo), upper: Timestamp(time.hi) })
    }

    /// The log verified the answers of the round it reuses when it took them; there is no challenge to check them
    /// against here.
    async fn bounded_time(&self) -> Result<BoundedTime> {
        let witnessed = self.clock.bounded_time(&self.scope).await.map_err(unwitnessed)?;
        let lower = self.lower.fetch_max(witnessed.time.lo, Ordering::Relaxed).max(witnessed.time.lo);
        if lower > witnessed.time.hi {
            return Err(unwitnessed("the interval precedes an already witnessed lower bound"));
        }
        Ok(BoundedTime { lower: Timestamp(lower), upper: Timestamp(witnessed.time.hi) })
    }
}

/// A database's [`KeeperWitness`], once it is seated on a log: before then it refuses every challenge.
#[derive(Default)]
pub struct SeatedKeeperWitness(std::sync::RwLock<Option<KeeperWitness>>);

impl SeatedKeeperWitness {
    pub fn seat(&self, keepers: KeeperWitness) {
        *self.0.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(keepers);
    }
}

#[async_trait::async_trait]
impl WitnessSource for SeatedKeeperWitness {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<SignedTime> {
        let keepers = self.0.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
            .ok_or_else(|| unwitnessed("no seat"))?;
        keepers.time_witness(challenge).await
    }

    async fn bounded_time(&self) -> Result<BoundedTime> {
        let keepers = self.0.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
            .ok_or_else(|| unwitnessed("no seat"))?;
        keepers.bounded_time().await
    }
}

fn unwitnessed(error: impl std::fmt::Debug) -> Anomaly {
    Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.clock/unwitnessed",
        format!("The keepers' time witness does not check ({error:?})"))
}

/// A witness over a freshly drawn challenge, so its interval was signed after this call began: a witness answering an
/// older challenge could put the upper bound of a post-acknowledgement witness before the acknowledgement.
pub async fn fresh(time_witnesses: &dyn WitnessSource) -> Result<SignedTime> {
    let challenge = challenge()?;
    answered(challenge, time_witnesses.time_witness(challenge).await?)
}

fn challenge() -> Result<[u8; 32]> {
    let mut challenge = [0; 32];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut challenge)
        .map_err(|_| Anomaly::fault("rtdb.clock/challenge", "Could not draw a witness challenge"))?;
    Ok(challenge)
}

fn answered(challenge: [u8; 32], time_witness: SignedTime) -> Result<SignedTime> {
    if time_witness.challenge != challenge || time_witness.lower > time_witness.upper {
        return Err(Anomaly::fault("rtdb.clock/unanswered-challenge", "The witness does not answer the drawn challenge"));
    }
    Ok(time_witness)
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::KeeperId;

    use super::*;

    fn witness(lo: i64, hi: i64) -> TimeWitness {
        TimeWitness { lo, hi, acks: vec![(KeeperId(1), lo), (KeeperId(2), hi)] }
    }

    #[test]
    fn a_witness_whose_entry_was_withdrawn_folds_into_the_next_and_the_lower_bound_never_falls() {
        let time = WitnessedTime::new(crate::test_runtime_now);
        let first = FoldedWitness { through: Lsn(4), witness: witness(1_000, 1_200) };
        time.witnessed(Lsn(4), witness(1_000, 1_200));
        assert_eq!(time.unfolded(Lsn(5)), vec![first.clone()]);

        // The entry at 5 was withdrawn: the one sealed in its place still carries the witness.
        assert_eq!(time.unfolded(Lsn(5)), vec![first]);
        time.committed(Lsn(5), Lsn(5));
        assert_eq!(time.unfolded(Lsn(6)), Vec::new(), "a committed entry folded it");

        time.witnessed(Lsn(5), witness(900, 1_300));
        assert_eq!(time.latest().map(|latest| (latest.lo, latest.hi)), Some((1_000, 1_300)));
    }

    #[test]
    fn witnesses_of_appends_that_committed_back_to_back_all_fold_each_naming_its_own_position() {
        let time = WitnessedTime::new(crate::test_runtime_now);
        time.witnessed(Lsn(4), witness(1_000, 1_200));
        time.witnessed(Lsn(6), witness(1_500, 1_900));
        let folded = time.unfolded(Lsn(7));
        assert_eq!(folded.iter().map(|folded| (folded.through, folded.witness.hi)).collect::<Vec<_>>(),
            vec![(Lsn(4), 1_200), (Lsn(6), 1_900)]);
        assert!(time.beacon_due(std::time::Duration::ZERO));
        time.committed(Lsn(7), Lsn(7));
        assert!(!time.beacon_due(std::time::Duration::ZERO));
    }

    #[tokio::test(start_paused = true)]
    async fn a_beacon_becomes_due_after_the_injected_runtime_interval() {
        let time = WitnessedTime::new(crate::test_runtime_now);
        let beta = std::time::Duration::from_secs(5);
        time.witnessed(Lsn(4), witness(1_000, 1_200));
        assert!(!time.beacon_due(beta));
        tokio::time::advance(beta).await;
        assert!(time.beacon_due(beta));
    }

    /// Answers every challenge with `[1_000, 1_200]`, or with another challenge than the one asked.
    struct Echo { answers: bool }

    #[async_trait::async_trait]
    impl WitnessSource for Echo {
        async fn time_witness(&self, challenge: [u8; 32]) -> Result<SignedTime> {
            let challenge = if self.answers { challenge } else { [0xFF; 32] };
            Ok(SignedTime { challenge, lower: Timestamp(1_000), upper: Timestamp(1_200) })
        }
    }

    #[tokio::test]
    async fn a_source_with_no_reused_time_bounds_now_by_a_fresh_challenge_it_answered() {
        assert_eq!(Echo { answers: true }.bounded_time().await.unwrap(), BoundedTime { lower: Timestamp(1_000), upper: Timestamp(1_200) });
        assert!(Echo { answers: false }.bounded_time().await.is_err(), "an answer to another challenge bounds nothing");
    }
}
