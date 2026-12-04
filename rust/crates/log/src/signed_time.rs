use std::sync::Arc;

use logkeeper_contract::{Clock, IdentityVerifier, Lsn, Scope, TimeWitness};
use rtdb_types::{Anomaly, Result, Timestamp};

/// A time interval the keepers signed over `challenge`: the true time of the witness lies within `[lower, upper]`.
/// A timed or funded write is decided on it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SignedTime {
    pub challenge: [u8; 32],
    pub lower: Timestamp,
    pub upper: Timestamp,
}

/// The keepers' signed time, each witness over the challenge its caller names; the decision clock and timed admission
/// share the one implementation.
#[async_trait::async_trait]
pub trait WitnessSource: Send + Sync {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<SignedTime>;
}

/// The interval the keepers witnessed at one database's newest append: the least and greatest of its acking quorum's
/// clocks. It answers no challenge: a fresh judgement asks a [`KeeperWitness`].
///
/// A "before T" write is decided by the `hi` of its own append. Every append's witness is folded, named by the last position it
/// committed, into the header of the writer's next committed entry, so replay finds the very witness a write was
/// decided on, whatever else was appended in between.
#[derive(Default)]
pub struct WitnessedTime {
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
    since: tokio::time::Instant,
}

impl WitnessedTime {
    /// Takes `witness` from the append its quorum acknowledged through `through`. The lower bound never falls: a keeper
    /// whose clock lags a later quorum's cannot take back an instant an earlier quorum already witnessed.
    pub fn witnessed(&self, through: Lsn, witness: TimeWitness) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let lo = state.latest.as_ref().map_or(witness.lo, |latest| latest.lo.max(witness.lo));
        state.latest = Some(TimeWitness { lo, ..witness.clone() });
        state.unfolded.push(Unfolded { folded: FoldedWitness { through, witness }, carried_at: None, since: tokio::time::Instant::now() });
    }

    /// Whether a witness has waited at least `beta` unfolded, so the writer appends a `Beacon` to fold it.
    pub fn beacon_due(&self, beta: std::time::Duration) -> bool {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.first().is_some_and(|unfolded| unfolded.since.elapsed() >= beta)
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

    pub fn latest(&self) -> Option<TimeWitness> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).latest.clone()
    }
}

/// Keeper-witnessed time for one log's cell, asked anew on every challenge (CONTRACT §2): `Clock::witness` signed over
/// the challenge by keepers in a quorum of zones, checked by `Witnessed::check` under the cell CA's verifier.
#[derive(Clone)]
pub struct KeeperWitness {
    clock: Arc<dyn Clock>,
    scope: Scope,
    verifier: Arc<dyn IdentityVerifier>,
}

impl KeeperWitness {
    pub fn new(log: &crate::DatabaseLog) -> Self {
        Self { clock: Arc::clone(&log.clock), scope: log.scope(), verifier: Arc::clone(&log.verifier) }
    }
}

#[async_trait::async_trait]
impl WitnessSource for KeeperWitness {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<SignedTime> {
        let witnessed = self.clock.witness(&self.scope, challenge).await.map_err(unwitnessed)?;
        let time = witnessed.check(&self.scope.cell, &challenge, self.verifier.as_ref()).map_err(unwitnessed)?;
        Ok(SignedTime { challenge, lower: Timestamp(time.lo), upper: Timestamp(time.hi) })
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
}

fn unwitnessed(error: impl std::fmt::Debug) -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.clock/unwitnessed",
        format!("The keepers' time witness does not check ({error:?})"))
}

/// A witness over a freshly drawn challenge, so its interval was signed after this call began: a witness answering an
/// older challenge could put the upper bound of a post-acknowledgement witness before the acknowledgement.
pub async fn fresh(time_witnesses: &dyn WitnessSource) -> Result<SignedTime> {
    let mut challenge = [0; 32];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut challenge)
        .map_err(|_| Anomaly::fault("rtdb.clock/challenge", "Could not draw a witness challenge"))?;
    let time_witness = time_witnesses.time_witness(challenge).await?;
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
        let time = WitnessedTime::default();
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
        let time = WitnessedTime::default();
        time.witnessed(Lsn(4), witness(1_000, 1_200));
        time.witnessed(Lsn(6), witness(1_500, 1_900));
        let folded = time.unfolded(Lsn(7));
        assert_eq!(folded.iter().map(|folded| (folded.through, folded.witness.hi)).collect::<Vec<_>>(),
            vec![(Lsn(4), 1_200), (Lsn(6), 1_900)]);
        assert!(time.beacon_due(std::time::Duration::ZERO));
        time.committed(Lsn(7), Lsn(7));
        assert!(!time.beacon_due(std::time::Duration::ZERO));
    }
}
