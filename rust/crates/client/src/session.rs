//! The route a client learns for one database, shared by every caller of its handle.
use std::{future::Future, time::Duration};

use bijection_effects::Entropy;
use parking_lot::Mutex;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, OutcomeEffect};
use rtdb_wire::grpc::database::DatabaseTarget;

use crate::{Effects, SubmissionFootprint, SubmissionQueue, SubmissionTurn, retry::{self, Sends, may_repeat}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod session_step;

/// Passive state of one database session. A move can raise the lower bound on
/// routing, never change the database or grant authority in another pool.
pub struct DatabaseSession {
    database: DatabaseId,
    told: Mutex<Option<u64>>,
    submissions: SubmissionQueue,
}

impl DatabaseSession {
    pub fn new(database: DatabaseId) -> Self { Self { database, told: Mutex::default(), submissions: SubmissionQueue::new() } }

    /// All sends of one handle join the same queue, including those
    /// submitted by an adapter on behalf of the authority of this session.
    pub fn turn<'a>(&'a self, footprint: SubmissionFootprint) -> impl Future<Output = SubmissionTurn<'a>> + Send + 'a {
        self.submissions.turn(footprint)
    }

    /// Take a fresh destination for each send, including further copies.
    pub fn target(&self) -> DatabaseTarget {
        DatabaseTarget { database: self.database, told: *self.told.lock() }
    }

    pub(crate) fn learn(&self, anomaly: &Anomaly) {
        let Some((_, generation)) = anomaly.moved_to() else { return };
        let mut told = self.told.lock();
        *told = Some(session_step::raised(*told, generation));
    }

    /// A call that has the same effect however often it is sent. Its error says whether an earlier send may have had one.
    pub(crate) async fn repeated<T, F>(&self, effects: &Effects, patience: Duration, send: impl Fn() -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<T, Anomaly>>,
    {
        let mut sends = Sends::new();
        let mut effect = OutcomeEffect::NotApplied;
        loop {
            match send().await {
                Ok(answer) => return Ok(answer),
                Err(anomaly) => effect = self.before_next(effects, patience, &mut sends, retry::after(effect, anomaly)).await?,
            }
        }
    }

    /// Waits until the call may be sent again, and says what the sends so far may have done. The anomaly comes back if there is no
    /// other send.
    async fn before_next(
        &self, effects: &Effects, patience: Duration, sends: &mut Sends, anomaly: Anomaly,
    ) -> Result<OutcomeEffect, Anomaly> {
        let Some(pause) = self.next_pause(sends, &anomaly, Some(patience), &*effects.entropy) else { return Err(anomaly) };
        effects.wait_out(pause).await;
        Ok(anomaly.effect())
    }

    /// Learns the route that an anomaly names, and gives the pause before the next send. None if there is no other send.
    fn next_pause(
        &self, sends: &mut Sends, anomaly: &Anomaly, budget: Option<Duration>, entropy: &dyn Entropy,
    ) -> Option<Duration> {
        self.learn(anomaly);
        if !may_repeat(anomaly) { return None; }
        sends.pause(anomaly, budget, entropy)
    }

    /// Repeat a read with no side effect. Each attempt can race two copies at
    /// one exact cut. The host supplies its clock and transport and reports only
    /// failures it may discard. Never pass an observed answer or a judgement
    /// of authority as a retry signal. No timer means one attempt.
    pub async fn read<T, F, P>(
        &self, entropy: &dyn Entropy, budget: Option<Duration>, wait: impl Fn(Duration) -> Option<P>,
        send: impl Fn() -> F, retry: impl Fn(&T) -> Option<Anomaly>,
    ) -> T
    where
        F: Future<Output = T>,
        P: Future<Output = ()>,
    {
        let mut sends = Sends::new();
        loop {
            let answer = send().await;
            let pause = retry(&answer).and_then(|anomaly| self.next_pause(&mut sends, &anomaly, budget, entropy));
            let Some(wait) = pause.and_then(&wait) else { return answer };
            wait.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use std::{collections::VecDeque, future::ready};

    use bijection_effects::EntropyFailed;

    use super::*;

    struct NoDraw;
    impl Entropy for NoDraw {
        fn fill_bytes(&self, _: &mut [u8]) -> Result<(), EntropyFailed> { Err(EntropyFailed) }
    }

    #[test]
    fn feed_recovery_bounds_a_gap_and_carries_only_the_highest_move() {
        let session = DatabaseSession::new(DatabaseId([4; 16]));
        let mut budget = session.feed_recovery(Some(Duration::from_secs(1)));
        let moved = |generation| Anomaly::moved("home", generation);
        assert_eq!(budget.broken(&moved(12), Duration::ZERO, &NoDraw), Some(Duration::ZERO));
        assert!(budget.gap(&NoDraw).is_some());
        assert_eq!(budget.broken(&moved(7), Duration::ZERO, &NoDraw), Some(Duration::ZERO));
        assert!(budget.gap(&NoDraw).is_none());
        assert_eq!(session.target().told, Some(12));
        assert_eq!(budget.broken(&moved(15), Duration::from_secs(10), &NoDraw), Some(Duration::ZERO));
        assert_eq!(session.target().told, Some(15));
        let slow = Anomaly::from_code(rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy).code(), "slow")
            .with_retry_after(Duration::from_secs(30));
        assert_eq!(budget.broken(&slow, Duration::from_secs(10), &NoDraw), None);
    }

    #[tokio::test]
    async fn a_delayed_move_never_rolls_back_the_database_target() {
        let database = DatabaseId([7; 16]);
        let session = DatabaseSession::new(database);
        let answers = Mutex::new(VecDeque::from([Some(8), Some(3), None]));
        let targets = Mutex::new(Vec::new());
        let reply = session.read(&NoDraw, Some(Duration::from_secs(1)), |_| Some(ready(())), || {
            targets.lock().push(session.target());
            ready(answers.lock().pop_front().unwrap().map(|generation| Anomaly::moved("home", generation)))
        }, Clone::clone).await;
        assert_eq!(reply, None);
        assert_eq!(*targets.lock(), [None, Some(8), Some(8)].map(|told| DatabaseTarget { database, told }));
        assert_eq!(session.target().told, Some(8));
        assert_eq!(DatabaseSession::new(DatabaseId([8; 16])).target().told, None);
    }

    #[tokio::test]
    async fn retries_are_bounded_and_do_not_wait_for_a_future_cut_or_a_missing_timer() {
        let session = DatabaseSession::new(DatabaseId([7; 16]));
        for (error, timer, expected) in [
            (Anomaly::moved("home", 4), true, 4),
            (Anomaly::moved("home", 5), false, 1),
            (Anomaly::from_code(public::BASIS_AHEAD.code(), "ahead"), true, 1),
            (
                Anomaly::from_code(rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy).code(), "slow")
                    .with_retry_after(Duration::from_secs(10)),
                true,
                1,
            ),
        ] {
            let sends = Mutex::new(0);
            let answer = session.read(&NoDraw, Some(Duration::from_secs(1)), |_| timer.then(|| ready(())), || {
                *sends.lock() += 1;
                ready(error.clone())
            }, |failure| Some(failure.clone())).await;
            assert_eq!(answer, error);
            assert_eq!(*sends.lock(), expected);
        }
    }
}
