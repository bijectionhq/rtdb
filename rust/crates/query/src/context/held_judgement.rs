//! When a read that keeps its rows between deliveries was last judged against the erases that followed it.
//!
//! Every delivery judges its own answer. A cursor, a portal or a transaction whose client asks for nothing makes no
//! delivery, and a long execution makes none for a while, yet each keeps a snapshot with rows an erase may have removed
//! since. Its holder therefore asks again every [`HeldJudgement::EVERY`] and drops the read once it is refused, or once
//! no answer has come for [`HeldJudgement::UNJUDGED`].
//!
//! An erase that is acknowledged is visible to every judgement earlier than its in-flight deadline less
//! `EraseInflight::DELIVERY_MARGIN`, and a judgement that begins later refuses. So the last judgement a read passes
//! began before that, and the read is gone by the deadline: [`HeldJudgement::UNJUDGED`] fits the margin on the slowest
//! host clock X-5 admits (Lean `RTDB.Erase.PlaintextPlaces`).

use std::{future::Future, pin::pin, sync::Arc, time::Duration};

use futures::future::{Either, select};
use bijection_effects::{Monotonic, Tick};
use parking_lot::Mutex;
use rtdb_effects::HeldSince;
use rtdb_fold_core::erasure::EraseInflight;
use rtdb_value::error::{Anomaly, ConflictKind, Kind, Result};

#[path = "held_judgement_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_judgement_step;

/// The last judgement of one held read, shared by everything that judges it.
pub struct HeldJudgement {
    monotonic: Arc<dyn Monotonic>,
    at: Mutex<Judged>,
}

/// When the last judgement that served the read began, and when the next is due.
type Judged = (HeldSince, Tick);

/// The record that a judgement which began at `began` leaves when it serves the read.
fn judged(began: HeldSince) -> Judged {
    (began, began.tick().saturating_add(HeldJudgement::EVERY))
}

impl HeldJudgement {
    pub const EVERY: Duration = Duration::from_secs(10);
    /// How long a read is kept on its last judgement.
    pub const UNJUDGED: Duration = Duration::from_secs(30);

    /// A read captured now, which no erase already visible is missing from.
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self { at: Mutex::new(judged(HeldSince::now(monotonic.as_ref()))), monotonic }
    }

    /// When a holder must judge the read again.
    pub fn next(&self) -> Tick { self.at.lock().1 }

    /// What a judgement about to begin is recorded under.
    pub(super) fn begins(&self) -> HeldSince { HeldSince::now(self.monotonic.as_ref()) }

    pub(super) fn served(&self, began: HeldSince) {
        let mut at = self.at.lock();
        let order = began.tick().cmp(&at.0.tick());
        *at = held_judgement_step::served(*at, judged(began), order);
    }

    /// Asks again after [`Self::EVERY`], and no later than `end`, where the window of the last judgement ends.
    fn postpone(&self, end: Tick) {
        let retry = self.monotonic.now().saturating_add(Self::EVERY);
        let mut at = self.at.lock();
        *at = held_judgement_step::postponed(*at, end, retry, end.cmp(&retry));
    }

    /// Judges the read by `check`. An error says that it must be dropped now: an erase it misses has run out, or no
    /// judgement has come for [`Self::UNJUDGED`]. Any other failure of `check` leaves the read for the next round.
    pub async fn judge(&self, check: impl Future<Output = Result<()>>) -> Result<()> {
        let began = self.begins();
        let last = self.at.lock().0;
        let Some(end) = last.until(Self::UNJUDGED, self.monotonic.as_ref()) else { return Err(unjudged()) };
        let outcome = match select(pin!(check), self.monotonic.sleep_until(end)).await {
            Either::Left((outcome, _)) => outcome,
            Either::Right(_) => return Err(unjudged()),
        };
        self.settle(outcome, began, end)
    }

    /// What an answered check leaves of the read, whose last judgement holds until `end`.
    fn settle(&self, outcome: Result<()>, began: HeldSince, end: Tick) -> Result<()> {
        match outcome {
            Ok(()) => {
                self.served(began);
                Ok(())
            }
            Err(error) if erased(&error) => Err(error),
            Err(_) => {
                self.postpone(end);
                Ok(())
            }
        }
    }

    /// Runs `work` over the read while `check` keeps serving it, and drops `work` once it is refused.
    pub async fn while_served<T, C: Future<Output = Result<()>>>(
        &self, work: impl Future<Output = Result<T>>, check: impl Fn() -> C,
    ) -> Result<T> {
        let refused = pin!(async {
            loop {
                self.monotonic.sleep_until(self.next()).await;
                if let Err(error) = self.judge(check()).await { return error; }
            }
        });
        match select(pin!(work), refused).await {
            Either::Left((answer, _)) => answer,
            Either::Right((error, _)) => Err(error),
        }
    }
}

fn erased(error: &Anomaly) -> bool {
    held_judgement_step::is_erased(
        error.code == rtdb_fold_core::errors::ERASED_SINCE_BASIS, error.is(&Kind::Conflict(ConflictKind::EraseRetired)),
    )
}

fn unjudged() -> Anomaly {
    Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
        "No erase check answered for this read while it was held: re-open it")
}

const _: () = assert!(rtdb_effects::plaintext_hold::fits(HeldJudgement::UNJUDGED, rtdb_effects::plaintext_hold::PlaintextPlace::HeldRead));
const _: () = assert!(HeldJudgement::UNJUDGED.as_micros() * 3 <= EraseInflight::DELIVERY_MARGIN.as_micros() * 2);

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    use super::*;

    fn failing() -> Anomaly { Anomaly::from_code(crate::errors::INVALID_OPTIONS, "the check did not run") }

    #[test]
    fn a_held_read_leaves_when_an_erase_runs_out_and_when_no_check_answers() {
        let det = DeterministicEffects::new(Seed(3), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async {
            let monotonic = Arc::clone(effects.monotonic());
            let opened = monotonic.now();
            let asked = AtomicU32::new(0);
            let held = HeldJudgement::new(Arc::clone(&monotonic));
            let error = held.while_served(std::future::pending::<Result<()>>(), || async {
                if asked.fetch_add(1, Ordering::Relaxed) < 5 { return Ok(()); }
                Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS, "erased"))
            }).await.unwrap_err();
            assert_eq!(error.code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
            assert!(monotonic.now().saturating_duration_since(opened) >= 6 * HeldJudgement::EVERY);

            let opened = monotonic.now();
            let held = HeldJudgement::new(Arc::clone(&monotonic));
            assert!(held.while_served(std::future::pending::<Result<()>>(), || async { Err(failing()) }).await.is_err());
            let kept = monotonic.now().saturating_duration_since(opened);
            assert!(kept >= HeldJudgement::UNJUDGED && kept < HeldJudgement::UNJUDGED + HeldJudgement::EVERY);

            let held = HeldJudgement::new(Arc::clone(&monotonic));
            assert!(held.while_served(std::future::pending::<Result<()>>(), std::future::pending::<Result<()>>).await.is_err());
            assert_eq!(held.while_served(async { Ok(7) }, || async { Err(failing()) }).await.unwrap(), 7);
        });
    }
}
