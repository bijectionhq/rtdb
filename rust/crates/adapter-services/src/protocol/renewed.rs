//! The caller's rights of now, which each release of a head read, a sealed page or a watch page takes by value.

use std::time::Duration;

use bijection_effects::{Monotonic, WallClock, WallTime};
use rtdb_auth::Principal;
use rtdb_trust::session::DatabaseSession;
use rtdb_value::error::Result;
use rtdb_value::timestamp::Timestamp;

use super::renewal_step::{after_asking, retry_micros, wait_for_answer};

/// How long a watch keeps a page back while the provider of the caller's account gives no answer.
pub(crate) const RENEWAL_PATIENCE: Duration = Duration::from_secs(120);
const ASKING_PERIOD: Duration = Duration::from_secs(1);

/// A principal whose account and capability were asked for after the page was ready. It is spent by one release, so no
/// release rests on an older answer. The account is the one behind the chain too, which the chain itself says nothing of.
pub(crate) struct Renewed<'a> {
    principal: &'a Principal,
}

impl<'a> Renewed<'a> {
    /// Asks once.
    pub(crate) async fn once(principal: &'a Principal, now: WallTime) -> Result<Self> {
        principal.revalidate(Timestamp(now.as_micros())).await?;
        Ok(Self { principal })
    }

    /// Asks until there is an answer, for at most `patience`. The chain is judged here, so one that ended waits for nothing.
    pub(crate) async fn within(
        principal: &'a Principal, patience: Duration, monotonic: &dyn Monotonic, wall: &dyn WallClock,
    ) -> Result<Self> {
        let patience_us = retry_micros(patience.as_micros());
        let started = monotonic.now();
        let elapsed = || monotonic.now().saturating_duration_since(started);
        while Self::ask_again(principal, wall, elapsed, patience_us).await? {
            monotonic.sleep(ASKING_PERIOD).await;
        }
        Ok(Self { principal })
    }

    async fn ask_again(
        principal: &'a Principal, wall: &dyn WallClock, elapsed: impl FnOnce() -> Duration, patience_us: u64,
    ) -> Result<bool> {
        if let Some(capability) = principal.role_session() {
            capability.check(wall.now())?;
        }
        let asked = Self::once(principal, wall.now()).await.map(drop);
        let unjudged = asked.as_ref().is_err_and(|error| error.category().leaves_unjudged());
        wait_for_answer(after_asking(asked, unjudged, retry_micros(elapsed().as_micros()), patience_us))
    }

    pub(crate) fn principal(&self) -> &'a Principal { self.principal }

    pub(crate) fn role_session(&self) -> Option<&'a DatabaseSession> { self.principal.role_session() }
}

#[cfg(test)]
mod tests {
    use rtdb_auth::test_issuer::{IssuerAnswer, TestIssuer};
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    use super::*;

    const PROOF_AGE: Duration = Duration::from_secs(60);

    #[test]
    fn a_wait_at_the_shared_horizon_never_restarts_the_retry_clock() {
        let limit = retry_micros(Duration::MAX.as_micros());
        assert_eq!(limit, u64::MAX);
        for waited in [u128::from(u64::MAX), u128::from(u64::MAX) + 1, u128::MAX] {
            assert_eq!(after_asking(Err(7), true, retry_micros(waited), limit), AfterAsking::End(7));
        }
        assert_eq!(after_asking(Err(7), true, limit - 1, limit), AfterAsking::AskAgain);
        assert_eq!(after_asking(Err(7), false, limit - 1, limit), AfterAsking::End(7));
    }

    #[test]
    fn a_page_waits_for_a_silent_provider_and_never_leaves_without_its_word() {
        let det = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let (monotonic, wall) = (effects.monotonic(), effects.wall());
            for (then, silent_for, released) in [
                (IssuerAnswer::Vouches, Duration::from_secs(30), true),
                (IssuerAnswer::Refuses, Duration::from_secs(30), false),
                (IssuerAnswer::Silent, RENEWAL_PATIENCE, false),
            ] {
                let (issuer, principal) = TestIssuer::login(monotonic.clone(), wall.clone(), PROOF_AGE).await;
                assert!(Renewed::within(&principal, Duration::ZERO, monotonic.as_ref(), wall.as_ref()).await.is_ok());
                assert_eq!(issuer.asked(), 1, "a proof that still holds is not asked for");
                issuer.answers(IssuerAnswer::Silent);
                monotonic.sleep(PROOF_AGE).await;
                assert!(Renewed::within(&principal, Duration::ZERO, monotonic.as_ref(), wall.as_ref()).await.is_err(), "a read has no patience");

                let started = monotonic.now();
                let asking = Renewed::within(&principal, RENEWAL_PATIENCE, monotonic.as_ref(), wall.as_ref());
                let answering = async {
                    monotonic.sleep(silent_for).await;
                    issuer.answers(then);
                };
                let (asked, ()) = futures::join!(asking, answering);
                let waited = monotonic.now().saturating_duration_since(started);
                assert_eq!(asked.is_ok(), released, "{then:?}");
                assert_eq!(asked.err().is_some_and(|error| error.category().leaves_unjudged()), then == IssuerAnswer::Silent);
                assert!(waited >= silent_for && waited <= RENEWAL_PATIENCE + 2 * ASKING_PERIOD, "{waited:?}");
                assert!(issuer.asked() as u64 <= 3 + waited.as_secs(), "one question a second");
            }
        });
    }
}
