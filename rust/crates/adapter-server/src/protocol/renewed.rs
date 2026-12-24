//! The caller's rights of now, which each release of a head read, a sealed page or a watch page takes by value.

use std::time::Duration;

use logkeeper_contract::effects::{Monotonic, WallClock, WallTime};
use rtdb_auth::Principal;
use rtdb_trust::trust_roots::AdmittedCapability;
use rtdb_value::error::Result;
use rtdb_value::timestamp::Timestamp;

use super::renewal_step::{AfterAsking, after_asking};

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
        let micros = |duration: Duration| u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        let started = monotonic.now();
        loop {
            if let Some(capability) = principal.capability() {
                capability.check(wall.now())?;
            }
            let asked = Self::once(principal, wall.now()).await.map(drop);
            let unjudged = asked.as_ref().is_err_and(|error| error.category().leaves_unjudged());
            let waited = monotonic.now().saturating_duration_since(started);
            match after_asking(asked, unjudged, micros(waited), micros(patience)) {
                AfterAsking::Release => return Ok(Self { principal }),
                AfterAsking::AskAgain => monotonic.sleep(ASKING_PERIOD).await,
                AfterAsking::End(error) => return Err(error),
            }
        }
    }

    pub(crate) fn principal(&self) -> &'a Principal { self.principal }

    pub(crate) fn capability(&self) -> Option<&'a AdmittedCapability> { self.principal.capability() }
}

#[cfg(test)]
mod tests {
    use rtdb_auth::test_issuer::{IssuerAnswer, TestIssuer};
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    use super::*;

    const PROOF_AGE: Duration = Duration::from_secs(60);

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
