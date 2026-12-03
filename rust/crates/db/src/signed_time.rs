use std::sync::Arc;

use rtdb_types::{Anomaly, Result, Timestamp};

/// The time interval a timed or funded write is decided on; the decision clock and timed admission share the one
/// implementation.
pub use rtdb_tx::{ChallengeStamps as StampSource, StampedInterval as SignedTime};

/// A domain's default time: this node's clock, widened by its drift bound. The r4 log signs no time, so an interval
/// is only as true as the drift bound; a deployment with a signed source passes it to `DomainStorage::with_stamps`.
pub(crate) struct ClockStamps {
    pub(crate) clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    pub(crate) drift_micros: i64,
}

#[async_trait::async_trait]
impl StampSource for ClockStamps {
    async fn stamp(&self, challenge: [u8; 32]) -> Result<SignedTime> {
        let now = (self.clock)().0;
        Ok(SignedTime {
            challenge,
            lower: Timestamp(now.saturating_sub(self.drift_micros)),
            upper: Timestamp(now.saturating_add(self.drift_micros)),
        })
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
