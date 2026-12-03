use rtdb_types::{Anomaly, Result};

/// Signed time is the keepers' stamp over a challenge (`Keepers::stamp`); the decision clock and timed admission
/// share the one implementation.
pub use rtdb_tx::{ChallengeStamps as StampSource, StampedInterval as SignedTime};

/// A stamp over a freshly drawn challenge, so its interval was signed after this call began: a stamp answering an
/// older challenge could put the upper bound of a post-acknowledgement stamp before the acknowledgement.
pub(crate) async fn fresh(stamps: &dyn StampSource) -> Result<SignedTime> {
    let mut challenge = [0; 32];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut challenge)
        .map_err(|_| Anomaly::fault("rtdb.clock/challenge", "Could not draw a stamp challenge"))?;
    let stamp = stamps.stamp(challenge).await?;
    if stamp.challenge != challenge || stamp.lower > stamp.upper {
        return Err(Anomaly::fault("rtdb.clock/unanswered-challenge", "The keepers' stamp does not answer the drawn challenge"));
    }
    Ok(stamp)
}
