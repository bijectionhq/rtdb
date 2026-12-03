//! The live receiver's independently ordered clock, separate from history time and source append time.
use rtdb_types::{Anomaly, Result, TimedJournalCutoff, Timestamp, TxId, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};

use crate::OwnedClockSlot;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionObservation {
    pub domain: [u8; 16],
    pub epoch: u64,
    pub sequence: u64,
    pub instant: Timestamp,
}

impl DecisionObservation {
    pub const WIDTH: i32 = 40;

    pub(crate) fn covers(self, earlier: Self) -> bool {
        crate::system_time::accepts_clock_lineage(
            self.domain == earlier.domain, self.epoch, earlier.epoch, self.sequence, earlier.sequence,
            self.instant.0, earlier.instant.0,
        )
    }

    pub fn encode(self) -> [u8; Self::WIDTH as usize] {
        let mut bytes = [0; Self::WIDTH as usize];
        bytes[..16].copy_from_slice(&self.domain);
        bytes[16..24].copy_from_slice(&self.epoch.to_be_bytes());
        bytes[24..32].copy_from_slice(&self.sequence.to_be_bytes());
        bytes[32..].copy_from_slice(&self.instant.0.to_be_bytes());
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let bytes: &[u8; Self::WIDTH as usize] = bytes.try_into().map_err(|_| invalid_observation())?;
        let domain = bytes[..16].try_into().map_err(|_| invalid_observation())?;
        let epoch = u64::from_be_bytes(bytes[16..24].try_into().map_err(|_| invalid_observation())?);
        let sequence = u64::from_be_bytes(bytes[24..32].try_into().map_err(|_| invalid_observation())?);
        let instant = Timestamp(i64::from_be_bytes(bytes[32..].try_into().map_err(|_| invalid_observation())?));
        if domain == [0; 16] || epoch == 0 || sequence < epoch {
            return Err(invalid_observation());
        }
        Ok(Self { domain, epoch, sequence, instant })
    }
}

/// Retained evidence of the receiver observation and any exact reading it used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OrderedClockEvidence {
    pub observation: DecisionObservation,
    pub slot: Option<OwnedClockSlot>,
}

impl OrderedClockEvidence {
    pub const WIDTH: i32 = 2 * DecisionObservation::WIDTH + 17;

    pub fn encode(self) -> [u8; Self::WIDTH as usize] {
        let mut bytes = [0; Self::WIDTH as usize];
        bytes[..40].copy_from_slice(&self.observation.encode());
        if let Some(slot) = self.slot {
            bytes[40] = if slot.funded { 2 } else { 1 };
            bytes[41..49].copy_from_slice(&slot.through.0.to_be_bytes());
            bytes[49..57].copy_from_slice(&slot.reading.0.to_be_bytes());
            bytes[57..].copy_from_slice(&slot.issued.encode());
        }
        bytes
    }

    pub fn decode(bytes: &[u8], accepted: TxId) -> Result<Self> {
        let bytes: &[u8; Self::WIDTH as usize] = bytes.try_into().map_err(|_| invalid_observation())?;
        let observation = DecisionObservation::decode(&bytes[..40])?;
        let slot = match bytes[40] {
            0 if bytes[41..].iter().all(|byte| *byte == 0) => None,
            flag @ (1 | 2) => {
                let through = TxId(i64::from_be_bytes(bytes[41..49].try_into().map_err(|_| invalid_observation())?));
                let reading = Timestamp(i64::from_be_bytes(bytes[49..57].try_into().map_err(|_| invalid_observation())?));
                let issued = DecisionObservation::decode(&bytes[57..])?;
                if through.0 < 0 || through >= accepted || !observation.covers(issued)
                    || crate::system_time::clock_slot_reading(issued.instant) != Some(reading)
                    || !crate::system_time::clock_slot_contains(reading.0, observation.instant.0)
                {
                    return Err(invalid_observation());
                }
                Some(OwnedClockSlot { through, reading, issued, funded: flag == 2 })
            }
            _ => return Err(invalid_observation()),
        };
        Ok(Self { observation, slot })
    }
}

fn invalid_observation() -> Anomaly {
    Anomaly::fault("rtdb.clock/invalid-observation", "The stored receiver clock observation is invalid")
}

#[async_trait::async_trait]
pub trait DecisionClock: Send + Sync {
    async fn observe(&self) -> Result<DecisionObservation>;

    fn supports_funded_offers(&self) -> bool { false }

    async fn funded_offers_for(&self, _incarnation: [u8; 16]) -> bool { false }

    fn funded_certificate(&self, _predecessor: Basis, _receiver: DecisionObservation) -> Option<[u8; 32]> { None }

    /// The upper bound of a signed witness over a fresh challenge, drawn once a funded original is durable: its terminal
    /// settles only if this precedes the journal cutoff.
    async fn durable_by(&self) -> Result<Timestamp> { Err(crate::transact::funding_unsupported()) }

    /// An installed verifier supplies the original receiver certificate's cutoffs.
    async fn authorize_offer(
        &self, _predecessor: Basis, _receiver: DecisionObservation, _before: Timestamp,
    ) -> Result<FundedCutoff> {
        Err(crate::transact::funding_unsupported())
    }
}

#[derive(Clone, Copy, Debug)]
pub struct FundedCutoff {
    pub decision_before: Timestamp,
    pub journal: TimedJournalCutoff,
}

/// A time interval the keepers signed over `challenge`: the true time of the witness lies within `[lower, upper]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WitnessedInterval {
    pub challenge: [u8; 32],
    pub lower: Timestamp,
    pub upper: Timestamp,
}

/// The keepers' signed time, each witness over the challenge its caller names.
#[async_trait::async_trait]
pub trait ChallengeWitnesses: Send + Sync {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<WitnessedInterval>;
}

/// The decision clock of one database incarnation, backed by keeper-signed witnesses.
/// An observation is the lower bound of a witness over a fresh challenge; a funded decision's certificate is the challenge
/// that binds it to its predecessor and receiver observation, and an offer is admitted only while a witness over that
/// challenge signs an upper bound before the decision closes.
pub struct WitnessDecisionClock {
    time_witnesses: std::sync::Arc<dyn ChallengeWitnesses>,
    domain: [u8; 16],
    requests: std::sync::atomic::AtomicU64,
    last: std::sync::Mutex<(u64, Timestamp)>,
}

impl WitnessDecisionClock {
    pub fn new(time_witnesses: std::sync::Arc<dyn ChallengeWitnesses>, domain: [u8; 16]) -> Self {
        Self { time_witnesses, domain, requests: std::sync::atomic::AtomicU64::new(0), last: std::sync::Mutex::new((0, Timestamp::MIN)) }
    }

    async fn signed(&self, challenge: [u8; 32]) -> Result<WitnessedInterval> {
        let time_witness = self.time_witnesses.time_witness(challenge).await?;
        if time_witness.challenge != challenge || time_witness.lower > time_witness.upper {
            return Err(Anomaly::fault("rtdb.clock/unanswered-challenge", "The keepers' witness does not answer the drawn challenge"));
        }
        Ok(time_witness)
    }

    fn challenge(&self, parts: &[&[u8]]) -> [u8; 32] {
        use sha2::Digest as _;
        let mut digest = sha2::Sha256::new();
        digest.update(b"rtdb.decision-clock\0");
        digest.update(self.domain);
        for part in parts { digest.update((part.len() as u64).to_be_bytes()); digest.update(part); }
        digest.finalize().into()
    }
}

#[async_trait::async_trait]
impl DecisionClock for WitnessDecisionClock {
    async fn observe(&self) -> Result<DecisionObservation> {
        // A stale witness only lowers the observed instant, which closes the decision window sooner, so the challenge
        // needs to be distinct rather than unpredictable.
        let nonce = self.requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let time_witness = self.signed(self.challenge(&[b"observe", &nonce.to_be_bytes()])).await?;
        // Sequence and instant advance together, so a later observation covers every earlier one.
        let mut last = self.last.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        last.0 = last.0.checked_add(1).ok_or_else(invalid_observation)?;
        last.1 = last.1.max(time_witness.lower);
        Ok(DecisionObservation { domain: self.domain, epoch: 1, sequence: last.0, instant: last.1 })
    }

    async fn durable_by(&self) -> Result<Timestamp> {
        let nonce = self.requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(self.signed(self.challenge(&[b"durable", &nonce.to_be_bytes()])).await?.upper)
    }

    fn supports_funded_offers(&self) -> bool { true }

    async fn funded_offers_for(&self, incarnation: [u8; 16]) -> bool { incarnation == self.domain }

    fn funded_certificate(&self, predecessor: Basis, receiver: DecisionObservation) -> Option<[u8; 32]> {
        Some(self.challenge(&[b"funded", &predecessor.to_bytes(), &receiver.encode()]))
    }

    async fn authorize_offer(&self, predecessor: Basis, receiver: DecisionObservation, before: Timestamp) -> Result<FundedCutoff> {
        if receiver.domain != self.domain { return Err(crate::transact::funding_unsupported()); }
        let certificate = self.funded_certificate(predecessor, receiver).ok_or_else(crate::transact::funding_unsupported)?;
        if self.signed(certificate).await?.upper >= before {
            return Err(Anomaly::incorrect("rtdb.clock/decision-late", "The funded decision window has closed by signed time"));
        }
        Ok(FundedCutoff { decision_before: before, journal: TimedJournalCutoff::new(before, certificate)? })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_slot_keeps_the_original_target_and_cut() {
        let observation = DecisionObservation { domain: [7; 16], epoch: 3, sequence: 8, instant: Timestamp(1_200_000) };
        let issued = DecisionObservation { sequence: 6, instant: Timestamp(100), ..observation };
        let slot = OwnedClockSlot { through: TxId(5), reading: Timestamp(1_000_000), issued, funded: true };
        let original = OrderedClockEvidence { observation, slot: Some(slot) };
        let bytes = original.encode();
        assert_eq!(OrderedClockEvidence::decode(&bytes, TxId(6)).unwrap(), original);
        assert!(OrderedClockEvidence::decode(&bytes, slot.through).is_err());
        assert!(OrderedClockEvidence::decode(&bytes[..40], TxId(6)).is_err());
        let mut other_domain = bytes;
        other_domain[57..73].fill(9);
        assert!(OrderedClockEvidence::decode(&other_domain, TxId(6)).is_err());
    }

    struct Fixed(i64, i64);

    #[async_trait::async_trait]
    impl ChallengeWitnesses for Fixed {
        async fn time_witness(&self, challenge: [u8; 32]) -> Result<WitnessedInterval> {
            Ok(WitnessedInterval { challenge, lower: Timestamp(self.0), upper: Timestamp(self.1) })
        }
    }

    struct Foreign;

    #[async_trait::async_trait]
    impl ChallengeWitnesses for Foreign {
        async fn time_witness(&self, _challenge: [u8; 32]) -> Result<WitnessedInterval> {
            Ok(WitnessedInterval { challenge: [1; 32], lower: Timestamp(0), upper: Timestamp(1) })
        }
    }

    #[tokio::test]
    async fn a_witness_clock_admits_an_offer_only_while_signed_time_precedes_the_decision() {
        let clock = WitnessDecisionClock::new(std::sync::Arc::new(Fixed(90, 99)), [5; 16]);
        let first = clock.observe().await.unwrap();
        let second = clock.observe().await.unwrap();
        assert!(second.covers(first) && second.sequence > first.sequence && first.instant == Timestamp(90));
        assert!(clock.funded_offers_for([5; 16]).await && !clock.funded_offers_for([6; 16]).await);
        let predecessor = Basis::new([5; 16], 7);
        let cutoff = clock.authorize_offer(predecessor, first, Timestamp(100)).await.unwrap();
        assert_eq!(clock.funded_certificate(predecessor, first), Some(cutoff.journal.certificate_sha256()),
            "the journal cutoff carries the challenge that binds the decision");
        assert_ne!(clock.funded_certificate(Basis::new([5; 16], 8), first), clock.funded_certificate(predecessor, first));
        assert_eq!(clock.authorize_offer(predecessor, first, Timestamp(99)).await.unwrap_err().code, "rtdb.clock/decision-late");
        let foreign = WitnessDecisionClock::new(std::sync::Arc::new(Foreign), [5; 16]);
        assert_eq!(foreign.observe().await.unwrap_err().code, "rtdb.clock/unanswered-challenge");
    }

    #[tokio::test]
    async fn a_durability_witness_is_the_upper_bound_of_a_witness_answering_its_own_challenge() {
        assert_eq!(WitnessDecisionClock::new(std::sync::Arc::new(Fixed(90, 99)), [5; 16]).durable_by().await.unwrap(), Timestamp(99));
        let foreign = WitnessDecisionClock::new(std::sync::Arc::new(Foreign), [5; 16]);
        assert_eq!(foreign.durable_by().await.unwrap_err().code, "rtdb.clock/unanswered-challenge");
    }

    #[test]
    fn receiver_evidence_preserves_the_original_domain_and_time() {
        let original = DecisionObservation { domain: [7; 16], epoch: 3, sequence: 8, instant: Timestamp(900) };
        let bytes = original.encode();
        assert_eq!(DecisionObservation::decode(&bytes).unwrap(), original);
        assert!(DecisionObservation::decode(&bytes[..32]).is_err());
        let mut wrong_epoch = bytes;
        wrong_epoch[16..24].fill(0);
        assert!(DecisionObservation::decode(&wrong_epoch).is_err());
    }
}
