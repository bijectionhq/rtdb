//! A single compare-and-swap register protects a family of hosted
//! publications across processes. Installation custody assigns the birth
//! and identifies the same register to every writer and publisher.
//! A contender never recovers a claim merely because time has passed.
use serde::{Deserialize, Serialize};
use super::{Digest, Refusal};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Epoch {
    birth: [u8; 16],
    revision: u64,
}

impl Epoch {
    pub fn birth(self) -> [u8; 16] { self.birth }
    pub fn revision(self) -> u64 { self.revision }

    fn next(self) -> Result<Self, Refusal> {
        Ok(Self { revision: self.revision.checked_add(1).ok_or(Refusal::AuthorityUnavailable)?, ..self })
    }
}

/// Independent installation commitments, retained even if the transfer
/// fails before any output. The destination records the exact successor
/// during preparation if it cannot be known until the work runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    pub authority: Digest,
    pub destination: Digest,
    pub operation: Digest,
    pub predecessor: Option<Digest>,
    pub successor: Option<Digest>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    pub database: [u8; 16],
    pub writer_epoch: u64,
    pub request: Digest,
    pub target: Destination,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub writer: Digest,
    pub incarnation: [u8; 16],
    pub position: u64,
    pub timestamp_us: i64,
    pub closure_revision: Digest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Purpose {
    Change(Digest),
    Write { database: [u8; 16], retry_key: Digest },
    Capture(Intent),
    Delivery { intent: Intent, observed: Observation },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Verdict {
    Excluded,
    Applied,
    Selected { destination: Digest, operation: Digest, predecessor: Option<Digest>, successor: Digest },
}

/// The installation independently authenticates both records. These
/// commitments are opaque to the portable state machine.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settlement {
    pub claim: Claim,
    pub fence: Digest,
    pub receipt: Digest,
    pub verdict: Verdict,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub epoch: Epoch,
    pub purpose: Purpose,
    pub attempt: [u8; 16],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum State {
    Idle(Epoch),
    Held(Claim),
}

impl State {
    pub fn initial(birth: [u8; 16]) -> Result<Self, Refusal> {
        if birth == [0; 16] { return Err(Refusal::InvalidHistory); }
        Ok(Self::Idle(Epoch { birth, revision: 0 }))
    }

    pub fn idle(self, birth: [u8; 16]) -> Result<Epoch, Refusal> {
        match self {
            Self::Idle(epoch) if epoch.birth == birth => Ok(epoch),
            Self::Idle(_) => Err(Refusal::SourceChanged),
            Self::Held(_) => Err(Refusal::AuthorityUnavailable),
        }
    }

    /// The caller must install the result under the exact tag of self
    /// before it starts a capture or sends a mutation.
    pub fn enter(self, expected: Epoch, purpose: Purpose, attempt: [u8; 16]) -> Result<Self, Refusal> {
        let epoch = self.idle(expected.birth)?;
        if epoch != expected { return Err(Refusal::SourceChanged); }
        if attempt == [0; 16] { return Err(Refusal::InvalidHistory); }
        match purpose {
            Purpose::Capture(intent) if intent.target.authority == [0; 32]
                || intent.target.operation == [0; 32] || intent.target.destination == [0; 32]
                => return Err(Refusal::InvalidHistory),
            Purpose::Delivery { .. } => return Err(Refusal::InvalidHistory),
            Purpose::Change(_) | Purpose::Write { .. } | Purpose::Capture(_) => {}
        }
        // Keep room for recovery to invalidate all outstanding grants.
        epoch.next()?;
        Ok(Self::Held(Claim { epoch, purpose, attempt }))
    }
}

impl Claim {
    /// Replace the exact capture tag with this record before calling
    /// any destination or exposing any protected bytes.
    pub fn observed(self, observed: Observation) -> Result<Self, Refusal> {
        let Purpose::Capture(intent) = self.purpose else { return Err(Refusal::InvalidHistory) };
        Ok(Self { purpose: Purpose::Delivery { intent, observed }, ..self })
    }

    /// Only a definite result can use this transition.
    pub fn completed(self) -> Result<State, Refusal> {
        match self.purpose {
            Purpose::Capture(_) | Purpose::Delivery { .. } => Ok(State::Idle(self.epoch)),
            Purpose::Change(_) | Purpose::Write { .. } => Ok(State::Idle(self.epoch.next()?)),
        }
    }

    /// A tag match alone cannot settle an interrupted operation. The
    /// caller also authenticates the fence and the destination receipt.
    pub fn after_fencing(self, evidence: &Settlement) -> Result<State, Refusal> {
        if evidence.claim != self || evidence.fence == [0; 32] || evidence.receipt == [0; 32] {
            return Err(Refusal::AuthorityUnavailable);
        }
        match (self.purpose, evidence.verdict) {
            (_, Verdict::Excluded) | (Purpose::Write { .. } | Purpose::Change(_), Verdict::Applied) => {}
            (Purpose::Delivery { intent, .. }, Verdict::Selected { destination, operation, predecessor, successor })
                if intent.target.destination == destination && intent.target.operation == operation
                    && intent.target.predecessor == predecessor
                    && intent.target.successor.is_none_or(|expected| successor == expected) => {}
            _ => return Err(Refusal::SourceChanged),
        }
        Ok(State::Idle(self.epoch.next()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_completed_delivery_preserves_the_grant() {
        let state = State::initial([1; 16]).unwrap();
        let epoch = state.idle([1; 16]).unwrap();
        let target = Destination {
            authority: [1; 32], destination: [2; 32], operation: [3; 32],
            predecessor: None, successor: Some([4; 32]),
        };
        let delivery = state.enter(epoch, Purpose::Capture(Intent {
            database: [2; 16], writer_epoch: 7, request: [3; 32], target,
        }), [3; 16]).unwrap();
        let change = Purpose::Change([4; 32]);
        assert_eq!(delivery.enter(epoch, change, [5; 16]), Err(Refusal::AuthorityUnavailable));
        let State::Held(held) = delivery else { panic!() };
        let sealed = held.observed(Observation {
            writer: [4; 32], incarnation: [5; 16], position: 11,
            timestamp_us: 12, closure_revision: [6; 32],
        }).unwrap();
        let receipt = |successor| Settlement {
            claim: sealed, fence: [8; 32], receipt: [9; 32],
            verdict: Verdict::Selected { destination: [2; 32], operation: [3; 32], predecessor: None, successor },
        };
        assert_eq!(sealed.completed().unwrap(), state);
        assert!(held.after_fencing(&receipt([4; 32])).is_err());
        assert!(sealed.after_fencing(&receipt([5; 32])).is_err());
        assert_ne!(sealed.after_fencing(&receipt([4; 32])).unwrap(), state);
        let State::Held(write) = state.enter(epoch, change, [6; 16]).unwrap() else { panic!() };
        assert_eq!(write.completed().unwrap().enter(epoch, change, [7; 16]), Err(Refusal::SourceChanged));
    }
}
