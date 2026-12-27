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

/// A change names a stable operation that custody can settle after a
/// lost answer. A delivery names the writer's database.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Purpose {
    Change(Digest),
    Write { database: [u8; 16], retry_key: Digest },
    Delivery([u8; 16]),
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
        // Keep room for recovery to invalidate all outstanding grants.
        epoch.next()?;
        Ok(Self::Held(Claim { epoch, purpose, attempt }))
    }
}

impl Claim {
    /// Install only under this held state's tag, after a known answer.
    pub fn completed(self) -> Result<State, Refusal> {
        match self.purpose {
            Purpose::Delivery(_) => Ok(State::Idle(self.epoch)),
            Purpose::Change(_) | Purpose::Write { .. } => self.after_fencing(),
        }
    }

    /// Requires affirmative external fencing and settlement of the
    /// original operation. Even an interrupted delivery invalidates grants.
    pub fn after_fencing(self) -> Result<State, Refusal> {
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
        let delivery = state.enter(epoch, Purpose::Delivery([2; 16]), [3; 16]).unwrap();
        let change = Purpose::Change([4; 32]);
        assert_eq!(delivery.enter(epoch, change, [5; 16]), Err(Refusal::AuthorityUnavailable));
        let State::Held(held) = delivery else { panic!() };
        assert_eq!(held.completed().unwrap(), state);
        assert_ne!(held.after_fencing().unwrap(), state);
        let State::Held(write) = state.enter(epoch, change, [6; 16]).unwrap() else { panic!() };
        assert_eq!(write.completed().unwrap().enter(epoch, change, [7; 16]), Err(Refusal::SourceChanged));
    }
}
