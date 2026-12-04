use rtdb_format::{PlacedAttemptScope, PlacedAttemptSeed};
use rtdb_types::{Anomaly, Result, TransactionKey};

pub fn issue_placed_attempt(scope: PlacedAttemptScope) -> PlacedAttemptSeed {
    PlacedAttemptSeed::from_nonce(scope, *uuid::Uuid::new_v4().as_bytes()).expect("A version 4 UUID has a nonzero nonce")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlacedTerminal {
    pub commitment: [u8; 32],
    pub fenced: bool,
}

impl PlacedTerminal {
    pub fn encode(self) -> Vec<u8> {
        let mut wire = Vec::with_capacity(33);
        wire.push(u8::from(self.fenced));
        wire.extend(self.commitment);
        wire
    }

    pub fn decode(wire: &[u8]) -> Result<Self> {
        let (kind, commitment) = wire.split_first().ok_or_else(invalid)?;
        if *kind > 1 { return Err(invalid()); }
        Ok(Self { commitment: commitment.try_into().map_err(|_| invalid())?, fenced: *kind == 1 })
    }
}

/// The unmatched reservation in a certified Original replica suffix.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacedTransferDebt {
    pub term: i64,
    pub reserved_at: i64,
    pub reservation: Vec<u8>,
}

/// The held destination's exact replica interval and Original debt census.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacedTransfer {
    pub after: i64,
    pub through: i64,
    pub debt: Option<PlacedTransferDebt>,
}

/// Original disposition at the deciding receiver, before retry remapping.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlacedDecision {
    pub key: TransactionKey,
    pub committed: bool,
}

fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb/invalid-placed-attempt", "Placed attempt needs a history, nonzero writer epoch and valid source position")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_types::SourcePosition;

    #[test]
    fn issued_attempts_have_distinct_outcome_keys() {
        let scope = PlacedAttemptScope::new("same-history", 7).unwrap();
        let key = || issue_placed_attempt(scope).identify(SourcePosition(3), Some("alice")).unwrap().outcome_key();
        assert_ne!(key(), key());
    }
}
