//! Two signed votes for two histories of one segment.
//!
//! One of their keepers is wrong, and nothing but the two signed votes says which. So the votes are carried out of the refusal whole:
//! each names its keeper, a position and the digest of the chain there, and holds no content.

use std::{collections::BTreeMap, fmt};

use logkeeper_contract::{SegmentHeader, SegmentId, SignedPosition};

use super::{IdleRound, RoundJudge, idle_bound};

/// Two votes for one position of `segment` that name two chains there. Both signatures were checked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitHistory {
    pub segment: SegmentId,
    pub one: SignedPosition,
    pub other: SignedPosition,
}

/// Why the rounds of an idle Beacon prove no time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IdleRefusal {
    Unproven,
    SplitHistory(Box<SplitHistory>),
}

impl fmt::Display for SplitHistory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Two signed votes name two histories of segment {:032x} at position {}: keeper {:032x} signed ",
            self.segment.0, self.one.accepted.0, self.one.keeper.0)?;
        for byte in self.one.chain { write!(formatter, "{byte:02x}")?; }
        write!(formatter, " and keeper {:032x} signed ", self.other.keeper.0)?;
        for byte in self.other.chain { write!(formatter, "{byte:02x}")?; }
        Ok(())
    }
}

/// What the rounds of a Beacon prove about its keepers, the fresh round and each earlier one together. A round whose
/// signatures do not hold proves nothing.
pub fn split_history(
    genesis: &SegmentHeader, tail: Option<&BTreeMap<SegmentId, SegmentHeader>>, rounds: &[IdleRound], judge: RoundJudge<'_>,
) -> Option<SplitHistory> {
    idle_bound::two_histories(rounds)?;
    let signed: Vec<IdleRound> = rounds.iter().filter(|round| {
        let segment = round.stamps.segment;
        let header = if segment == genesis.id() { Some(genesis) } else { tail.and_then(|tail| tail.get(&segment)) };
        header.is_some_and(|header| header.log_ref.same_log(&genesis.log_ref) && judge.admits(&round.stamps, header))
    }).cloned().collect();
    let (one, other) = idle_bound::two_histories(&signed)?;
    let vote = |place: idle_bound::Place| signed.get(place.round)?.stamps.stamps.get(place.vote).cloned();
    Some(SplitHistory { segment: signed.get(one.round)?.stamps.segment, one: vote(one)?, other: vote(other)? })
}
