//! Two keepers that signed two histories of one segment.
//!
//! One of them is wrong, and nothing but the two signed votes says which. So the votes are carried out of the refusal whole:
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
        write!(formatter, "Two keepers signed two histories of segment {:032x} at position {}: keeper {:032x} signed ",
            self.segment.0, self.one.accepted.0, self.one.keeper.0)?;
        for byte in self.one.chain { write!(formatter, "{byte:02x}")?; }
        write!(formatter, " and keeper {:032x} signed ", self.other.keeper.0)?;
        for byte in self.other.chain { write!(formatter, "{byte:02x}")?; }
        Ok(())
    }
}

/// The first round of a Beacon that proves a split history. A round whose signatures do not hold proves nothing.
pub fn split_history(
    genesis: &SegmentHeader, tail: Option<&BTreeMap<SegmentId, SegmentHeader>>, rounds: &[IdleRound], judge: RoundJudge<'_>,
) -> Option<SplitHistory> {
    rounds.iter().find_map(|round| {
        let votes = &round.stamps.stamps;
        let (one, other) = idle_bound::two_histories(votes)?;
        let segment = round.stamps.segment;
        let header = if segment == genesis.id() { genesis } else { tail?.get(&segment)? };
        if !header.db.same_database(&genesis.db) || !round.check_members(header, judge) { return None; }
        Some(SplitHistory { segment, one: votes.get(one)?.clone(), other: votes.get(other)?.clone() })
    })
}
