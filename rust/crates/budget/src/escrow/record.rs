//! The durable form of an escrowed bound's parent (SHARD-v2 R59, T1): one record at the bound's place holding the maximum and the
//! blocks outstanding, so a resumed parent lends from what was durable instead of waiting out a quiet period.
//!
//! The record is written in the same commit as the movement that changed it (a borrow, a fold-back, a reclaim, a lowering are Xacts
//! on the parent's place and the owner's block place), and a movement is answered only once its record is durable: a parent restored
//! from the record never holds less than it lent. Remaining lease time is stored as an elapsed duration, never as a wall-clock
//! instant; a restore counts it from the restore instant, which can only extend a lease the owner has already stopped spending
//! (the owner's term is two thirds of the parent's, [`SPEND_TTL`](super::SPEND_TTL)).
//!
//! The shape is additive and minimal: a version byte, the maximum, and one entry per outstanding block.

use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use super::{Holding, LEASE_TTL, Parent, State};

/// The record's format version.
pub const RECORD_VERSION: u8 = 1;

const ENTRY: usize = 25;

/// How an owner stands with the parent, as stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Held,
    Revoked,
    Folded,
}

/// A block outstanding in the parent's record: the owner's durable leased block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockRecord {
    /// The owner, as the id the bound's place names it by.
    pub owner: u64,
    pub granted: u64,
    /// How much of the lease was left when the record was taken.
    pub remaining: Duration,
    pub standing: Standing,
}

/// The parent of a bound as it is stored at the bound's place: the maximum and the blocks outstanding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParentRecord {
    pub max: u64,
    pub blocks: Vec<BlockRecord>,
}

/// An owner id of a parent that can be stored.
pub trait Owner: Ord + Copy {
    fn id(self) -> u64;
    fn from_id(id: u64) -> Option<Self>;
}

impl Owner for u64 {
    fn id(self) -> u64 { self }

    fn from_id(id: u64) -> Option<Self> { Some(id) }
}

impl Owner for u32 {
    fn id(self) -> u64 { u64::from(self) }

    fn from_id(id: u64) -> Option<Self> { Self::try_from(id).ok() }
}

impl Standing {
    const fn byte(self) -> u8 {
        match self {
            Self::Held => 0,
            Self::Revoked => 1,
            Self::Folded => 2,
        }
    }

    const fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Held),
            1 => Some(Self::Revoked),
            2 => Some(Self::Folded),
            _ => None,
        }
    }
}

impl From<State> for Standing {
    fn from(state: State) -> Self {
        match state {
            State::Held => Self::Held,
            State::Revoked => Self::Revoked,
            State::Folded => Self::Folded,
        }
    }
}

impl From<Standing> for State {
    fn from(standing: Standing) -> Self {
        match standing {
            Standing::Held => Self::Held,
            Standing::Revoked => Self::Revoked,
            Standing::Folded => Self::Folded,
        }
    }
}

fn word(bytes: &[u8]) -> Option<u64> { Some(u64::from_le_bytes(bytes.get(..8)?.try_into().ok()?)) }

impl ParentRecord {
    /// The record's bytes: version, maximum, count, then each block as owner, granted, remaining milliseconds and standing.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(13 + self.blocks.len() * ENTRY);
        bytes.push(RECORD_VERSION);
        bytes.extend_from_slice(&self.max.to_le_bytes());
        bytes.extend_from_slice(&u32::try_from(self.blocks.len()).unwrap_or(u32::MAX).to_le_bytes());
        for block in &self.blocks {
            bytes.extend_from_slice(&block.owner.to_le_bytes());
            bytes.extend_from_slice(&block.granted.to_le_bytes());
            bytes.extend_from_slice(&u64::try_from(block.remaining.as_millis()).unwrap_or(u64::MAX).to_le_bytes());
            bytes.push(block.standing.byte());
        }
        bytes
    }

    /// The record `bytes` hold, `None` for a version, length or standing it does not know.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (&version, rest) = bytes.split_first()?;
        if version != RECORD_VERSION {
            return None;
        }
        let max = word(rest)?;
        let count = usize::try_from(u32::from_le_bytes(rest.get(8..12)?.try_into().ok()?)).ok()?;
        let body = rest.get(12..)?;
        if body.len() != count.checked_mul(ENTRY)? {
            return None;
        }
        let blocks = body
            .chunks_exact(ENTRY)
            .map(|chunk| {
                Some(BlockRecord {
                    owner: word(chunk)?,
                    granted: word(&chunk[8..])?,
                    remaining: Duration::from_millis(word(&chunk[16..])?),
                    standing: Standing::from_byte(chunk[24])?,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self { max, blocks })
    }
}

impl<K: Owner> Parent<K> {
    /// The parent as its durable record at `now`, owners in order.
    pub fn record(&self, now: Instant) -> ParentRecord {
        let blocks = self
            .holdings
            .iter()
            .map(|(&owner, holding)| BlockRecord {
                owner: owner.id(),
                granted: holding.granted,
                remaining: holding.until.saturating_duration_since(now),
                standing: holding.state.into(),
            })
            .collect();
        ParentRecord { max: self.max, blocks }
    }

    /// A parent restored from its durable record at `now`: it lends from what was durable, with no quiet period, because every block it
    /// lent is in the record. `None` when the record names an owner this parent cannot hold.
    pub fn restore(record: &ParentRecord, now: Instant) -> Option<Self> {
        let mut holdings = BTreeMap::new();
        for block in &record.blocks {
            holdings.insert(
                K::from_id(block.owner)?,
                Holding { granted: block.granted, until: now + block.remaining.min(LEASE_TTL), state: block.standing.into() },
            );
        }
        Some(Self { max: record.max, holdings, quiet_until: now })
    }
}

#[cfg(test)]
mod tests {
    use super::{super::{Block, Reply}, *};

    #[test]
    fn a_record_round_trips_through_its_bytes() {
        let record = ParentRecord {
            max: 100,
            blocks: vec![
                BlockRecord { owner: 1, granted: 50, remaining: Duration::from_secs(12), standing: Standing::Held },
                BlockRecord { owner: 7, granted: 5, remaining: Duration::from_millis(3), standing: Standing::Folded },
            ],
        };
        assert_eq!(ParentRecord::decode(&record.encode()), Some(record));
    }

    #[test]
    fn a_record_of_an_unknown_version_or_length_is_refused() {
        let mut bytes = ParentRecord { max: 1, blocks: Vec::new() }.encode();
        assert!(ParentRecord::decode(&bytes).is_some());
        bytes.push(0);
        assert_eq!(ParentRecord::decode(&bytes), None);
        bytes.pop();
        bytes[0] = RECORD_VERSION + 1;
        assert_eq!(ParentRecord::decode(&bytes), None);
    }

    #[test]
    fn a_restored_parent_holds_what_it_lent_and_waits_no_quiet_period() {
        let now = Instant::now();
        let mut parent: Parent<u32> = Parent::fresh(100);
        let mut block = Block::empty();
        let ask = block.ask(0, 10, 100, false, now);
        assert!(matches!(parent.borrow(1, ask, now), Reply::Lent(lent) if lent.granted == 50));
        let record = ParentRecord::decode(&parent.record(now).encode()).expect("the record decodes");
        let mut restored = Parent::<u32>::restore(&record, now).expect("the owners are known");
        assert_eq!(restored.granted(1), 50, "the lent block is still the owner's");
        assert_eq!(restored.free(), 50);
        let mut other = Block::empty();
        let ask = other.ask(0, 10, 100, false, now);
        assert!(matches!(restored.borrow(2, ask, now), Reply::Lent(lent) if lent.granted == 25), "a durable parent lends at once");
    }

    #[test]
    fn a_restored_lease_lapses_like_the_one_it_was() {
        let now = Instant::now();
        let mut parent: Parent<u32> = Parent::fresh(100);
        let mut block = Block::empty();
        let ask = block.ask(0, 10, 100, false, now);
        parent.borrow(1, ask, now);
        let mut restored = Parent::<u32>::restore(&parent.record(now), now).expect("known owners");
        restored.expire(now + LEASE_TTL + Duration::from_secs(1));
        assert_eq!(restored.free(), 100, "a dead owner's restored block folds back");
    }
}
