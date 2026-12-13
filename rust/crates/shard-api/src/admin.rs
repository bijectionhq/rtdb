//! Topology orders interpreted by the installed Cell operator extension.

use std::num::NonZeroU32;

use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard::WriterShards;
use serde::{Deserialize, Serialize};

/// A half-open range of whole four-byte iid prefixes, reaching the top of the prefix space when the end is absent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrefixRange {
    pub start: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<u32>,
}

impl PrefixRange {
    fn place_range(&self) -> Result<PlaceRange, SplitRefusal> {
        if self.end.is_some_and(|end| end <= self.start) {
            return Err(SplitRefusal::InvalidRange);
        }
        Ok(PlaceRange::Prefixes { start: self.start.to_be_bytes(), end: self.end.map(u32::to_be_bytes) })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SplitRefusal {
    InvalidRange,
    InvalidReceiver,
}

impl SplitRefusal {
    pub fn message(self) -> &'static str {
        match self {
            Self::InvalidRange => "A range of places is nonempty and ends above its start",
            Self::InvalidReceiver => "A split gives places to a new shard other than home within the database's shards",
        }
    }
}

/// A split gives whole places from the giver to a new shard, optionally seated on another node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardSplit {
    pub giver: u32,
    pub receiver: u32,
    pub places: Vec<PrefixRange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Capacity if this is the first Split. It includes Home.
    pub shards: u32,
}

impl ShardSplit {
    pub fn prepare(&self) -> Result<PreparedSplit, SplitRefusal> {
        let capacity = NonZeroU32::new(self.shards)
            .filter(|capacity| capacity.get() > self.receiver)
            .ok_or(SplitRefusal::InvalidReceiver)?;
        if self.places.is_empty() || self.giver == self.receiver || self.receiver == 0 {
            return Err(SplitRefusal::InvalidReceiver);
        }
        let places = self.places.iter().map(PrefixRange::place_range).collect::<Result<_, _>>()?;
        Ok(PreparedSplit {
            giver: ShardId(self.giver), receiver: ShardId(self.receiver), places, node: self.node.clone(), capacity,
        })
    }
}

/// A validated topology order ready for the database's writer turn.
pub struct PreparedSplit {
    giver: ShardId,
    receiver: ShardId,
    places: Vec<PlaceRange>,
    node: Option<String>,
    capacity: NonZeroU32,
}

impl PreparedSplit {
    /// Gives the receiver its ranges and seats its writer in the same Place.
    /// The first Split supplies the capacity persisted by Prepare in the writer turn.
    pub async fn execute(self, writer: &(impl WriterShards + Sync)) -> rtdb_value::error::Result<(u64, u64)> {
        let handoff = writer.split_shard_to(self.giver, self.receiver, self.places, self.node, self.capacity).await?;
        Ok((handoff.place.0, handoff.epoch))
    }
}
