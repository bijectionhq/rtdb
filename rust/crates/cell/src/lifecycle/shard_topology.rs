//! The operator's split and merge of a database's shards (SHARD-v2 R4), as the admin API names them and the lifecycle
//! acts carry them to the node that writes the database.
//!
//! A place is one four-byte iid prefix and is never split, so a range moves whole: it is named by the prefixes it starts and
//! ends at, never by a byte offset inside one.

use rtdb_format::log_record::shard::PlaceRange;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// A range of whole four-byte iid prefixes, `[start, end)` read big-endian; `end` `None` reaches the top of the prefix
/// space.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrefixRange {
    pub start: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<u32>,
}

impl PrefixRange {
    /// The record's range: refused when it is empty or ends at or below its start.
    pub fn place_range(&self) -> Result<PlaceRange> {
        if self.end.is_some_and(|end| end <= self.start) {
            return Err(Anomaly::from_code(crate::errors::SHARD_TOPOLOGY, "A range of places is nonempty and ends above its start"));
        }
        Ok(PlaceRange::Prefixes { start: self.start.to_be_bytes(), end: self.end.map(u32::to_be_bytes) })
    }
}

/// Where an operator's switch-over of a database from the gated erase to the scoped one stands (SHARD-v2 §5.1 §6, R56), as the
/// writer node answers each call of it: whether home appended `Scoped`, the version of the `ScopeSwitch{Registering}` this call
/// appended (none where an earlier one did), and the owners whose switch-over scan is still owed, by shard number. The call is
/// repeated until `scoped`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeSwitchProgress {
    pub scoped: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registering_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scanning: Vec<u32>,
}

/// What the writer node does for a split: give `places`, which `giver` owns, to the new shard `receiver`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardSplit {
    pub giver: u32,
    pub receiver: u32,
    pub places: Vec<PrefixRange>,
    /// The node the receiver's writer is seated on; `None` runs it on the node that writes the database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// The shards the database runs, home included, if this split starts its shard runtime (at least `receiver + 1`).
    pub shards: u32,
}

impl ShardSplit {
    /// The record's ranges, refusing none, an empty one, and a giver that is its own receiver.
    pub fn place_ranges(&self) -> Result<Vec<PlaceRange>> {
        if self.places.is_empty() || self.giver == self.receiver || self.receiver == 0 || self.shards <= self.receiver {
            return Err(Anomaly::from_code(crate::errors::SHARD_TOPOLOGY, "A split gives places to a new shard other than home within the database's shards"));
        }
        self.places.iter().map(PrefixRange::place_range).collect()
    }
}
