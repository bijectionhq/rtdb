//! Park and wake of a database of more than one shard (SHARD-v1 §8, SHARD-v2 §2): a parked database is one head and one
//! root, so a park first merges every shard into home ([`Sharded::merge_for_park`](super::Sharded::merge_for_park): each
//! shard's own database folds into home's by its `Place`, and is disposed of) and then parks today's way, and a wake is
//! at N = 1, in aligned mode, with the stream offset `d` read from the last frame.
//!
//! At N = 1 there is no shard to merge: nothing here appends a record, and the park is today's.

use rtdb_value::error::{Anomaly, Result};

use super::{Home, ShardWriter, TOPOLOGY_INVALID};

/// Checks that the database parks as one shard once every shard was merged into home, whose writer is `home_writer`:
/// refuses [`TOPOLOGY_INVALID`] when a shard other than home still owns a place, or home's root of roots still lists a
/// shard, or an own stream is left in the placement (the merge's `Stream{shard -> nil}` is not durable), since a parked
/// database is one head and one root and a pool move carries no independent shard database (SHARD-v2 §2, R46).
pub fn parks_as_one(home: &Home, home_writer: &ShardWriter) -> Result<()> {
    let placement = home.placement();
    if placement.independent_streams().next().is_some()
        || placement.shards().any(|shard| !placement.ranges_of(shard).is_empty()) || !home_writer.head().catalog().shard_roots().is_empty() {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A database parks as one shard: every other shard merges into home first"));
    }
    Ok(())
}
