//! Park and wake of a database of more than one shard (SHARD-v1 §8): a parked database is one head and one root, so a
//! park first merges every shard into home and then parks today's way, and a wake is at N = 1, in aligned mode, with
//! the stream offset `d` read from the last frame.
//!
//! At N = 1 there is no shard to merge: nothing here appends a record, and the park is today's.

use std::sync::Arc;

use rtdb_fold_persisted::pages::ShardRoot;
use rtdb_log::frame_header::FrameCoordinates;
use rtdb_tx::replay::StreamMap;
use rtdb_value::error::{Anomaly, Result};

use super::{Home, Merged, ShardFlush, ShardWriter, StreamTail, TOPOLOGY_INVALID, merge_into_home};

/// Merges every shard in `shards` into home, whose writer is `home_writer`, so the database parks as one shard
/// (SHARD-v1 §8 "Park"); `roots` are the shards' newest roots as home's root of roots lists them. Refuses
/// [`TOPOLOGY_INVALID`] when a shard other than home still owns a place afterwards, since a parked database is one head
/// and one root: every shard's writer must be given.
pub async fn merge_for_park(
    home: &Arc<Home>, log: &dyn StreamTail, flush: &dyn ShardFlush, home_writer: &mut ShardWriter, shards: Vec<ShardWriter>,
    roots: &[ShardRoot],
) -> Result<Vec<Merged>> {
    let mut merged = Vec::with_capacity(shards.len());
    for giver in shards {
        let root = roots.iter().find(|root| root.shard == giver.shard()).cloned();
        merged.push(merge_into_home(home, log, flush, giver, home_writer, root).await?);
    }
    let placement = home.placement();
    if placement.shards().any(|shard| !placement.ranges_of(shard).is_empty()) || !home_writer.head().catalog.shard_roots().is_empty() {
        return Err(Anomaly::incorrect(TOPOLOGY_INVALID, "A database parks as one shard: every other shard merges into home first"));
    }
    Ok(merged)
}

/// The stream map a database wakes at, at N = 1 in aligned mode (SHARD-v1 §8 "Wake"): `d` is read from the
/// coordinates of the last frame of home's log, which a park leaves home's own. A database that never split wakes at
/// offset 0, today's.
pub fn wake_stream(last: &FrameCoordinates) -> Result<StreamMap> { StreamMap::of_frame(last) }
