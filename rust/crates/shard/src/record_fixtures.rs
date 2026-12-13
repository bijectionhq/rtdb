//! Test placement constructed by the production fold.

use crate::write::placement::PlacementFold;
use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
use uuid::Uuid;

/// Fold a range transfer or a seat change at its original logical version.
pub fn place(
    placement: &ShardPlacement, at: u64, shard: ShardId, ranges: Vec<PlaceRange>, epoch: u64, seat: Option<&str>,
) -> ShardPlacement {
    placement.fold_record(&ShardRecord::Place {
        places: ranges, shard, epoch, seat: seat.map(str::to_owned),
    }, at).expect("fixture placement admits the transfer")
}

/// Fold preparation and registration for an owner with a separate log.
pub fn separate_stream(
    placement: &ShardPlacement, prepared: u64, registered: u64, shard: ShardId, database: Uuid, capacity: u32,
) -> ShardPlacement {
    placement.fold_record(&ShardRecord::Prepare { shard, database, capacity }, prepared)
        .expect("fixture preparation admits the owner")
        .fold_record(&ShardRecord::Stream { shard, database }, registered)
        .expect("fixture registration admits the prepared owner")
}
