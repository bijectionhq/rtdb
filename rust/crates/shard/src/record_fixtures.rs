//! Test placement constructed by the production fold.

use crate::write::placement::PlacementFold;
use crate::shard_placement::ShardPlacement;
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard_proof::record::ShardRecord;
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


/// Operation sections for a keeper tail ending in a pre-placement Control Mark.
pub fn takeover_operation_sections(
    receiver: Uuid, home_epoch: u64, control_time: i64, fold: [u8; 32],
) -> rtdb_value::error::Result<(Vec<u8>, Vec<u8>)> {
    use rtdb_shard_proof::record::{LastGrant, PlacedRecord};

    let prepare = PlacedRecord::Shard(ShardRecord::Prepare { shard: ShardId(1), database: receiver, capacity: 2 });
    let mark = PlacedRecord::Shard(ShardRecord::Mark {
        w: 2, lease_v: 2, lease_t: control_time, lease_r: 0, last_grant: LastGrant::Full(Vec::new()),
        issued: Vec::new(), home_epoch, fold, time_floor: Some(control_time), tenure_from: None,
    });
    let sections = rtdb_history::Entry::default();
    Ok((crate::write::records::encode_placed(&prepare, &sections)?, crate::write::records::encode_placed(&mark, &sections)?))
}

#[cfg(test)]
mod placement_read;

/// A placement view after one transfer, for assembly fixtures.
pub fn place_view(
    placement: &crate::PlacementView, at: u64, shard: ShardId, places: Vec<PlaceRange>, epoch: u64, seat: Option<&str>,
) -> crate::PlacementView {
    place(&placement.0, at, shard, places, epoch, seat).view()
}

pub fn initial() -> ShardPlacement { ShardPlacement::default() }
