//! The first lineage hop from the database that held an Xact's decision slot.

use crate::write::placement::PlacementFold;
use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::mark_fold::TrailKind;
use rtdb_value::coord::Version;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CoordinatorLineage {
    HomeData,
    OwnLog { database: Uuid },
    Adopted { giver: Uuid, place: Version },
    /// The caller opens the named succession in Home's trail to obtain its cut.
    Succeeded { lost: Uuid, successor: Uuid, at: Version },
    Unknown,
}

pub(crate) fn coordinator_lineage(
    placement: &ShardPlacement, coordinator: ShardId, epoch: u64, decision_at: Version,
) -> CoordinatorLineage {
    use CoordinatorLineage::*;

    if coordinator == ShardId::HOME {
        return HomeData;
    }

    let fold = placement.mark_fold_state();
    let trail = fold.trail();
    let Some((&start, _)) = trail.iter().rev().find(|(_, step)| step.version <= decision_at.0) else {
        return Unknown;
    };
    let row_at = |index| fold.trail_opening(index)?
        .owners().find(|row| row.shard == coordinator.0);
    let Some(row) = row_at(start) else { return Unknown };
    let database = Uuid::from_bytes(row.database);
    if database.is_nil() || row.epoch != epoch || row.epoch_from > decision_at.0 {
        return Unknown;
    }

    let mut next = start + 1;
    for (&index, step) in trail.range(next..) {
        if index != next {
            return Unknown;
        }
        next += 1;
        let current = row_at(index).map(|row| Uuid::from_bytes(row.database));
        if current == Some(database) {
            continue;
        }
        return match (step.kind, current) {
            (TrailKind::ShardSuccession, Some(successor)) if !successor.is_nil() =>
                Succeeded { lost: database, successor, at: Version(step.version) },
            (TrailKind::Stream, Some(ended)) if ended.is_nil() => {
                let Some(merge) = placement.merged_stream(database) else { return Unknown };
                if merge.shard() == coordinator && merge.ended() == Some(step.version) {
                    Adopted { giver: database, place: Version(merge.place()) }
                } else {
                    Unknown
                }
            }
            _ => Unknown,
        };
    }
    if next == fold.trail_hashes().len() as u64 {
        OwnLog { database }
    } else {
        Unknown
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;

    const COORDINATOR: ShardId = ShardId(1);
    const ORIGINAL: Uuid = Uuid::from_bytes([7; 16]);
    const SUCCESSOR: Uuid = Uuid::from_bytes([8; 16]);
    const DECISION: Version = Version(15);

    fn place(placement: &ShardPlacement, shard: ShardId, epoch: u64, at: u64) -> ShardPlacement {
        placement.fold_record(&ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: 5u32.to_be_bytes(), end: Some(6u32.to_be_bytes()) }],
            shard, epoch, seat: None,
        }, at).unwrap()
    }

    fn own_log() -> ShardPlacement {
        let placement = ShardPlacement::default().fold_record(&ShardRecord::Stream {
            shard: COORDINATOR, database: ORIGINAL,
        }, 5).unwrap();
        place(&placement, COORDINATOR, 1, 10)
    }

    #[test]
    fn coordinator_lineage_stays_on_the_original_database_across_reseats() {
        let placement = place(&own_log(), COORDINATOR, 2, 20);
        assert_eq!(coordinator_lineage(&placement, COORDINATOR, 1, DECISION),
            CoordinatorLineage::OwnLog { database: ORIGINAL });
        assert_eq!(coordinator_lineage(&placement, COORDINATOR, 2, DECISION), CoordinatorLineage::Unknown);
        assert_eq!(coordinator_lineage(&placement, ShardId::HOME, 2, DECISION), CoordinatorLineage::HomeData);
    }

    #[test]
    fn coordinator_lineage_follows_the_giver_of_a_completed_merge() {
        let placement = place(&own_log(), ShardId::HOME, 0, 20);
        let placement = placement.fold_record(&ShardRecord::Stream {
            shard: COORDINATOR, database: Uuid::nil(),
        }, 25).unwrap();
        assert_eq!(coordinator_lineage(&placement, COORDINATOR, 1, DECISION),
            CoordinatorLineage::Adopted { giver: ORIGINAL, place: Version(20) });
    }

    #[test]
    fn coordinator_lineage_keeps_the_succession_when_a_lost_giver_is_merged() {
        let placement = place(&own_log(), ShardId::HOME, 0, 20);
        let placement = placement.fold_record(&ShardRecord::ShardSuccession {
            shard: COORDINATOR, database: SUCCESSOR, epoch: 2, cut: 14,
        }, 22).unwrap();
        let placement = placement.fold_record(&ShardRecord::Stream {
            shard: COORDINATOR, database: Uuid::nil(),
        }, 25).unwrap();
        assert_eq!(coordinator_lineage(&placement, COORDINATOR, 1, DECISION),
            CoordinatorLineage::Succeeded { lost: ORIGINAL, successor: SUCCESSOR, at: Version(22) });
        let pruned = placement.prune_mark_fold(22);
        assert_eq!(coordinator_lineage(&pruned, COORDINATOR, 1, DECISION), CoordinatorLineage::Unknown);
    }
}
