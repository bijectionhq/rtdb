//! Lifecycle decisions over authenticated shard history.

use logkeeper_contract::{Head, Lsn, Refusal, SegmentRef};
use rtdb_fold_persisted::head::HeadState;
use rtdb_log::{
    DatabaseLog, scoped_head::HeadObservation, sealed_frame::{SealedFrame, find_line_frame},
};
use rtdb_shard_proof::PlacedFrameFacts;
use rtdb_unit_store::seal_archive::Archive;
use rtdb_value::{coord::Version, error::{Anomaly, AnomalyCategory, Result}};

/// The first Place on the published Home version line.
pub fn placed_from(head: &rtdb_fold_persisted::history::DbHead) -> Option<Version> {
    let first = head.shard_placement().mark_fold_state().placed_from();
    (first != 0).then_some(Version(first))
}

/// The next retained placement boundary visible to a feed at this head.
pub fn feed_boundary(head: &rtdb_fold_persisted::history::DbHead, after: Version) -> Option<Version> {
    let state = head.shard_placement().mark_fold_state();
    next_feed_boundary(state.trail().values(), after.0, state.placed_from()).map(Version)
}

fn next_feed_boundary<'a>(
    mut leaves: impl Iterator<Item = &'a rtdb_history::mark_fold::TrailLeaf>, after: u64, placed_from: u64,
) -> Option<u64> {
    leaves.find(|leaf| leaf.version > after && leaf.version >= placed_from)
        .map(|leaf| leaf.version)
}

/// Whether Home alone holds the complete history that a park or terminal read serves.
pub fn home_holds_history(head: &HeadState) -> bool {
    head.meta.shard_placement().held_by_home() && head.catalog().shard_roots().is_empty()
}

/// Resolves a pre-Place fork at the Home anchor of its certified cut.
pub async fn placed_fork_cut_lsn(
    log: &DatabaseLog, observed: &HeadObservation, cut: Version, archive: &Archive<'_>,
) -> Result<Lsn> {
    let head = &observed.head.value;
    let newest = match head {
        Head::Hot { genesis, .. } => {
            let segment = SegmentRef::new(genesis.clone());
            log.segments.query(&segment).await.map_err(rtdb_log::log_error)?.commit
        }
        Head::Cold(_) | Head::End { .. } => head.recorded(),
    };
    let found = find_line_frame(log.database().into(), cut, Lsn(1), newest, &PlacedFrameFacts, |at| {
        fork_frame(log, head, archive, at)
    }).await?;
    found.ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::CUT_UNSEALABLE,
        "The fork cut has no retained signed Home anchor"))?.position()
}

async fn fork_frame(log: &DatabaseLog, head: &Head, archive: &Archive<'_>, at: Lsn) -> Result<Option<SealedFrame>> {
    match log.segment_holding_from(head, at).await {
        Ok(Some(segment)) => match log.frame_batch(&segment, at).await {
            Ok(batch) if batch.witness.genesis.db.same_database(&log.db) => return batch.take(at).map(Some),
            Ok(_) => return Err(rtdb_log::log_error(Refusal::Corrupted)),
            Err(error) if matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Unavailable) => {}
            Err(error) => return Err(error),
        },
        Ok(None) => {}
        Err(error) => return Err(rtdb_log::log_error(error)),
    }
    Ok(archive.cut(at).await?.filter(|frame| frame.witness.genesis.db.same_database(&log.db)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{BaseHead, HeadExtension, catalog::roots::host_inventory, history::{DbHead, PlacementSnapshot, ReservationSnapshot}};
    use rtdb_format::log_record::reservation::{ReservationEvent, ReservationRecord};
    use rtdb_format::log_record::ContinuingRecord as Record;
    use rtdb_history::{Entry, admission::SchemaAdmitted};
    use rtdb_value::schema::Schema;
    use rtdb_typed::reservation::Footprint;
    use rtdb_value::coord::Cut;

    #[test]
    fn feed_caps_at_the_next_placement_trail_leaf() {
        use rtdb_history::{mark_fold::{TrailKind, TrailLeaf}, merkle::TreeRoot};

        let empty = TreeRoot::empty();
        let leaf = TrailLeaf {
            version: 6, kind: TrailKind::Stream, placement: empty, tables: empty, owners: empty,
        };
        let leaves = [leaf, TrailLeaf { version: 8, kind: TrailKind::Place, ..leaf }];
        assert_eq!(next_feed_boundary(leaves.iter(), 5, 1), Some(6));
        assert_eq!(next_feed_boundary(leaves.iter(), 6, 1), Some(8));
        assert_eq!(next_feed_boundary(leaves.iter(), 8, 1), None);
    }

    #[test]
    fn a_never_placed_database_with_reservations_stays_base() {
        let database = [1; 16];
        let base: &dyn HeadExtension = &BaseHead;
        let inventory = base.inventory().unwrap();
        let event = Record::Reservation(ReservationRecord {
            sequence: 12,
            event: ReservationEvent::Reserved {
                principal: [1; 32],
                lapse: 90,
                footprint: Footprint::encode_all(&[]).unwrap(),
            },
        });
        let bytes = rtdb_tx::log_entry::encode_continuing(&event, &Entry::default()).unwrap();
        let (record, sections) = rtdb_tx::log_entry::decode_continuing(&bytes).unwrap();
        let head = DbHead::genesis(database)
            .fold_frame(Cut::new(database, 1), None, None, &sections, &record, &inventory).unwrap();
        let snapshots = base.checkpoint(&head, &inventory).unwrap();
        let shard: &dyn HeadExtension = &crate::PlacedHead;
        let with_shard = shard.checkpoint(&head, &shard.inventory().unwrap()).unwrap();
        assert_eq!(snapshots.encode().unwrap(), with_shard.encode().unwrap());
        assert!(snapshots.section(ReservationSnapshot::NAME).is_some());
        assert!(snapshots.section(PlacementSnapshot::NAME).is_none());
        let reopened = DbHead::restore(&snapshots, &inventory).unwrap();
        assert_eq!(reopened.reservation_register().reservations().count(), 1);
        assert!(reopened.shard_placement().is_absent());
        assert!(!reopened.placed());

        for (family, id) in [(ReservationSnapshot::NAME, ReservationSnapshot::ID), (ReservationRecord::NAME, ReservationRecord::ID), (rtdb_format::log_record::Record::NAME, rtdb_format::log_record::Record::ID)] {
            let admitted = reopened.admit_schemas(SchemaAdmitted::from_single(family, id), &inventory).unwrap();
            assert!(!admitted.placed(), "{family}");
        }
        let placed = reopened.admit_schemas(
            SchemaAdmitted::from_single(PlacementSnapshot::NAME, PlacementSnapshot::ID), &host_inventory(),
        ).unwrap();
        assert!(placed.placed());
        assert!(placed.placed_decide().uses_aligned_effects());
        assert_eq!(placed.placed_decide().range_holders(), [rtdb_format::log_record::shard::ShardId::HOME].into());
    }
}
