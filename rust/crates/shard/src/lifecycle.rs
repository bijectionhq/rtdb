//! Lifecycle decisions over authenticated shard history.

use rtdb_fold_persisted::history::{DbHead, PlacementSnapshot, PlacementTrailSnapshot};
use logkeeper_contract::{Head, Lsn, Refusal, SegmentRef};
use rtdb_log::{
    DatabaseLog, scoped_head::HeadObservation, sealed_frame::{SealedFrame, find_line_frame},
};
use rtdb_shard_proof::PlacedFrameFacts;
use rtdb_unit_store::seal_archive::Archive;
use rtdb_value::{coord::Version, error::{Anomaly, AnomalyCategory, Result}, schema::Schema};

/// Whether the database's authenticated catalog admits the placement family.
pub fn catalog_admits_placement(head: &DbHead) -> bool {
    head.admitted_schemas().schemas().any(|(family, _)| {
        matches!(family, PlacementSnapshot::NAME | PlacementTrailSnapshot::NAME)
    })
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
    use rtdb_fold_persisted::{catalog::roots::host_inventory, head_extension::{BaseHead, HeadExtension}, history::ReservationSnapshot};
    use rtdb_format::log_record::{Record, reservation::{ReservationEvent, ReservationRecord}};
    use rtdb_history::{Entry, admission::SchemaAdmitted};
    use rtdb_typed::reservation::Footprint;
    use rtdb_value::{coord::Cut, reservation::Requirement};

    #[test]
    fn a_never_placed_database_with_reservations_stays_base() {
        let database = [1; 16];
        let base: &dyn HeadExtension = &BaseHead;
        let inventory = base.inventory().unwrap();
        let event = Record::Reservation(ReservationRecord {
            sequence: 12,
            event: ReservationEvent::Reserved {
                principal: [1; 32],
                requirement: Requirement::Public,
                lapse: 90,
                footprint: Footprint::encode_all(&[]).unwrap(),
            },
        });
        let bytes = rtdb_tx::log_entry::encode_continuing(&event, &Entry::default()).unwrap();
        let (record, sections) = rtdb_tx::log_entry::decode_continuing(&bytes).unwrap();
        let head = DbHead::genesis(database)
            .fold_frame(Cut::new(database, 1), None, None, &sections, &record, &inventory).unwrap();
        let snapshots = head.snapshots().unwrap();
        assert!(snapshots.section(ReservationSnapshot::NAME).is_some());
        assert!(snapshots.section(PlacementSnapshot::NAME).is_none());
        let reopened = DbHead::restore(&snapshots, &inventory).unwrap();
        assert_eq!(reopened.reservation_register().reservations().count(), 1);
        assert!(reopened.shard_placement().is_absent());
        assert!(!catalog_admits_placement(&reopened));

        for (family, id) in [(ReservationSnapshot::NAME, ReservationSnapshot::ID), (Record::NAME, Record::ID)] {
            let admitted = reopened.admit_schemas(SchemaAdmitted::from_single(family, id), &inventory).unwrap();
            assert!(!catalog_admits_placement(&admitted), "{family}");
        }
        let placed = reopened.admit_schemas(
            SchemaAdmitted::from_single(PlacementSnapshot::NAME, PlacementSnapshot::ID), &host_inventory(),
        ).unwrap();
        assert!(catalog_admits_placement(&placed));
    }
}
