use rtdb_history::{Entry, lineage::Restored};
use rtdb_value::{
    coord::{Cut, Lsn, SpaceId, TimedCut},
    timestamp::Timestamp,
};

use super::*;
use rtdb_catalog::publish::ForkEdge;
use crate::{catalog::roots::base_inventory, history::{DbHead, restore::Restore}, meta::HeadLimits};

const PARENT: DatabaseId = DatabaseId([1; 16]);
const CHILD: DatabaseId = DatabaseId([2; 16]);
const LEDGER: DatabaseId = DatabaseId([3; 16]);
const NAMESPACE: FenceNamespace = FenceNamespace([4; 32]);
const LINEAGE: FenceLineage = FenceLineage {
    epoch: 1,
    ..FenceLineage::first(LEDGER)
};
const FENCE: FenceId = FenceId {
    namespace: NAMESPACE,
    key: FenceKey {
        lineage: LINEAGE,
        slot: 1,
    },
};

fn at(position: u64, time: i64) -> TimedCut {
    TimedCut {
        basis: Cut::new(PARENT.0, position),
        system_time: Timestamp(time),
    }
}

fn enrolled_head() -> Result<DbHead> {
    let head = DbHead::genesis(PARENT.0).advance(at(8, 800))?;
    let mut image = FenceRegister::default();
    image.mark_enrolled(NAMESPACE, LEDGER, FenceIssuer {
        store_epoch: 0, generation: NonZeroU64::MIN, lineage: LINEAGE,
    }).unwrap();
    image.raise(FENCE, FenceValue::at(15).unwrap(), Version(6));
    image.seal(
        NAMESPACE,
        FenceSpan::new(FenceLineage::first(LEDGER), FenceUpper::To(LINEAGE)).unwrap(),
        Version(7),
    );
    image.confirm(NAMESPACE, LINEAGE, head.fence_incarnation(), Version(8));
    Ok(head.with_fence_floors(image))
}

#[test]
fn fence_floors_round_trip_checkpoint_and_are_absent_on_an_untouched_database() -> Result<()> {
    let inventory = base_inventory();
    let empty = DbHead::genesis(PARENT.0).snapshots()?;
    assert!(empty.section(FenceFloors::NAME).is_none());
    assert!(
        DbHead::restore(&empty, &inventory)?
            .fence_floors()
            .is_empty()
    );

    let head = enrolled_head()?;
    let snapshots = head.snapshots()?;
    assert!(snapshots.section(FenceFloors::NAME).is_some());
    let opened = DbHead::restore(&snapshots, &inventory)?;
    assert_eq!(opened.fence_floors(), head.fence_floors());
    assert_eq!(opened.fence_incarnation(), head.fence_incarnation());
    Ok(())
}

#[test]
fn fence_floors_keep_the_head_across_all_restore_folds_and_reenroll_the_fork() -> Result<()> {
    let head = enrolled_head()?;
    let restore = Restore {
        position: 2,
        cap: Timestamp(200),
        marker_commit: Some(Timestamp(900)),
        at: 9,
        through: 8,
        root: [7; 32],
        kept: None,
        scope_change: None,
        previous_marker: None,
    };
    let entry = Entry::single(&Restored {
        position: Version(2),
        cap: 200,
        marker_commit_micros: 900,
        at: Lsn(8),
        root: [7; 32],
        kept: None,
        scope_change: None,
        previous_marker: None,
    })?;
    let folded = head.fold(at(9, 900).basis, None, None, &entry, &base_inventory())?;
    let installed = head.restored(restore)?;
    for current in [folded, installed] {
        assert_eq!(current.fence_incarnation().marker, Version(9));
        assert_eq!(
            current.fence_floors().get(FENCE),
            head.fence_floors().get(FENCE)
        );
        assert_eq!(
            current.fence_floors().seals().collect::<Vec<_>>(),
            head.fence_floors().seals().collect::<Vec<_>>()
        );
        assert_eq!(current.fence_floors().confirmations().count(), 0);
        assert!(current.fence_floors().is_enrolled(NAMESPACE, LEDGER));
    }

    let child = DbHead::fork_child(
        &head,
        PARENT.0,
        CHILD.0,
        8,
        Some(at(2, 200)),
        ForkEdge {
            predecessor: SpaceId::catalog(PARENT),
            through: rtdb_value::coord::Lsn(8),
            frontier: rtdb_value::coord::Version(8),
            evidence: [7; 32],
        },
        HeadLimits::default(),
    )?;
    assert_eq!(
        child.fence_incarnation(),
        FenceIncarnation {
            database: CHILD,
            marker: Version(0)
        }
    );
    assert_eq!(
        child.fence_floors().get(FENCE),
        head.fence_floors().get(FENCE)
    );
    assert_eq!(child.fence_floors().seals().count(), 1);
    assert_eq!(child.fence_floors().confirmations().count(), 0);
    assert_eq!(child.fence_floors().enrollment(NAMESPACE, LEDGER),
               head.fence_floors().enrollment(NAMESPACE, LEDGER));
    let reopened = DbHead::restore(&child.snapshots()?, &base_inventory())?;
    assert_eq!(reopened.fence_floors(), child.fence_floors());
    Ok(())
}

#[test]
fn fence_floors_reject_an_empty_image_a_zero_raise_and_duplicate_ledger_scopes() -> Result<()> {
    assert!(FenceFloors::try_decode(&[]).is_err());
    let head = enrolled_head()?;
    let mut encoded = FenceFloors(head.fence_floors().clone()).wire();
    let mut lost = encoded.clone();
    lost.ledgers[0].entries.clear();
    assert!(FenceFloors::try_decode(&lost.encode_to_vec()).is_err(), "a fence that got lost guards nothing");
    encoded.ledgers.push(encoded.ledgers[0].clone());
    assert!(FenceFloors::try_decode(&encoded.encode_to_vec()).is_err());
    encoded.ledgers.pop();
    encoded.ledgers[0].entries[0].value = Some(wire::entry::Value::At(0));
    assert!(FenceFloors::try_decode(&encoded.encode_to_vec()).is_err());
    Ok(())
}

#[test]
fn a_fence_ledger_says_whether_its_enrollment_is_active_and_under_which_epoch() -> Result<()> {
    let image = FenceFloors(enrolled_head()?.fence_floors().clone()).wire();
    let without = |change: fn(&mut wire::Ledger)| {
        let mut image = image.clone();
        change(&mut image.ledgers[0]);
        FenceFloors::try_decode(&image.encode_to_vec())
    };
    assert!(without(|_| ()).is_ok());
    for change in [
        (|ledger| ledger.active_enrollment = None) as fn(&mut wire::Ledger),
        |ledger| ledger.enrolled = None,
        |ledger| ledger.enrollment.as_mut().unwrap().store_epoch = None,
        |ledger| ledger.enrollment.as_mut().unwrap().generation = None,
    ] {
        assert_eq!(without(change).unwrap_err().code, crate::errors::FOLD_INVALID_SNAPSHOT);
    }
    Ok(())
}

#[test]
fn fence_floors_without_a_lineage_tag_keep_the_floor_but_require_readmission() -> Result<()> {
    let head = enrolled_head()?;
    let mut encoded = FenceFloors(head.fence_floors().clone()).wire();
    encoded.ledgers[0].enrollment = None;
    assert_eq!(
        FenceFloors::try_decode(&encoded.encode_to_vec()).unwrap_err().code,
        crate::errors::FOLD_INVALID_SNAPSHOT,
    );

    encoded.ledgers[0].enrolled = Some(false);
    encoded.ledgers[0].active_enrollment = Some(false);
    let opened = FenceFloors::try_decode(&encoded.encode_to_vec())?.0;
    assert!(!opened.is_enrolled(NAMESPACE, LEDGER));
    assert_eq!(opened.claim_enrollment(NAMESPACE, LEDGER), None);
    assert_eq!(opened.get(FENCE), head.fence_floors().get(FENCE));
    Ok(())
}

#[test]
fn fence_floors_keep_stamp_and_issuer_independently_at_the_birth() -> Result<()> {
    use rtdb_typed_model::fence::FenceWrite;
    let previous = FenceIssuer {
        store_epoch: 0,
        generation: NonZeroU64::new(1).unwrap(),
        lineage: LINEAGE,
    };
    let current = FenceIssuer {
        store_epoch: 0,
        generation: NonZeroU64::new(2).unwrap(),
        lineage: FenceLineage {
            epoch: 2,
            ..LINEAGE
        },
    };
    let stamp = LineageStamp::new(previous, Default::default(), previous.lineage).unwrap();
    let mut floors = FenceRegister::default();
    assert!(
        floors
            .record_issuer(NAMESPACE, &FenceWrite::Stamp { stamp: stamp.clone(), ledger: false })
            .unwrap()
    );
    assert!(
        floors
            .record_issuer(
                NAMESPACE,
                &FenceWrite::Confirm {
                    lineage: current.lineage,
                    issued_under: current
                }
            )
            .unwrap()
    );
    let head = DbHead::genesis(CHILD.0).with_inherited_fence_floors([&floors])?;
    let reopened = DbHead::restore(&head.snapshots()?, &base_inventory())?;
    let authority = reopened.fence_floors().authority(NAMESPACE).unwrap();
    assert_eq!(authority.floor(), current);
    assert_eq!(authority.highest_stamp(), Some(&stamp));
    Ok(())
}
