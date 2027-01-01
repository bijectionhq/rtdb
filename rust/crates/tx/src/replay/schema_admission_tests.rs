use rtdb_value::error::Result;
use rtdb_storage_encoding::schema::{Framed, SchemaId};
use rtdb_history::admission::SchemaAdmitted;

#[test]
fn takeover_binds_only_the_requested_part_of_each_packet() {
    use super::frame_index::{Backfill, empty};

    let mut index = empty();
    let packet = [[4; 32], [5; 32], [6; 32], [7; 32]];
    for (previous, last, first, through) in [(3, 6, 4, 6), (3, 7, 3, 5), (3, 7, 8, 8), (3, 7, 6, 5)] {
        assert!(matches!(index.backfill(previous, last, &packet, first, through, |d| *d), Backfill::Invalid));
    }
    assert!(index.read(4, 4).is_none());
    assert!(matches!(index.backfill(3, 7, &packet, 5, 6, |d| *d), Backfill::Done));
    assert_eq!(index.read(5, 6), Some([[5; 32], [6; 32]].concat()));
    assert!(index.read(4, 4).is_none() && index.read(7, 7).is_none());
    let mut changed = packet;
    changed[2] = [9; 32];
    assert!(matches!(index.backfill(3, 7, &changed, 4, 8, |d| *d), Backfill::Conflict(6)));
    assert_eq!(index.read(4, 6), Some(packet[..3].concat()));
    assert!(index.read(7, 7).is_none());
    assert!(matches!(index.backfill(3, 7, &packet, 4, 8, |d| *d), Backfill::Continue(8)));
    let end = u64::MAX;
    assert!(matches!(index.backfill(end - 4, end, &packet, end, end, |d| *d), Backfill::Done));
    assert_eq!(index.read(end, end), Some(vec![7; 32]));
}

#[tokio::test]
async fn a_head_above_its_last_decision_is_named_only_over_retained_records_that_decide_nothing() -> Result<()> {
    use super::*;
    use rtdb_fold_persisted::{history::TrustRevocations, sections::{RootCovered, TxBatch}};
    use rtdb_domain::principal_revocation::TerminalPrincipalRevocation;

    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(Uuid::from_u128(42), &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
    for at in 1..=2 {
        state.apply(Lsn(at), Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections: rtdb_history::Entry::default(), fork: None, witnessed: Vec::new(),
        }, 1).await?;
    }
    let decided = state.transactions.cut();
    assert!(decided.basis.version() < Version(2));
    let named = state.undecided_through_head()?.expect("two Beacons decide nothing");
    assert_eq!((named.basis.version(), named.system_time), (Version(2), decided.system_time));
    assert_eq!(named.basis.database_id(), decided.basis.database_id());
    state.trim_to(Lsn(2));
    assert_eq!(state.undecided_through_head()?, None, "a record that was let go shows nothing");

    let row = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(9))?;
    let trust = crate::transact::trust_only_entry(&TrustRevocations::new(vec![row])?.unwrap())?;
    assert!(decides_nothing(&Record::Beacon, &trust)?);
    assert!(decides_nothing(&Record::Beacon, &rtdb_history::Entry::single(&RootCovered { publication: 3, through: 2, root: [1; 32] })?)?);
    let batch = rtdb_history::Entry::single(&TxBatch { record: rtdb_tx_contract::proto::TransactionRecord { fingerprint: Some(Vec::new()), ..Default::default() }, objects: vec![] })?;
    assert!(!decides_nothing(&Record::Beacon, &batch)?, "a batch decides, whatever cut the fold stands at");
    Ok(())
}

#[tokio::test]
async fn retained_charges_follow_successful_frames_and_release_only_trimmed_bytes() -> Result<()> {
    use super::*;

    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(Uuid::from_u128(42), &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
    let beacon = || Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
        sections: rtdb_history::Entry::default(), fork: None, witnessed: Vec::new(),
    };
    state.apply(Lsn(1), beacon(), u64::MAX - 7).await?;
    {
        let mut candidate = ApplyCandidate::new(&mut state);
        candidate.charge(6)?;
        assert_eq!(candidate.charge(2).unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
    }
    assert_eq!(state.retained_bytes(), u64::MAX - 7);
    state.apply(Lsn(2), beacon(), 7).await?;
    assert_eq!(state.retained_bytes(), u64::MAX);
    assert_eq!(state.apply(Lsn(3), beacon(), 1).await.unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
    assert_eq!(state.head, Lsn(2));
    assert_eq!(state.retained_bytes(), u64::MAX);
    assert_eq!(state.retained_below(Lsn(0)), 0);
    assert_eq!(state.retained_below(Lsn(1)), 0);
    assert_eq!(state.retained_below(Lsn(2)), u64::MAX - 7);
    assert_eq!(state.retained_below(Lsn(9)), u64::MAX);
    assert!(!state.holds_work_from(Lsn(1)), "bare Beacons are upkeep");
    assert!(!state.holds_work_from(Lsn(3)), "a segment with no record holds no work");
    state.trim_to(Lsn(2));
    assert_eq!(state.retained_bytes(), 7);
    assert_eq!(state.retained_below(Lsn(2)), 0);
    assert_eq!(state.retained_below(Lsn(3)), 7);
    state.apply(Lsn(3), beacon(), 1).await?;
    assert_eq!(state.retained_bytes(), 8);
    state.trim_to(Lsn(4));
    assert_eq!(state.retained_bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn recovered_frames_cannot_shadow_or_displace_a_resident_digest() -> Result<()> {
    use super::*;

    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(Uuid::from_u128(42), &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
    for at in [5, 6, 7, 1, 2, 3, 5, 6] {
        state.index_frame(Lsn(at), [at as u8; 32])?;
    }
    assert!(state.index_frame(Lsn(0), [0; 32]).is_err());
    assert!(state.index_frame(Lsn(6), [0; 32]).is_err());
    assert_eq!(state.frame_digests(Lsn(6), Lsn(6)), Some(vec![6; 32]));
    state.require_folded(Lsn(6), &[6; 32])?;
    assert!(state.require_folded(Lsn(6), &[0; 32]).is_err(), "another frame stands at the position");
    assert!(state.require_folded(Lsn(9), &[9; 32]).is_err(), "the state holds no frame at the position");
    assert_eq!(state.frame_digests(Lsn(5), Lsn(7)), Some([[5; 32], [6; 32], [7; 32]].concat()));
    assert!(state.frame_digests(Lsn(3), Lsn(5)).is_none());
    state.index_frame(Lsn(4), [4; 32])?;
    assert_eq!(state.frame_digests(Lsn(3), Lsn(6)), Some([[3; 32], [4; 32], [5; 32], [6; 32]].concat()));
    assert!(state.frame_digests(Lsn(5), Lsn(1)).is_none());
    assert!(state.frame_digests(Lsn(6), Lsn(5)).is_none());
    state.index_frame(Lsn(u64::MAX), [8; 32])?;
    state.index_frame(Lsn(u64::MAX), [8; 32])?;
    assert_eq!(state.frame_digests(Lsn(u64::MAX), Lsn(u64::MAX)), Some(vec![8; 32]));
    state.trim_to(Lsn(3));
    assert_eq!(state.frame_digests(Lsn(4), Lsn(5)), Some([[4; 32], [5; 32]].concat()));
    state.trim_to(Lsn(6));
    assert!(state.frame_digests(Lsn(5), Lsn(5)).is_none());
    assert_eq!(state.frame_digests(Lsn(6), Lsn(7)), Some([[6; 32], [7; 32]].concat()));
    Ok(())
}

#[tokio::test]
async fn base_replay_refuses_the_first_required_extension_admission() {
    use super::*;
    use rtdb_storage_encoding::schema::Schema;
    use rtdb_value::error::{Kind, UnsupportedKind};

    let database = Uuid::from_u128(42);
    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap();
    let admission = SchemaAdmitted::from_single("rtdb.history.RestoreCause", rtdb_storage_encoding::schema::SchemaId([0x83; 32]));
    let entry: Entry<_> = Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::aligned(17),
        sections: rtdb_history::Entry::single(&admission).unwrap(), fork: None, witnessed: Vec::new(),
    };

    let error = state.apply(Lsn(1), entry, 0).await.err().unwrap();
    assert!(error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));
    assert_eq!(state.head, Lsn(0));
    assert_eq!(state.stream, FrameCoordinates::default());
    assert!(!state.stream_fixed);
    assert!(state.transactions.head().meta.index().admitted().is_empty());
}

#[tokio::test]
async fn frozen_singleton_stage_clock_advances_time_with_an_unchanged_root() -> Result<()> {
    use super::*;
    use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
    use rtdb_fold_persisted::sections::TxBatch;
    use rtdb_storage_encoding::schema::Schema;

    let database = Uuid::from_u128(42);
    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
    let beacon = |sections| Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
        sections, fork: None, witnessed: Vec::new(),
    };

    let ordered = StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY)
        .at_stage_decision(Timestamp(40), None)?;
    let frozen = b"\x0a\x02\x10\x00\x12\x02\x10\x00\x18\x50\x28\x01";
    let section = Framed::from_parts(StagingRootEdit::NAME.into(), StagingRootEdit::ID, frozen.to_vec());
    assert_eq!(section.decode::<StagingRootEdit>()?, ordered);
    let singleton = rtdb_history::Entry::single(&ordered)?;
    assert_eq!(singleton.sections(), std::slice::from_ref(&section));

    let batch = Framed::encode(&TxBatch { record: Default::default(), objects: Vec::new() })?;
    let paired = rtdb_history::Entry::new(vec![section, batch])?;
    let error = state.apply(Lsn(1), beacon(paired), 0).await.unwrap_err();
    assert_eq!(error.message.as_deref(), Some("A transaction cannot carry a separately timed Stage decision"));
    assert_eq!(state.head, Lsn(0));
    assert!(state.apply(Lsn(1), beacon(singleton), 0).await?.is_none());
    let meta = &state.transactions.head().meta;
    assert_eq!(meta.staging_root(), &StagingRoot::EMPTY);
    assert_eq!(meta.publication_order_time(), Timestamp(40));

    let untimed = StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY);
    let refused = state.apply(Lsn(2), beacon(rtdb_history::Entry::single(&untimed)?), 0).await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::INVALID_SECTION);
    assert_eq!(state.head, Lsn(1));
    Ok(())
}

#[tokio::test]
async fn a_global_edit_without_its_transaction_batch_refuses() {
    use super::*;
    use rtdb_fold_persisted::history::SetGlobals;
    use rtdb_storage_encoding::schema::Schema;

    let database = Uuid::from_u128(42);
    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap();
    let beacon = |sections| Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
        sections, fork: None, witnessed: Vec::new(),
    };
    let admitted = SchemaAdmitted::from_single(SetGlobals::NAME, SetGlobals::ID);
    state.apply(Lsn(1), beacon(rtdb_history::Entry::single(&admitted).unwrap()), 0).await.unwrap();

    let edit = SetGlobals(std::collections::BTreeMap::from([(b"release".to_vec(), [3; 32])]));
    let error = state.apply(Lsn(2), beacon(rtdb_history::Entry::single(&edit).unwrap()), 0).await.unwrap_err();
    assert_eq!(error.code, rtdb_tx_contract::errors::MULTI_REPLAY);
    assert_eq!(error.message.as_deref(), Some("A transaction owner section requires its batch"));
    assert_eq!(state.head, Lsn(1));
}

#[tokio::test]
async fn a_trust_batch_needs_an_earlier_enrollment_before_it_can_fold() -> Result<()> {
    use super::*;
    use rtdb_fold_persisted::{history::{PrincipalRevocationCheckpoint, TrustRevocations}, sections::TxBatch};
    use rtdb_storage_encoding::{schema::Schema};
    use rtdb_domain::{principal_revocation::TerminalPrincipalRevocation};

    let catalogs = crate::follower::tests::test_catalogs();
    let db = Uuid::from_u128(42);
    let head = rtdb_fold_persisted::catalog::roots::empty(db, &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
    let beacon = |sections| Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
        sections, fork: None, witnessed: Vec::new(),
    };
    let row = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(9))?;
    let observation = crate::transact::trust_only_entry(&TrustRevocations::new(vec![row.clone()])?.unwrap())?;
    let batch = SchemaAdmitted::from_single(TxBatch::NAME, TxBatch::ID);
    let revocations = SchemaAdmitted::from_single(PrincipalRevocationCheckpoint::NAME, PrincipalRevocationCheckpoint::ID);

    let error = state.apply(Lsn(1), beacon(observation.clone()), 0).await.unwrap_err();
    assert_eq!(error.code, rtdb_value::errors::BEHIND_SCHEMA);
    state.apply(Lsn(1), beacon(rtdb_history::Entry::single(&revocations)?), 0).await?;
    let error = state.apply(Lsn(2), beacon(observation.clone()), 0).await.unwrap_err();
    assert_eq!(error.code, rtdb_value::errors::BEHIND_SCHEMA);
    assert_eq!(state.head, Lsn(1));
    assert!(state.transactions.head().meta.principal_revocations().is_empty());
    state.apply(Lsn(2), beacon(rtdb_history::Entry::single(&batch)?), 0).await?;
    assert!(state.apply(Lsn(3), beacon(observation), 0).await?.is_none());
    assert_eq!(state.transactions.head().meta.principal_revocations().receipt(&row.principal()), Some((&row, Version(3))));
    Ok(())
}

#[tokio::test]
async fn only_a_matching_rebased_publication_can_install_a_new_cursor() -> Result<()> {
    use super::*;
    use rtdb_fold_persisted::{catalog::roots, sections::RootPublish as Publication};
    use rtdb_unit_store::retirement::RetirementProbe;
    use rtdb_storage_encoding::coord::{Cut, Lsn as RootLsn, TimedCut};

    let catalogs = crate::follower::tests::test_catalogs();
    let db = Uuid::from_u128(42);
    let empty = roots::empty(db, &catalogs);
    let time = Timestamp(10);
    let meta = empty.meta.advance(TimedCut { basis: Cut::new(db.into_bytes(), 1), system_time: time })?;
    let image = catalogs.checkpoint(empty.catalog(), &meta)?;
    let through = RootLsn(1);
    let names = image.write_delta(empty.catalog(), through)?.objects()?;
    let probe = RetirementProbe::begin(&catalogs.store, &names[0].0).await?;
    assert!(probe.close(&catalogs.store).await?);
    let (root, sealed) = roots::write_root(&image, empty.catalog(), through, &catalogs.store).await?;
    assert!(sealed.next_page() > image.next_page());
    let publish = RootPublish {
        through, frontier: Version(1), root: root.digest, chain: [0; 32],
        fold: sealed.fold_digest(through)?, t_through: time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
    };
    let beacon = |publication| -> Result<_> { Ok(Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
        sections: rtdb_history::Entry::single(&Publication(publication))?, fork: None, witnessed: Vec::new(),
    }) };
    let window = meta.readable_window();
    let mut state = Committed::over(empty.with_meta(Arc::new(meta)), &catalogs, window, Lsn(2), None).await?;
    assert!(state.chain.is_none());
    assert_eq!(state.apply(Lsn(2), beacon(publish.clone())?, 17).await.unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
    state.chain = Some(published_chain(&publish));
    let before = Arc::clone(state.transactions.head().catalog());
    let mut other = publish.clone();
    other.fold[0] ^= 1;
    let error = state.apply(Lsn(2), beacon(other)?, 17).await.unwrap_err();
    assert_eq!(error.code, rtdb_tx_contract::errors::MULTI_REPLAY);
    assert!(Arc::ptr_eq(&before, state.transactions.head().catalog()));
    assert_eq!(state.head, Lsn(1));
    assert!(state.newest_root().is_none());
    state.apply(Lsn(2), beacon(publish.clone())?, 17).await?;
    assert_eq!(state.head, Lsn(2));
    assert_eq!(state.publication_at(Lsn(1)), Some(&publish));
    let newest = state.newest_root().unwrap();
    assert!(newest.releases_log() && matches!(newest.cover, RootCover::Complete(covered) if covered.through() == 1));
    assert_eq!(state.transactions.head().catalog().next_page(), sealed.next_page());
    assert_eq!(state.delta_base().unwrap().top_digest(through)?, root.digest);
    Ok(())
}

/// A log can hold a root published over a group that lacked its batch-time row. The database opens over it, the time
/// stays live here, and no record that alone holds the time may go for that root.
#[tokio::test]
async fn a_root_over_a_live_batch_time_applies_and_releases_no_record() -> Result<()> {
    use super::*;
    use rtdb_fold_persisted::{catalog::roots, live::LiveIndex, sections::RootPublish as Publication};
    use rtdb_storage_encoding::coord::{Cut, Lsn as RootLsn, TimedCut};

    let catalogs = crate::follower::tests::test_catalogs();
    let db = Uuid::from_u128(42);
    let empty = roots::empty(db, &catalogs);
    let time = Timestamp(10);
    let meta = empty.meta.advance(TimedCut { basis: Cut::new(db.into_bytes(), 1), system_time: time })?;
    let image = catalogs.checkpoint(empty.catalog(), &meta)?;
    let through = RootLsn(1);
    let (root, sealed) = roots::write_root(&image, empty.catalog(), through, &catalogs.store).await?;
    let publish = RootPublish {
        through, frontier: Version(1), root: root.digest, chain: [0; 32],
        fold: sealed.fold_digest(through)?, t_through: time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
    };
    let first = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(1), system_time: time };
    let live = LiveIndex::new(None, Default::default())
        .apply(&StagedWrite::new(first, None, std::collections::BTreeMap::new())?)?;
    let window = meta.readable_window();
    let head = HeadState::from_parts(empty.catalog().as_ref().clone(), Arc::new(meta), live, catalogs.lineage_keys.clone())?;
    let mut state = Committed::over(head, &catalogs, window, Lsn(2), None).await?;
    state.chain = Some(published_chain(&publish));
    let entry: Entry<_> = Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
        sections: rtdb_history::Entry::single(&Publication(publish))?, fork: None, witnessed: Vec::new(),
    };
    state.apply(Lsn(2), entry, 17).await?;
    let newest = state.newest_root().unwrap();
    assert!(matches!(newest.cover, RootCover::TimesLive));
    assert!(!newest.releases_log());
    assert_eq!(state.transactions.head().live().batch_times().get(&1), Some(&time));
    Ok(())
}

/// A root whose witness was lowered opens, since no merge is folded in it yet. The log above it still names the floor
/// each merge reclaimed under, so replay stops at the first record above the root's floor.
#[tokio::test]
async fn a_merge_above_a_lowered_retry_floor_does_not_replay() -> Result<()> {
    use super::*;
    use rtdb_catalog::{PublishRecord, publish::Publication};
    use rtdb_fold_persisted::{catalog::roots, sections::CatalogPublish};
    use rtdb_storage_encoding::{coord::{Cut, Lsn as RootLsn, TimedCut}, object::{ObjectName, ObjectSpace}};

    let catalogs = crate::follower::tests::test_catalogs();
    let db = Uuid::from_u128(42);
    let empty = roots::empty(db, &catalogs);
    let (time, through) = (Timestamp(10), RootLsn(1));
    let merge = PublishRecord::fixture(&Publication {
        table_oid: 1, base: RootLsn(1), inputs: vec![ObjectName { space: ObjectSpace::from_bytes([1; 32]), seq: 0 }],
        tail: None, outputs: Vec::new(), absorbs_erase: None, horizon: None,
    }, Vec::new())?;
    let mut wire = merge.wire().clone();
    wire.retry_floor = Some(20);
    let merge = PublishRecord::try_from(wire)?;
    for (floor, stops) in [(None, true), (Some(Timestamp(19)), true), (Some(Timestamp(20)), false)] {
        let meta = empty.meta.advance(TimedCut { basis: Cut::new(db.into_bytes(), 1), system_time: time })?;
        let meta = match floor { Some(floor) => meta.witnessed(floor), None => meta };
        let image = catalogs.checkpoint(empty.catalog(), &meta)?;
        let (root, sealed) = roots::write_root(&image, empty.catalog(), through, &catalogs.store).await?;
        let publish = RootPublish {
            through, frontier: Version(1), root: root.digest, chain: [0; 32],
            fold: sealed.fold_digest(through)?, t_through: time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let mut state = Committed::from_root_object(db, &catalogs, meta.readable_window(), publish).await?;
        assert_eq!(state.transactions.head().meta.effective_retry_floor(), floor);
        let entry: Entry<_> = Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections: rtdb_history::Entry::single(&CatalogPublish(merge.clone()))?, fork: None, witnessed: Vec::new(),
        };
        // The input is in no catalog, so the admitted record fails too, for that and not for its floor.
        let refused = state.apply(Lsn(2), entry, 17).await.err();
        let for_floor = refused.as_ref().is_some_and(|error| error.code == rtdb_tx_contract::errors::MULTI_REPLAY
            && error.message.as_deref().is_some_and(|message| message.contains("above the retry floor")));
        assert_eq!(for_floor, stops, "{floor:?}: {refused:?}");
        if stops { assert_eq!(state.head, Lsn(1)); }
    }
    Ok(())
}

#[tokio::test]
async fn a_cached_catalog_cannot_stand_for_another_cut_or_time() -> Result<()> {
    use rtdb_catalog::publish::RootPublish;
    use rtdb_fold_persisted::catalog::roots;
    use rtdb_storage_encoding::coord::{Cut, Lsn, TimedCut, Version};
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    let catalogs = crate::follower::tests::test_catalogs();
    let db = Uuid::from_u128(42);
    let head = roots::empty(db, &catalogs);
    let through = Lsn(7);
    let time = Timestamp(100);
    let meta = head.meta.advance(TimedCut { basis: Cut::new(db.into_bytes(), 47), system_time: time })?;
    let image = head.catalog().with_head_image_with(&meta, &rtdb_fold_persisted::BaseHead, &roots::base_inventory())?;
    let (object, sealed) = roots::write_root(&image, head.catalog(), through, &catalogs.store).await?;
    let publish = RootPublish {
        through, frontier: Version(47), root: object.digest, chain: [0; 32],
        fold: sealed.fold_digest(through)?, t_through: time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
    };
    let opened = roots::open(object, &publish, &catalogs).await?;
    assert_eq!(opened.meta.head(), meta.head());
    let alias = Lsn((1_u64 << 62) | through.0);
    let oversized = RootPublish { through: alias, frontier: Version(alias.0), ..publish.clone() };
    assert_eq!(roots::root(db, &oversized), object);
    for wrong in [
        oversized,
        RootPublish { through: Lsn(8), ..publish.clone() },
        RootPublish { t_through: Timestamp(101), ..publish.clone() },
        RootPublish { frontier: Version(46), ..publish.clone() },
        RootPublish { fold: [1; 32], ..publish.clone() },
    ] {
        let error = roots::open(object, &wrong, &catalogs).await.err().expect("substituted publication");
        assert_eq!(error.code, rtdb_fold_contract::errors::INSTALL_REFUSED);
    }
    Ok(())
}

#[tokio::test]
async fn retained_trust_checks_the_overlapping_and_adjacent_predecessors() -> Result<()> {
    use super::*;
    use rtdb_fold_persisted::{history::{PrincipalRevocationCheckpoint, TrustRevocations}, sections::TxBatch};
    use rtdb_storage_encoding::{schema::Schema};
    use rtdb_domain::{principal_revocation::TerminalPrincipalRevocation};

    let catalogs = crate::follower::tests::test_catalogs();
    let db = Uuid::from_u128(42);
    let duration = std::time::Duration::from_secs(60);
    let inventory = catalogs.schemas()?;
    let log = rtdb_log::test_support::memory_log();
    let codec = RecordCodec::aligned(db).in_cell("cell");
    let view = LogView { log: &log, codec: &codec };
    let row = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(9))?;
    let observation = crate::transact::trust_only_entry(&TrustRevocations::new(vec![row.clone()])?.unwrap())?;
    let beacon = |sections| Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
        sections, fork: None, witnessed: Vec::new(),
    };
    let enrollment = SchemaAdmitted::from_single(PrincipalRevocationCheckpoint::NAME, PrincipalRevocationCheckpoint::ID);
    let absent = AdmittedSchemas::default().apply(SchemaAdmitted::from_single(TxBatch::NAME, TxBatch::ID), &inventory)?;
    let enrolled = absent.apply(enrollment.clone(), &inventory)?;
    assert_eq!(enrolled.apply(enrollment.clone(), &inventory)?, absent.apply(enrollment.clone(), &inventory)?);

    let head = rtdb_fold_persisted::catalog::roots::empty(db, &catalogs);
    let meta = Arc::new(head.meta.admit_schemas(SchemaAdmitted::from_single(TxBatch::NAME, TxBatch::ID), &inventory)?
        .admit_schemas(enrollment.clone(), &inventory)?);
    let head = head.with_meta(meta);
    let root_publish = RootPublish {
        through: rtdb_storage_encoding::coord::Lsn(10), frontier: Version(10), root: [1; 32],
        chain: [0; 32], fold: [2; 32], t_through: Timestamp::MIN,
        reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
    };
    let root = RootPublished {
        at: Lsn(11), root: rtdb_fold_persisted::catalog::roots::root(db, &root_publish), root_publish, cover: RootCover::Opened,
    };
    let mut negative = root.clone();
    negative.root_publish.frontier = Version(9);
    assert_eq!(Committed::over(head.clone(), &catalogs, duration, Lsn(11), Some(negative)).await.err().unwrap().code,
        rtdb_frame_evidence::errors::VERSION_UNMAPPED);

    let mut offset = root.clone();
    offset.root_publish.frontier = Version(50);
    let mut mapped = Committed::over(head.clone(), &catalogs, duration, Lsn(4), Some(offset)).await?;
    for (end, coordinates, expected) in [
        (43, FrameCoordinates::aligned(40), Some(rtdb_tx_contract::errors::MULTI_REPLAY)),
        (3, FrameCoordinates::aligned(41), Some(rtdb_frame_evidence::errors::STREAM_MISALIGNED)),
        (3, FrameCoordinates::aligned(40), None),
    ] {
        let cut = rtdb_fold_persisted::sections::FlushCut::Boundary {
            end: rtdb_storage_encoding::coord::Lsn(end), through_tx: Some(Version(43)),
        };
        let mut entry = beacon(rtdb_history::Entry::single(&cut)?);
        entry.coordinates = coordinates;
        let checked = mapped.check_entry(Lsn(4), &entry, Some(&enrolled), Some(view))?;
        let result = mapped.apply_checked(Lsn(4), entry, 0, checked, ReplayPreparation::AlreadyPrepared, Committed::read_stream).await;
        assert_eq!(result.err().map(|error| error.code), expected);
    }
    assert_eq!(mapped.version_at(mapped.head)?, Version(44));
    let mut control = beacon(observation.clone());
    control.coordinates = FrameCoordinates::aligned(41);
    assert_eq!(mapped.read_stream(Lsn(5), &control).unwrap_err().code, rtdb_frame_evidence::errors::STREAM_MISALIGNED);
    control.coordinates = FrameCoordinates::aligned(40);
    let checked = mapped.check_entry(Lsn(5), &control, Some(&enrolled), Some(view))?;
    assert!(mapped.apply_checked(Lsn(5), control, 0, checked, ReplayPreparation::AlreadyPrepared, Committed::read_stream).await?.is_none());
    assert_eq!(mapped.version_at(mapped.head)?, Version(45));
    assert!(mapped.transactions.head().meta.principal_revocations().is_empty());

    let mut state = Committed::over(head.clone(), &catalogs, duration, Lsn(9), Some(root.clone())).await?;

    let covered = beacon(observation.clone());
    assert_eq!(state.check_entry(Lsn(9), &covered, Some(&absent), Some(view)).err().unwrap().code,
        rtdb_value::errors::BEHIND_SCHEMA);
    assert_eq!(state.check_entry(Lsn(9), &covered, None, Some(view)).err().unwrap().code,
        rtdb_tx_contract::errors::MULTI_REPLAY);
    assert_eq!(state.head, Lsn(8));

    let checked = state.check_entry(Lsn(9), &covered, Some(&enrolled), Some(view))?;
    assert!(state.apply_checked(Lsn(9), covered, 0, checked, ReplayPreparation::AlreadyPrepared, Committed::read_stream).await?.is_none());
    assert!(state.transactions.head().meta.principal_revocations().is_empty());
    let exact_repeat = beacon(rtdb_history::Entry::single(&enrollment)?);
    state.check_entry(Lsn(10), &exact_repeat, Some(&enrolled), Some(view))?;
    let chain = rtdb_fold_core::digest::chain_link(rtdb_fold_core::digest::chain_link([4; 32], [5; 32]), [6; 32]);
    let base = FrameChain::anchored([4; 32], 8);
    let frames = [[5; 32], [6; 32]].concat();
    let link = rtdb_fold_core::digest::chain_link;
    let suffix = base.extended(10, &frames, link).unwrap();
    assert_eq!(suffix.covering(10), Some(chain));
    assert!(base.extended(9, &frames, link).is_none());
    let next = base.link(9, [5; 32], link).unwrap();
    assert_eq!(next.read(10, [6; 32], link).unwrap().covering(10), Some(chain));
    assert_eq!(suffix.read(9, [5; 32], link).unwrap().covering(10), Some(chain));
    assert!(base.read(10, [6; 32], link).is_none());

    let mut adjacent = Committed::over(head, &catalogs, duration, Lsn(11), Some(root)).await?;
    let adjacent_observation = beacon(observation);
    let checked = adjacent.check_entry(Lsn(11), &adjacent_observation, Some(&enrolled), Some(view))?;
    assert!(adjacent.check_entry(Lsn(11), &adjacent_observation, Some(&absent), Some(view)).is_err());
    assert!(adjacent.apply_checked(Lsn(11), adjacent_observation, 0, checked, ReplayPreparation::AlreadyPrepared, Committed::read_stream).await?.is_none());
    assert_eq!(adjacent.transactions.head().meta.principal_revocations().receipt(&row.principal()), Some((&row, Version(11))));
    Ok(())
}

#[tokio::test]
async fn a_refused_last_fold_leaves_the_original_admission_and_stream() -> Result<()> {
    use super::*;
    use rtdb_fold_persisted::{history::{StagingRoot, StagingRootEdit}, sections::TxBatch};
    use rtdb_storage_encoding::schema::Schema;

    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(Uuid::from_u128(42), &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
    let entry = |sections| Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::aligned(17),
        sections, fork: None, witnessed: Vec::new(),
    };
    let admission = SchemaAdmitted::from_single(TxBatch::NAME, TxBatch::ID);
    let admission = Framed::encode(&admission)?;
    let untimed = Framed::encode(&StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY))?;

    assert!(state.apply(Lsn(1), entry(rtdb_history::Entry::new(vec![admission.clone(), untimed])?), 0).await.is_err());
    assert_eq!(state.head, Lsn(0));
    assert!(!state.stream_fixed);
    assert!(state.transactions.head().meta.admitted_schemas().is_empty());
    state.apply(Lsn(1), entry(rtdb_history::Entry::new(vec![admission])?), 0).await?;
    state.transactions.head().meta.admitted_schemas().require::<TxBatch>()?;
    Ok(())
}

/// `Logkeeper.Fold.machineM_checkpoint`, refusal half, at `Committed`'s step: a refused frame leaves the state at
/// its prefix, and no extension of the refused prefix applies (the next position is refused as out of order, the
/// refused frame is refused again); the unrefused log still resumes from that same state.
#[tokio::test]
async fn a_refused_prefix_refuses_every_extension() -> Result<()> {
    use super::*;
    use rtdb_fold_persisted::{history::{StagingRoot, StagingRootEdit}, sections::TxBatch};
    use rtdb_storage_encoding::schema::Schema;

    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(Uuid::from_u128(42), &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
    let entry = |sections| Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::aligned(17),
        sections, fork: None, witnessed: Vec::new(),
    };
    let admission = SchemaAdmitted::from_single(TxBatch::NAME, TxBatch::ID);
    let admission = Framed::encode(&admission)?;
    let untimed = Framed::encode(&StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY))?;
    let refused = rtdb_history::Entry::new(vec![admission.clone(), untimed])?;
    let applies = rtdb_history::Entry::new(vec![admission])?;

    assert!(state.apply(Lsn(1), entry(refused.clone()), 0).await.is_err());
    assert_eq!(state.head, Lsn(0));
    assert!(state.apply(Lsn(2), entry(applies.clone()), 0).await.is_err());
    assert_eq!(state.head, Lsn(0));
    assert!(state.apply(Lsn(1), entry(refused), 0).await.is_err());
    assert_eq!(state.head, Lsn(0));
    state.apply(Lsn(1), entry(applies), 0).await?;
    assert_eq!(state.head, Lsn(1));
    Ok(())
}

#[tokio::test]
async fn a_trust_batch_folds_the_scoped_observation_without_an_application_receipt() {
    use super::*;
    use rtdb_fold_persisted::history::{PrincipalRevocationCheckpoint, TrustRevocations};
    use rtdb_storage_encoding::{schema::Schema};
    use rtdb_domain::{principal_revocation::TerminalPrincipalRevocation};

    let database = Uuid::from_u128(42);
    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap();
    let beacon = |sections| Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
        sections, fork: None, witnessed: Vec::new(),
    };
    let eager = state.transactions.head().meta.admitted_schemas().admissions(&state.readable_schemas).unwrap().unwrap();
    state.apply(Lsn(1), beacon(rtdb_history::Entry::single(&eager).unwrap()), 0).await.unwrap();
    let enrollment = SchemaAdmitted::from_single(PrincipalRevocationCheckpoint::NAME, PrincipalRevocationCheckpoint::ID);
    state.apply(Lsn(2), beacon(rtdb_history::Entry::single(&enrollment).unwrap()), 0).await.unwrap();

    let row = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(9)).unwrap();
    let edit = TrustRevocations::new(vec![row.clone()]).unwrap().unwrap();
    let sections = crate::transact::trust_only_entry(&edit).unwrap();
    let log = rtdb_log::test_support::memory_log();
    let in_cell = |cell| RecordCodec::aligned(database).in_cell(cell);
    let wrong_cell = state.apply_log(&log, &in_cell("other"), Lsn(3), beacon(sections.clone()), 0)
        .await.unwrap_err();
    assert_eq!(wrong_cell.code, rtdb_tx_contract::errors::MULTI_REPLAY);
    assert_eq!(state.head, Lsn(2));
    assert!(state.transactions.head().meta.principal_revocations().is_empty());

    let receipt = state.apply_log(&log, &in_cell("cell"), Lsn(3), beacon(sections), 0)
        .await.unwrap();
    assert!(receipt.is_none());
    assert_eq!(state.head, Lsn(3));
    assert_eq!(state.transactions.head().meta.principal_revocations().receipt(&row.principal()), Some((&row, Version(3))));
}

#[tokio::test]
async fn replay_at_a_supplied_version_still_requires_the_next_log_position() {
    use super::*;

    let database = Uuid::from_u128(42);
    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap();
    let entry = || Entry {
        record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
        sections: rtdb_history::Entry::default(), fork: None, witnessed: Vec::new(),
    };

    let error = state.apply_at(Lsn(2), Version(18), entry(), 0).await.unwrap_err();
    assert_eq!(error.code, rtdb_tx_contract::errors::MULTI_REPLAY);
    assert_eq!(state.head, Lsn(0));
    assert!(state.apply_at(Lsn(1), Version(17), entry(), 0).await.unwrap().is_none());
    assert_eq!(state.head, Lsn(1));
    assert!(!state.stream_fixed);
}

#[test]
fn folding_an_unreadable_schema_admission_refuses_behind_schema() {
    let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
    let unknown = SchemaAdmitted::from_single("rtdb.test.UnknownFamily", SchemaId([0xaa; 32]));
    let section = Framed::encode(&unknown).unwrap();
    let decoded: SchemaAdmitted = section.decode().unwrap();
    let meta = rtdb_fold_persisted::history::DbHead::genesis([1; 16]);
    assert!(meta.admit_schemas(decoded, &inventory).unwrap_err().is(&rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::BehindSchema)));
}
