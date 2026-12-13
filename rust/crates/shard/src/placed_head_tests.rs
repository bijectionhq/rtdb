use crate::{HeadFold, HeadPlacement as _, PlacedHead};
use rtdb_fold_persisted::{history::{DbHead, HostRegisters}, sections::HistoryFloorRaised};
use rtdb_shard_proof::record::PlacedRecord as Record;
use rtdb_history::Entry;
use rtdb_value::{coord::{Cut, TimedCut, Version}, schema::Framed, timestamp::Timestamp};

#[test]
fn a_db_head_restores_the_installed_placement_and_refuses_it_in_the_base_fold() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_shard_proof::record::ShardRecord;
    let inventory = PlacedHead::schemas().unwrap();
    let head = DbHead::new(TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) }, HostRegisters::default()).unwrap();
    let place = ShardRecord::Place {
        places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: None }], shard: ShardId(1), epoch: 1, seat: None,
    };
    let refused = head.fold_frame(Cut::new([1; 16], 1), None, None, &Entry::default(), &Record::Shard(place.clone()).encode_opaque().unwrap(), &inventory).unwrap_err();
    assert_eq!(refused.code, rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
    let placed = head.fold(Cut::new([1; 16], 1), None, None, &Entry::default(), &inventory).unwrap()
        .fold_shard_record(&place, 1).unwrap();
    assert_eq!(placed.shard_placement().version(), 1);
    assert_eq!(placed.shard_placement().owner(rtdb_value::cell::Cell::in_place(rtdb_value::id::Place::At([0x50, 0, 0, 0]), 9)).shard, ShardId(1));
    let beacon = placed.fold_frame(Cut::new([1; 16], 2), None, None, &Entry::default(), &rtdb_format::log_record::ContinuingRecord::Beacon, &inventory).unwrap();
    assert_eq!(beacon.shard_placement(), placed.shard_placement());
    use rtdb_fold_persisted::{BaseHead, HeadExtension};
    use rtdb_value::{error::{Kind, UnsupportedKind}, schema::Schema};

    let placed_codec: &dyn HeadExtension = &PlacedHead;
    let base_codec: &dyn HeadExtension = &BaseHead;
    let snapshots = placed_codec.checkpoint(&beacon, &inventory).unwrap();
    assert!(snapshots.section("rtdb.fold.PlacedHeadSnapshot").is_some());
    let restored = placed_codec.open(&snapshots, &inventory, Version(2)).unwrap();
    assert_eq!(restored.rest(), beacon.rest());
    let error = base_codec.open(&snapshots, &base_codec.inventory().unwrap(), Version(2)).unwrap_err();
    assert!(error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));
    let stale = ShardRecord::Place { places: vec![], shard: ShardId(1), epoch: 0, seat: None };
    assert_eq!(beacon.fold_shard_record(&stale, 3).unwrap_err().code,
        rtdb_fold_persisted::errors::PLACEMENT_INVALID);
    assert_eq!(beacon.index().cut().basis, Cut::new([1; 16], 2), "a refused frame leaves the head standing");
}

#[test]
fn the_placed_codec_refuses_the_retired_mixed_checkpoint_layout() {
    use rtdb_fold_persisted::{BaseHead, HeadExtension};
    use rtdb_history::Section;
    use rtdb_value::schema::SchemaId;

    let codec: &dyn HeadExtension = &PlacedHead;
    let inventory = codec.inventory().unwrap();
    let mut sections = codec.checkpoint(&DbHead::genesis([1; 16]), &inventory).unwrap().sections().to_vec();
    sections.push(Section::from_parts(
        "rtdb.fold.ShardPlacementSnapshot".into(), SchemaId([2; 32]), vec![0x08, 0x01],
    ));
    let snapshots = Entry::new(sections).unwrap();
    for codec in [codec, &BaseHead] {
        assert_eq!(codec.open(&snapshots, &codec.inventory().unwrap(), Version(0)).unwrap_err().code,
            rtdb_value::errors::BEHIND_SCHEMA);
    }
}

/// R79 §3.1, CR6: a raised history floor prunes the Mark fold's trail leaves below the leaf in force at the floor, keeping
/// every hash so the trail's root is unchanged; a database never placed holds no fold and is unchanged.
#[test]
fn a_raised_floor_prunes_the_mark_fold_trail_and_keeps_its_root() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_shard_proof::record::ShardRecord;

    let raise = |position, time| Framed::encode(&HistoryFloorRaised { position: Version(position), time }).unwrap().into_untyped();
    let never = DbHead::genesis([1; 16]);
    assert_eq!(never.fold_control(&raise(5, 50), 7).unwrap().shard_placement(), never.shard_placement(), "N = 1: no fold to prune");

    let place = |start: u32, epoch| ShardRecord::Place {
        places: vec![PlaceRange::Prefixes { start: start.to_be_bytes(), end: Some((start + 1).to_be_bytes()) }],
        shard: ShardId(1), epoch, seat: None,
    };
    let placed = never.fold_shard_record(&place(5, 1), 10).unwrap().fold_shard_record(&place(5, 2), 20).unwrap()
        .fold_shard_record(&place(6, 2), 30).unwrap();
    let before = placed.shard_placement();
    assert_eq!(before.mark_fold_state().trail().len(), 3);
    let pruned = placed.fold_control_with(&raise(25, 50), 31, &PlacedHead).unwrap();
    let after = pruned.shard_placement();
    assert_eq!(after.mark_fold_state().trail().keys().copied().collect::<Vec<_>>(), [1, 2], "the leaf in force at the floor stays");
    assert_eq!(after.trail_root(), before.trail_root(), "pruning drops leaves, never hashes");
}

#[test]
fn a_checked_placement_retires_cuts_before_the_marker_during_floor_publication() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_shard_proof::record::ShardRecord;

    let head = DbHead::genesis([1; 16]);
    let prepared = head.fold_shard_record(&ShardRecord::Prepare {
        shard: ShardId(1), database: uuid::Uuid::from_u128(2), capacity: 16,
    }, 1).unwrap();
    assert!(prepared.check_retained_version(Version(2)).is_ok());

    let checked = prepared.fold_shard_record(&ShardRecord::CutoverChecked { time: Timestamp(30) }, 3).unwrap();
    assert_eq!(checked.check_retained_version(Version(2)).unwrap_err().code, rtdb_fold_persisted::errors::CUT_RETIRED);
    assert!(checked.check_retained_version(Version(3)).is_ok());

    let raise = Framed::encode(&HistoryFloorRaised { position: Version(4), time: 30 }).unwrap().into_untyped();
    let checked = checked.fold_control_with(&raise, 5, &PlacedHead).unwrap();
    assert_eq!(checked.check_retained_version(Version(3)).unwrap_err().code, rtdb_fold_persisted::errors::CUT_RETIRED);
    assert!(checked.check_retained_version(Version(4)).is_ok());
}
