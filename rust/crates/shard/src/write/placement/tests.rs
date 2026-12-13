use super::*;
use rtdb_fold_persisted::history::{PLACEMENT_INVALID, PlaceOwner as Owner};
use rtdb_format::log_record::shard::PlaceRange;
use rtdb_value::{id::Place, timestamp::Timestamp};

fn at(prefix: u32) -> Place { Place::At(prefix.to_be_bytes()) }
fn owner(placement: &ShardPlacement, place: Place) -> Owner { placement.sole_owner(place).unwrap() }

fn mark(w: u64, lease_v: u64, last_grant: LastGrant) -> ShardRecord {
    ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w, lease_v, lease_t: 50, lease_r: 0, last_grant, home_epoch: 1, fold: [0; 32] }
}

trait SealedFold {
    fn fold_sealed(&self, record: &ShardRecord, at: u64) -> Result<Self> where Self: Sized;
}

impl SealedFold for ShardPlacement {
    /// Folds `record`, a Mark sealed with the fold this map computes for it (R79 §3.1), as home writes one.
    fn fold_sealed(&self, record: &ShardRecord, at: u64) -> Result<Self> { self.fold_record(&sealed(self, record, at), at) }
}

/// `record` with the fold digest `placement` computes for it at `at`, where it is a Mark.
fn sealed(placement: &ShardPlacement, record: &ShardRecord, at: u64) -> ShardRecord {
    match record {
        ShardRecord::Mark { w, lease_v, lease_t, lease_r, last_grant, issued, home_epoch, time_floor, .. } => ShardRecord::Mark {
            time_floor: *time_floor, tenure_from: None, w: *w, lease_v: *lease_v, lease_t: *lease_t, lease_r: *lease_r, last_grant: last_grant.clone(), issued: issued.clone(),
            home_epoch: *home_epoch,
            fold: placement.compose_mark_fold(*w, *lease_v, *lease_t, *lease_r, grant_listing(last_grant, &grant_bounds(last_grant)), &issued_bounds(issued), *home_epoch, at).unwrap(),
        },
        other => other.clone(),
    }
}

fn grant(shard: u32, version: u64) -> rtdb_format::log_record::shard::MarkGrant {
    rtdb_format::log_record::shard::MarkGrant { shard: ShardId(shard), version, owed: None }
}

#[test]
fn fence_intent_survives_the_control_checkpoint_and_bars_only_its_epoch() {
    let shard = ShardId(1);
    let database = uuid::Uuid::from_u128(2);
    let place = |epoch| ShardRecord::Place {
        places: vec![PlaceRange::of_cells(1, 5)], shard, epoch, seat: Some("writer".to_owned()),
    };
    let open = ShardPlacement::default()
        .fold_record(&ShardRecord::Prepare { shard, database, capacity: 16 }, 1).unwrap()
        .fold_record(&ShardRecord::Stream { shard, database }, 2).unwrap()
        .fold_record(&place(1), 3).unwrap()
        .fold_record(&ShardRecord::CutoverChecked { time: Timestamp(24) }, 4).unwrap();
    let intent = ShardRecord::FenceIntent { shard, epoch: 1, batch: None };
    assert_eq!(open.fold_record(&intent, 3).unwrap_err().code, rtdb_fold_persisted::errors::PLACEMENT_INVALID);

    let pending = fold_operation(&open, &intent, 4, true).unwrap();
    assert_eq!(fold_operation(&pending, &intent, 4, true).unwrap(), pending);
    let projected = open.clone().with_home_controls(&pending);
    let recovered = ShardPlacement::decode_placement(&projected.encode_placement().unwrap()).unwrap();
    assert_eq!(recovered.xact_cutover(), Some((Version(4), Timestamp(24))));
    assert_eq!(recovered.mark_fold_state(), open.mark_fold_state());
    assert!(recovered.has_fence_intent(shard, 1));
    assert!(!recovered.accepts_segment(shard, 1, Some("writer")));
    assert!(!recovered.has_fence_intent(shard, 2));
    let zombie = ShardRecord::OwnerSegment {
        shard, epoch: 1, segment: [5; 16], genesis_digest: [6; 32], base_lsn: 1,
    };
    assert_eq!(fold_operation(&recovered, &zombie, 4, true).unwrap(), recovered);

    let successor = recovered.fold_record(&place(2), 5).unwrap();
    assert!(!successor.has_fence_intent(shard, 1));
    assert!(successor.accepts_segment(shard, 2, Some("writer")));
}
#[test]
fn a_home_log_owner_fence_intent_round_trips_until_its_new_place() {
    let shard = ShardId(1);
    let place = |shard, epoch| ShardRecord::Place { shard, epoch, places: vec![PlaceRange::of_cells(1, 5)], seat: None };
    let open = ShardPlacement::default()
        .fold_record(&ShardRecord::Prepare { shard, database: uuid::Uuid::from_u128(2), capacity: 16 }, 1).unwrap()
        .fold_record(&place(shard, 1), 2).unwrap();
    assert!(open.stream_of(shard).is_none());
    let intent = ShardRecord::FenceIntent { shard, epoch: 1, batch: None };
    assert!(open.fold_control_frame(&ShardRecord::FenceIntent { shard: ShardId::HOME, epoch: 1, batch: None }, 2).is_err());
    let pending = fold_operation(&open, &intent, 2, true).unwrap();
    let recovered = ShardPlacement::decode_placement(&pending.encode_placement().unwrap()).unwrap();
    assert!(recovered.has_fence_intent(shard, 1));
    assert!(!recovered.fold_record(&place(shard, 2), 3).unwrap().has_fence_intent(shard, 1));
    let merged = open.fold_record(&place(ShardId::HOME, 0), 3).unwrap();
    assert!(fold_operation(&merged, &intent, 3, true).is_err());
    let merged = recovered.fold_record(&place(ShardId::HOME, 0), 3).unwrap();
    let reopened = ShardPlacement::decode_placement(&merged.encode_placement().unwrap()).unwrap();
    assert!(!reopened.has_fence_intent(shard, 1));
}
#[test]
fn the_placement_register_folds_the_frame_s_shard_record_and_round_trips_its_snapshot() {
    let empty = ShardPlacement::default();
    let place = ShardRecord::Place {
        places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 2, seat: None,
    };
    let placed = empty.fold_record(&place, 5).unwrap();
    assert_eq!(owner(&placed, at(0x4000_0000)), Owner { shard: ShardId(1), epoch: Some(2) });
    let staged = placed.fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(7), capacity: 16 }, 6).unwrap()
        .fold_record(&ShardRecord::Stream { shard: ShardId(1), database: uuid::Uuid::from_u128(7) }, 7).unwrap()
        .fold_sealed(&ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 8, lease_v: 9, lease_t: 10, lease_r: 0, last_grant: LastGrant::Delta(vec![]), home_epoch: 1, fold: [0; 32] }, 8).unwrap()
        .fold_record(&ShardRecord::Copy { v: 3, kind: rtdb_format::log_record::shard::CopyKind::Void }, 9).unwrap();
    assert_eq!(staged.stream_of(ShardId(1)).map(|stream| stream.since), Some(7));
    assert_eq!(ShardPlacement::decode_placement(&staged.encode_placement().unwrap()).unwrap(), staged);
    assert_eq!(ShardPlacement::decode_placement(&empty.encode_placement().unwrap()).unwrap(), empty);
    assert_eq!(placed.fold_record(&place, 5).unwrap_err().code.name, "rtdb/transaction-order", "a refused Place leaves the map");
}
#[test]
fn a_non_canonical_trail_is_refused_on_replay() {
    // An empty range is refused by the fold, as the replay of a record stream runs it.
    let record = ShardRecord::Place {
        places: vec![PlaceRange::Cells { start: (9u64 << 32).to_be_bytes(), end: Some((9u64 << 32).to_be_bytes()) }],
        shard: ShardId(1), epoch: 1, seat: None,
    };
    assert_eq!(ShardPlacement::default().fold_record(&record, 1).unwrap_err().code.name, PLACEMENT_INVALID);
}
/// R79 §3.1, CR6: a Mark's fold is recomputed by every replay; a forged or stale digest, and a zombie home's Mark under an
/// older home epoch, are refused `rtdb.shard/fold-mismatch`, and the trail, the merge fence and the tenure rows follow home's log.
#[test]
fn a_mark_whose_fold_is_not_the_replay_s_is_refused_and_the_fold_follows_home_s_log() {
    let place = |shard: u32, epoch: u64, start: u8| ShardRecord::Place {
        places: vec![PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([start + 1, 0, 0, 0]) }], shard: ShardId(shard), epoch, seat: None,
    };
    let placed = ShardPlacement::default().fold_record(&place(1, 1, 0x40), 5).unwrap();
    assert_eq!(placed.mark_fold_state().placed_from(), 5);
    assert_eq!(placed.mark_fold_state().trail_hashes().len(), 1, "the Place is a trail leaf");
    let marked = placed.fold_sealed(&mark(6, 0, LastGrant::Full(vec![grant(1, 6)])), 6).unwrap();
    let forged = ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 7, lease_v: 0, lease_t: 50, lease_r: 0, last_grant: LastGrant::Delta(vec![]), home_epoch: 1, fold: [1; 32] };
    assert_eq!(marked.fold_record(&forged, 7).unwrap_err().code, rtdb_fold_persisted::errors::FOLD_MISMATCH, "a forged fold");
    let stale = sealed(&placed, &mark(7, 0, LastGrant::Delta(vec![])), 7);
    assert_eq!(marked.fold_record(&stale, 7).unwrap_err().code, rtdb_fold_persisted::errors::FOLD_MISMATCH, "a fold composed over an older prefix");
    let resumed = marked.fold_sealed(&ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 8, lease_v: 0, lease_t: 50, lease_r: 0, last_grant: LastGrant::Delta(vec![]), home_epoch: 2, fold: [0; 32] }, 8).unwrap();
    assert_eq!(resumed.mark_fold_state().tenures().len(), 2, "a new home epoch opens a tenure row");
    let zombie = mark(9, 0, LastGrant::Delta(vec![]));
    assert_eq!(resumed.compose_mark_fold(9, 0, 50, 0, GrantBounds::Delta(&[]), &[], 1, 9).unwrap_err().code, rtdb_fold_persisted::errors::FOLD_MISMATCH);
    assert_eq!(resumed.fold_record(&zombie, 9).unwrap_err().code, rtdb_fold_persisted::errors::FOLD_MISMATCH, "a zombie home's Mark");
    assert_eq!(ShardPlacement::decode_placement(&resumed.encode_placement().unwrap()).unwrap(), resumed, "the fold state survives a root");
    let merged = resumed.fold_record(&ShardRecord::Place {
        places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x41, 0, 0, 0]) }], shard: ShardId::HOME, epoch: 0, seat: None,
    }, 12).unwrap();
    let giver = merged.owner_rows().into_iter().find(|row| row.shard == 1).unwrap();
    assert_eq!(giver.fenced_through, 11);
    assert_eq!(merged.mark_fold_state().trail_hashes().len(), 2);
}
