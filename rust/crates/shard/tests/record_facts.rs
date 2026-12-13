use rtdb_format::log_record::{ContinuingRecord, TransactionPayloadRef};
use rtdb_shard_proof::record::{PlacedRecord as Record, ShardRecord, XactOutcome};
use rtdb_history::{Entry as HistoryEntry, frame_header::{FrameCoordinates, FrameStream}};
use rtdb_log::segment_log::Entry;
use rtdb_shard_proof::PlacedRecordFacts;
use rtdb_tx::log_entry::{HoldFrame, SHARD_SHARE_INVALID, commits_beyond_erasure, gates_shard_grants, masking, share_transaction};
use rtdb_unit_store::crypt::lineage::hold_fence::{FrameClass, GatedFrame};
use rtdb_value::{coord::{Version, WriterEpoch}, schema::Schema, timestamp::Timestamp};

fn entry_of(record: Record) -> Entry<ContinuingRecord> {
    Entry { epoch: WriterEpoch(1), record: record.encode_opaque().unwrap(), witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() }
}

fn section_entry<T: Schema>(section: &T) -> Entry<ContinuingRecord> {
    Entry {
        epoch: WriterEpoch(1),
        record: ContinuingRecord::Beacon,
        witnessed: Vec::new(),
        fork: None,
        sections: HistoryEntry::new(vec![rtdb_value::schema::Framed::encode(section).unwrap().into_untyped()]).unwrap(),
        coordinates: FrameCoordinates::default(),
    }
}

#[test]
fn hold_gate_exempts_control_beacons_and_xact_obligations() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_shard_proof::record::CopyKind;
    let empty = HistoryEntry::default();
    let decision = |outcome| Record::Shard(ShardRecord::Xact {
        v: 10, transaction: [1; 32], coordinator: ShardId::HOME,
        outcome, writes: vec![rtdb_shard_proof::record::Share {
            kind: rtdb_shard_proof::record::ShareKind::Coordinator, hold: None, shard: ShardId::HOME, payload: vec![], sections: vec![],
        }], scoped: None,
    });
    let records = [
        Record::Beacon,
        Record::Shard(ShardRecord::Held { hold: None,
            v: 10, terminal_at: 12, coordinator: ShardId(1), coordinator_epoch: 1,
            transaction: [1; 32], terminal_time: Timestamp(12),
        }),
        Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Xact { share: vec![1], sections: Vec::new() } }),
        Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Void }),
        decision(XactOutcome::Refuse),
        decision(XactOutcome::Void),
    ];
    for record in records {
        let record = record.encode_opaque().unwrap();
        assert!(HoldFrame(FrameStream::Home, &record, &empty, &PlacedRecordFacts).gated().unwrap().is_none());
    }
    let control = Record::Shard(ShardRecord::FenceIntent { shard: ShardId(1), epoch: 1, batch: None }).encode_opaque().unwrap();
    assert!(HoldFrame(FrameStream::Control, &control, &empty, &PlacedRecordFacts).gated().unwrap().is_none());
    let commit = decision(XactOutcome::Commit).encode_opaque().unwrap();
    assert!(HoldFrame(FrameStream::Control, &commit, &empty, &PlacedRecordFacts).gated().unwrap().is_none());
    assert!(matches!(HoldFrame(FrameStream::Home, &commit, &empty, &PlacedRecordFacts).gated().unwrap(), Some(GatedFrame::Commit(_))));
}

#[test]
fn a_place_is_classified_unmasking_and_committing_beyond_erasure() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    let place = entry_of(Record::Shard(ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [1, 0, 0, 0], end: None }], shard: ShardId(1), epoch: 1, seat: None }));
    assert!(!masking(&place.record, &PlacedRecordFacts).unwrap());
    assert!(commits_beyond_erasure(&place, &PlacedRecordFacts).unwrap());
}

#[test]
fn an_adopted_tail_is_classified_unmasking_committing_beyond_erasure_and_gating_no_grant() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_shard_proof::record::AdoptedTail;
    let adopted = entry_of(Record::Shard(ShardRecord::Adopted { place: 4, from: ShardId(1), root: None, giver_edep: None, tail: AdoptedTail::Reference { first: 2, last: 3 } }));
    assert!(!masking(&adopted.record, &PlacedRecordFacts).unwrap());
    assert!(commits_beyond_erasure(&adopted, &PlacedRecordFacts).unwrap());
    assert!(!gates_shard_grants(&adopted, &PlacedRecordFacts).unwrap());
}

#[test]
fn only_the_visible_class_of_global_records_gates_a_shard_grant() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    let place = entry_of(Record::Shard(ShardRecord::Place { places: vec![PlaceRange::Home], shard: ShardId::HOME, epoch: 0, seat: None }));
    assert!(gates_shard_grants(&place, &PlacedRecordFacts).unwrap());
    assert!(gates_shard_grants(&section_entry(&rtdb_history::lineage::Restored {
        cap: 4, position: Version(3), at: rtdb_value::coord::Lsn(10), root: [1; 32], kept: None, scope_change: None,
        previous_marker: None,
    }), &PlacedRecordFacts).unwrap());
    assert!(gates_shard_grants(&section_entry(&rtdb_fold_persisted::sections::Punctured {
        issuer: rtdb_value::coord::DatabaseId([1; 16]), erase: Version(3),
    }), &PlacedRecordFacts).unwrap());
    assert!(gates_shard_grants(&section_entry(&rtdb_fold_persisted::sections::HistoryFloorRaised {
        position: Version(3), time: 30,
    }), &PlacedRecordFacts).unwrap(), "a history floor raise is visible-class: no shard is granted above it before it folded it (A13)");
    for retention in [
        section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }),
        entry_of(Record::Beacon),
        entry_of(Record::Shard(ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 9, lease_v: 9, lease_t: 1, lease_r: 0, last_grant: rtdb_shard_proof::record::LastGrant::Delta(Vec::new()), home_epoch: 0, fold: [0; 32] })),
        entry_of(Record::Shard(ShardRecord::Copy { v: 2, kind: rtdb_shard_proof::record::CopyKind::Void })),
    ] {
        assert!(!gates_shard_grants(&retention, &PlacedRecordFacts).unwrap());
    }
}

#[test]
fn the_cross_shard_records_fold_no_row_but_a_committed_share_and_gate_no_grant() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_shard_proof::record::{CopyKind, Share, XactOutcome};
    let refused = ShardRecord::Xact { v: 7, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Refuse, writes: vec![Share {
        kind: rtdb_shard_proof::record::ShareKind::Coordinator, hold: None, shard: ShardId(1), payload: vec![], sections: vec![],
    }], scoped: None };
    let refuse_copy = ShardRecord::Copy { v: 7, kind: CopyKind::Refuse };
    let void_copy = ShardRecord::Copy { v: 7, kind: CopyKind::Void };
    let empty = ShardRecord::Copy { v: 7, kind: CopyKind::Xact { share: Vec::new(), sections: Vec::new() } };
    for record in [refused, refuse_copy, void_copy, empty] {
        let entry = entry_of(Record::Shard(record));
        assert!(!masking(&entry.record, &PlacedRecordFacts).unwrap());
        assert!(!commits_beyond_erasure(&entry, &PlacedRecordFacts).unwrap());
        assert!(!gates_shard_grants(&entry, &PlacedRecordFacts).unwrap());
    }
    let invalid_share = b"not-a-resolved-tx".to_vec();
    assert_eq!(share_transaction(TransactionPayloadRef { payload: &invalid_share, sections: &[] }, &rtdb_shard_proof::PlacedRecordFacts).unwrap_err().code.name, SHARD_SHARE_INVALID);
    let copy = entry_of(Record::Shard(ShardRecord::Copy { v: 7, kind: CopyKind::Xact { share: invalid_share.clone(), sections: Vec::new() } }));
    assert_eq!(masking(&copy.record, &PlacedRecordFacts).unwrap_err().code.name, SHARD_SHARE_INVALID, "a share is one resolved transaction");
    assert_eq!(commits_beyond_erasure(&copy, &PlacedRecordFacts).unwrap_err().code.name, SHARD_SHARE_INVALID);
    let xact = entry_of(Record::Shard(ShardRecord::Xact {
        v: 7, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Commit, writes: vec![Share { kind: rtdb_shard_proof::record::ShareKind::Coordinator, hold: None, shard: ShardId(1), payload: invalid_share, sections: Vec::new() }],
        scoped: None,
    }));
    assert_eq!(masking(&xact.record, &PlacedRecordFacts).unwrap_err().code.name, SHARD_SHARE_INVALID, "an xact's shares are resolved transactions");
}

#[test]
fn stage_2_s_records_mask_nothing_and_commit_more_than_an_erase() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_shard_proof::record::ShardRecord;
    let database = uuid::Uuid::from_u128(1);
    for record in [
        ShardRecord::Prepare { shard: ShardId(1), database, capacity: 16 }, ShardRecord::Stream { shard: ShardId(1), database },
        ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 9, lease_v: 9, lease_t: 1, lease_r: 0, last_grant: rtdb_shard_proof::record::LastGrant::Delta(Vec::new()), home_epoch: 0, fold: [0; 32] },
    ] {
        let entry = entry_of(Record::Shard(record));
        assert!(!masking(&entry.record, &PlacedRecordFacts).unwrap());
        assert!(commits_beyond_erasure(&entry, &PlacedRecordFacts).unwrap());
    }
    let stream = entry_of(Record::Shard(ShardRecord::Stream { shard: ShardId(1), database }));
    assert!(gates_shard_grants(&stream, &PlacedRecordFacts).unwrap(), "a stream's move is placement, of the visible class (V6)");
}

#[test]
fn an_uninstalled_operation_has_no_record_facts() {
    use rtdb_format::log_record::{AlignedRecordFacts, Record as Operation, RecordProjection, record_projection};

    let operation = ShardRecord::Copy { v: 9, kind: rtdb_shard_proof::record::CopyKind::Void };
    let encoded = PlacedRecordFacts.encode(&operation).unwrap();
    assert!(matches!(encoded, Operation::Extension { .. }));
    let expected = rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED;
    let mut entry = entry_of(Record::Beacon);
    entry.record = ContinuingRecord::Extension(encoded);
    assert_eq!(record_projection(&entry.record, &AlignedRecordFacts).unwrap_err().code, expected);
    assert!(matches!(record_projection(&entry.record, &PlacedRecordFacts).unwrap(), RecordProjection::Copy(None)));
    assert!(!masking(&entry.record, &PlacedRecordFacts).unwrap());
    assert!(!commits_beyond_erasure(&entry, &PlacedRecordFacts).unwrap());
}

#[test]
fn the_coordinator_and_copy_project_the_same_carried_payload_and_sections() {
    use rtdb_format::log_record::{RecordProjection, record_projection, shard::ShardId};
    use rtdb_shard_proof::record::{CopyKind, HolderSlots, Share, ShareKind};
    use rtdb_value::schema::{Framed, SchemaId};

    let coordinator = ShardId(1);
    let owner = ShardId(2);
    let payload = vec![3; 8];
    let section = Framed::from_parts("fixture".to_owned(), SchemaId([2; 32]), vec![4, 5]);
    let decision = entry_of(Record::Shard(ShardRecord::Xact {
        v: 9, coordinator, outcome: XactOutcome::Commit, transaction: [6; 32], scoped: None,
        writes: vec![
            Share {
                shard: owner, kind: ShareKind::Holder(HolderSlots { held_at: Version(8), terminal_at: Version(11) }),
                hold: None, payload: vec![7], sections: Vec::new(),
            },
            Share {
                shard: coordinator, kind: ShareKind::Coordinator, hold: None,
                payload: payload.clone(), sections: vec![section.clone()],
            },
        ],
    }));
    let copy = entry_of(Record::Shard(ShardRecord::Copy {
        v: 9, kind: CopyKind::Xact { share: payload.clone(), sections: vec![section.clone()] },
    }));
    let decision = record_projection(&decision.record, &PlacedRecordFacts).unwrap();
    let copy = record_projection(&copy.record, &PlacedRecordFacts).unwrap();
    assert!(matches!(copy, RecordProjection::Copy(Some(_))));
    assert_eq!(decision.transactions().len(), 2);
    assert_eq!(decision.local_transaction(), copy.local_transaction());
    assert_eq!(copy.local_transaction(), Some(TransactionPayloadRef { payload: &payload, sections: &[section] }));
}
