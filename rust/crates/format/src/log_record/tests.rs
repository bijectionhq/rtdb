use super::*;
use crate::table_keys::{ObjectId, ObjectKind};
use rtdb_value::coord::Cut as Basis;
use uuid::Uuid;

fn object(kind: ObjectKind) -> ObjectId {
    ObjectId {
        database: Uuid::from_u128(7),
        kind,
        epoch: u64::MAX,
        seq: 42,
        digest: [0xab; 32],
    }
}

#[test]
fn erase_acknowledgements_without_a_masking_mark_are_refused() {
    let mut previous = RECORD_HEADER.to_vec();
    previous.extend_from_slice(&[0xaa, 0x02, 0x02, 0x08, 0x09]);
    assert_eq!(Record::decode(&previous).unwrap_err().code.name, "rtdb.format/invalid-log-envelope");
}

#[test]
fn a_format_114_store_hold_record_is_refused() {
    let mut old = RECORD_HEADER.to_vec();
    old.extend_from_slice(&[0x8a, 0x01, 86, 0x08, 8, 0x12, 82, 0x0a, 24]);
    old.extend_from_slice(&Basis::new([1; 16], 12).to_bytes());
    old.extend_from_slice(&[0x12, 16]);
    old.extend_from_slice(&[2; 16]);
    old.extend_from_slice(&[0x1a, 32]);
    old.extend_from_slice(&[3; 32]);
    old.extend_from_slice(&[0x20, 50, 0x28, 1]);
    assert!(Record::decode(&old).is_err());
}

#[test]
fn the_old_restore_record_tag_is_refused() {
    let mut old = RECORD_HEADER.to_vec();
    old.extend_from_slice(&[0x9a, 0x02, 0]);
    assert!(Record::decode(&old).is_err());
    // Tag 41 predates previous_marker on Restored (moved to tag 55 at FORMAT 220).
    let mut tag_41 = RECORD_HEADER.to_vec();
    tag_41.extend_from_slice(&[0xca, 0x02, 0]);
    assert!(Record::decode(&tag_41).is_err());
}

#[test]
fn a_format_237_store_purge_record_is_refused() {
    let mut floor = Vec::new();
    prost::encoding::bytes::encode(1, &Basis::new([0xab; 16], 8).to_bytes().to_vec(), &mut floor);
    prost::encoding::uint64::encode(2, &7, &mut floor);
    let mut raw = RECORD_HEADER.to_vec();
    prost::encoding::bytes::encode(15, &floor, &mut raw);
    assert!(Record::decode(&raw).is_err(), "removed StorePurgeFloor tag 15 must be refused");
}

#[test]
fn a_flush_cut_carrying_a_format_88_seal_is_refused() {
    let mut cut = Vec::new();
    prost::encoding::uint64::encode(1, &7, &mut cut);
    prost::encoding::bytes::encode(2, &vec![12u8; 8 + 32 + 8 + 64], &mut cut);
    let mut format88 = RECORD_HEADER.to_vec();
    prost::encoding::bytes::encode(31, &cut, &mut format88);
    assert!(Record::decode(&format88).is_err(), "a seal without `previous_last` and `previous` cannot be checked against its batch");
}

#[test]
fn malformed_record_envelopes_are_refused() {
    let mut bytes = Record::Shard(shard::ShardRecord::Copy { v: 7, kind: shard::CopyKind::Void }).encode().unwrap();
    for end in 1..bytes.len() {
        assert!(Record::decode(&bytes[..end]).is_err());
    }
    bytes[RECORD_HEADER.len() - 1] += 1;
    assert!(Record::decode(&bytes).is_err());

    // Retired two-record timed-write tags 7 (Settle) and 8 (Refuse) are refused.
    for retired_tag in [7u32, 8u32] {
        let mut legacy = RECORD_HEADER.to_vec();
        let mut payload = Vec::new();
        prost::encoding::uint64::encode(1, &10, &mut payload);
        prost::encoding::bytes::encode(retired_tag, &payload, &mut legacy);
        assert!(Record::decode(&legacy).is_err());
    }

    let mut unknown = RECORD_HEADER.to_vec();
    unknown.extend_from_slice(&[0xc2, 0x01, 0]);
    assert!(Record::decode(&unknown).is_err());
    // A hold names its 16-byte ID.
    for tag in [0x92, 0x9a] {
        let mut short = RECORD_HEADER.to_vec();
        short.extend_from_slice(&[tag, 0x01, 3, 0x0a, 1, 7]);
        assert!(Record::decode(&short).is_err(), "{tag:#x}");
    }
    let mut missing_floor_basis = RECORD_HEADER.to_vec();
    missing_floor_basis.extend_from_slice(&[0x7a, 0]);
    assert!(Record::decode(&missing_floor_basis).is_err());
}

#[test]
fn prepare_requires_capacity_and_keeps_stream_bytes() {
    use prost::encoding::{bytes, uint32};
    use shard::{ShardId, ShardRecord};

    let database = Uuid::from_u128(17);
    let mut body = Vec::new();
    uint32::encode(1, &1, &mut body);
    bytes::encode(2, &database.as_bytes().to_vec(), &mut body);
    let envelope = |tag, body: &Vec<u8>| {
        let mut wire = RECORD_HEADER.to_vec();
        bytes::encode(tag, body, &mut wire);
        wire
    };
    assert_eq!(Record::decode(&envelope(49, &body)).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE);
    assert_eq!(Record::Shard(ShardRecord::Stream { shard: ShardId(1), database }).encode().unwrap(), envelope(50, &body));
    uint32::encode(3, &1, &mut body);
    assert_eq!(Record::decode(&envelope(49, &body)).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE);

    let prepared = Record::Shard(ShardRecord::Prepare { shard: ShardId(1), database, capacity: 8 });
    assert_eq!(Record::decode(&prepared.encode().unwrap()).unwrap(), prepared);
}

#[test]
fn a_beacon_has_no_body() {
    assert!(Record::Beacon.encode().unwrap().is_empty());
    assert_eq!(Record::decode(&[]).unwrap(), Record::Beacon);
}

#[test]
fn held_round_trips_in_the_shard_family_and_requires_a_later_terminal_slot() {
    use shard::{ShardId, ShardRecord};
    use rtdb_value::timestamp::Timestamp;

    let held = |v, terminal_at, terminal_time| ShardRecord::Held { hold: None,
        v, coordinator: ShardId(2), coordinator_epoch: 7, transaction: [4; 32], terminal_at, terminal_time,
    };
    let record = held(10, 12, Timestamp(0));
    let section = rtdb_value::schema::Framed::encode(&record).unwrap();
    assert_eq!(section.into_untyped().decode::<ShardRecord>().unwrap(), record);
    assert_eq!(Record::decode(&Record::Shard(record.clone()).encode().unwrap()).unwrap(), Record::Shard(record));
    for (v, terminal_at) in [(10, 11), (u64::MAX, u64::MAX)] {
        let invalid = held(v, terminal_at, Timestamp(0)).encode().unwrap();
        assert_eq!(ShardRecord::try_decode(&invalid).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE);
    }

    let record = held(10, 12, Timestamp(-1));
    assert_eq!(ShardRecord::try_decode(&record.encode().unwrap()).unwrap(), record);

    let held_bytes = |digest: Vec<u8>, terminal_time: Option<i64>| {
        let mut body = Vec::new();
        prost::encoding::uint64::encode(1, &10, &mut body);
        prost::encoding::bytes::encode(4, &digest, &mut body);
        prost::encoding::uint64::encode(5, &12, &mut body);
        if let Some(time) = terminal_time {
            prost::encoding::int64::encode(6, &time, &mut body);
        }
        let mut record = Vec::new();
        prost::encoding::bytes::encode(67, &body, &mut record);
        record
    };
    for bytes in [held_bytes(vec![4; 32], None), held_bytes(vec![4; 31], Some(0))] {
        assert_eq!(ShardRecord::try_decode(&bytes).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE);
    }
}

#[test]
fn r90_hold_spec_round_trips_in_the_holder_and_coordinator_streams() {
    use shard::{HoldSpec, HolderSlots, Share, ShareKind, ShardId, ShardRecord, XactOutcome};
    use rtdb_value::{coord::Version, timestamp::Timestamp};

    let spec = HoldSpec { name: "history".into(), cut: Version(2), time: Timestamp(0), selection: vec![1, 0, 3] };
    let coordinator = ShardId(1);
    let participant = ShardId(2);
    let records = [
        ShardRecord::Held {
            v: 10, coordinator, coordinator_epoch: 7, transaction: [4; 32],
            terminal_at: 12, terminal_time: Timestamp(22), hold: Some(spec.clone()),
        },
        ShardRecord::Xact {
            v: 10, coordinator, transaction: [4; 32], outcome: XactOutcome::Commit, scoped: None,
            writes: vec![
                Share { kind: ShareKind::Coordinator, shard: coordinator, payload: vec![], sections: vec![], hold: None },
                Share {
                    kind: ShareKind::Holder(HolderSlots { held_at: Version(9), terminal_at: Version(12) }),
                    shard: participant, payload: vec![], sections: vec![], hold: Some(spec),
                },
            ],
        },
    ];
    for record in records {
        let framed = rtdb_value::schema::Framed::encode(&record).unwrap();
        assert_eq!(framed.into_untyped().decode::<ShardRecord>().unwrap(), record);
    }

    let mut body = Vec::new();
    prost::encoding::uint64::encode(1, &10, &mut body);
    prost::encoding::bytes::encode(4, &vec![4u8; 32], &mut body);
    prost::encoding::uint64::encode(5, &12, &mut body);
    prost::encoding::int64::encode(6, &22, &mut body);
    prost::encoding::bytes::encode(7, &Vec::<u8>::new(), &mut body);
    let mut incomplete = Vec::new();
    prost::encoding::bytes::encode(67, &body, &mut incomplete);
    assert_eq!(ShardRecord::try_decode(&incomplete).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE);
}

#[test]
fn a_record_of_a_retired_tag_is_refused_without_a_kind() {
    for field in [1u32, 2, 3, 6, 9, 10, 11, 12, 13, 14, 20, 21, 22, 23, 25, 27, 30, 31, 36, 37, 38, 42, 52, 55] {
        let mut retired = RECORD_HEADER.to_vec();
        prost::encoding::encode_key(field, prost::encoding::WireType::LengthDelimited, &mut retired);
        retired.push(0);
        assert_eq!(Record::decode(&retired).unwrap_err().code.name, "rtdb.format/invalid-log-envelope", "field {field}");
    }
}

#[test]
fn key_parsing_accepts_only_canonical_paths() {
    let id = object(ObjectKind::File);
    let key = id.to_string();
    assert_eq!(key.parse::<ObjectId>().unwrap(), id);
    for key in [
        key.replace("/42/", "/042/"),
        key.replace("ab", "AB"),
        format!("{key}/suffix"),
        key.replace("/file/", "/other/"),
    ] {
        assert!(key.parse::<ObjectId>().is_err(), "{key}");
    }
}

fn shard_records() -> Vec<shard::ShardRecord> {
    use shard::{AdoptedTail, CopyKind, HolderSlots, LastGrant, MarkGrant, PlaceRange, ReservationEvent, Share, ShareKind, ShardId, ShardRecord, XactOutcome};
    use rtdb_value::coord::Version;
    vec![
        ShardRecord::Xact {
            v: 9, transaction: [1; 32], coordinator: ShardId::HOME, outcome: XactOutcome::Commit,
            writes: vec![
                Share { kind: ShareKind::Coordinator, hold: None, shard: ShardId::HOME, payload: vec![1, 2], sections: Vec::new() },
                Share {
                    kind: ShareKind::Holder(HolderSlots { held_at: Version(8), terminal_at: Version(12) }),
                    hold: None, shard: ShardId(2), payload: vec![3], sections: Vec::new(),
                },
            ],
            scoped: None,
        },
        ShardRecord::Copy { v: 9, kind: CopyKind::Xact { share: vec![3], sections: Vec::new() } },
        ShardRecord::Held { hold: None, v: 9, coordinator: ShardId::HOME, coordinator_epoch: 2, transaction: [1; 32], terminal_at: 12, terminal_time: rtdb_value::timestamp::Timestamp(22) },
        ShardRecord::Copy { v: 9, kind: CopyKind::Void },
        ShardRecord::Place {
            places: vec![PlaceRange::Home, PlaceRange::Prefixes { start: [0, 0, 0, 0], end: Some([0x80, 0, 0, 0]) },
                PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: None }],
            shard: ShardId(2), epoch: 4, seat: Some("node-b".to_owned()),
        },
        ShardRecord::Place { places: vec![PlaceRange::Home], shard: ShardId(2), epoch: 5, seat: None },
        ShardRecord::Adopted { place: 11, from: ShardId(2), root: Some([7; 32]), giver_cover: None, tail: AdoptedTail::Reference { first: 5, last: 10 } },
        ShardRecord::Prepare { shard: ShardId(3), database: Uuid::from_u128(12), capacity: 16 },
        ShardRecord::Stream { shard: ShardId(3), database: Uuid::from_u128(12) },
        ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 40, lease_v: u64::MAX, lease_t: 150, lease_r: 0, last_grant: LastGrant::Delta(vec![
            MarkGrant { shard: ShardId(1), version: 31, owed: None }, MarkGrant { shard: ShardId(2), version: 38, owed: Some(ShardId(3)) },
        ]), home_epoch: 2, fold: [9; 32] },
        ShardRecord::Mark { time_floor: None, tenure_from: Some(40), issued: Vec::new(), w: 41, lease_v: 100, lease_t: 150, lease_r: 12, last_grant: LastGrant::Full(vec![MarkGrant { shard: ShardId(0), version: 9, owed: None }]), home_epoch: 2, fold: [8; 32] },
        ShardRecord::Lease { lease_v: 120, lease_t: 180, lease_r: 19, issued: Vec::new(), home_epoch: 3, tenure_from: Some(101) },
        ShardRecord::Adoption { place: 11, shard: ShardId(2) },
        ShardRecord::ShardLossDeclared { shard: ShardId(2), lost: Uuid::from_u128(12), successor: Uuid::from_u128(13), c0: 40, batch: None },
        ShardRecord::ShardSuccession { shard: ShardId(2), database: Uuid::from_u128(13), epoch: 6, cut: 38 },
        ShardRecord::OwnerSegment { shard: ShardId(2), epoch: 6, segment: [5; 16], genesis_digest: [6; 32], base_lsn: 40 },
        ShardRecord::FenceIntent { shard: ShardId(2), epoch: 6, batch: None },
        ShardRecord::FenceIntent { shard: ShardId(2), epoch: 6, batch: Some(Uuid::from_u128(14)) },
        ShardRecord::ShardLossDeclared { shard: ShardId(2), lost: Uuid::from_u128(12), successor: Uuid::from_u128(13), c0: 40, batch: Some(Uuid::from_u128(14)) },
        ShardRecord::LossBatch { batch: Uuid::from_u128(14), owners: vec![shard::LossBatchOwner {
            shard: ShardId(2), epoch: 6, successor: Uuid::from_u128(13), keepers: vec![1, u128::MAX], statement: vec![0, 255],
        }] },
        ShardRecord::LossOwnerDecided { batch: Uuid::from_u128(14), shard: ShardId(2), outcome: shard::LossDecision::Sealed },
        ShardRecord::LossOwnerDecided { batch: Uuid::from_u128(14), shard: ShardId(3), outcome: shard::LossDecision::Refuted(shard::LossRefutation::Quorum) },
        ShardRecord::LossOwnerDecided { batch: Uuid::from_u128(14), shard: ShardId(4), outcome: shard::LossDecision::Refuted(shard::LossRefutation::EvidenceStale) },
        ShardRecord::CutoverChecked { time: rtdb_value::timestamp::Timestamp(0) },
        ShardRecord::ScanCovered { places: vec![PlaceRange::of_cells(1, 5)] },
        ShardRecord::Reservation { sequence: 7, event: ReservationEvent::Reserved {
            principal: [3; 32], requirement: rtdb_value::reservation::Requirement::clauses(&[[[4; 32]]], |set| set).unwrap(), lapse: 900, footprint: vec![1, 2, 3],
        } },
        ShardRecord::Reservation { sequence: 7, event: ReservationEvent::Ended },
        ShardRecord::Reservation { sequence: 8, event: ReservationEvent::Lapsed },
        ShardRecord::Reservation { sequence: 9, event: ReservationEvent::Redeemed {
            principal: [3; 32], requirement: rtdb_value::reservation::Requirement::clauses(&[[[4; 32]]], |set| set).unwrap(), lapse: 900, footprint: vec![1, 2, 3],
            predecessor: 12, attempt: [5; 32], lease_micros: 300,
        } },
    ]
}

/// SHARD-v2 §5.1, R56: a scoped `Xact`, a `ScopedGrant` (one of an erase the database issued, one of a member's derived erase)
fn anchor_key(byte: u8) -> rtdb_value::unit_digest::UnitAnchorKey {
    rtdb_value::unit_digest::UnitAnchorKey::of(&[byte; 8]).unwrap()
}

fn scoped_records() -> Vec<shard::ShardRecord> {
    use shard::{HolderSlots, ScopedErase, Share, ShareKind, ShardId, ShardRecord, XactOutcome};
    use rtdb_value::coord::Version;
    let issued = ScopedErase { units: vec![anchor_key(5), anchor_key(6)], plan: [8; 32], resolves: None };
    let derived = ScopedErase { units: vec![anchor_key(5)], plan: [9; 32], resolves: Some(([1; 16], 44)) };
    vec![
        ShardRecord::Xact {
            v: 12, transaction: [2; 32], coordinator: ShardId(1), outcome: XactOutcome::Commit,
            writes: vec![
                Share { kind: ShareKind::Coordinator, hold: None, shard: ShardId(1), payload: vec![4], sections: Vec::new() },
                Share {
                    kind: ShareKind::Holder(HolderSlots { held_at: Version(11), terminal_at: Version(14) }),
                    hold: None, shard: ShardId(3), payload: vec![], sections: Vec::new(),
                },
            ],
            scoped: Some(issued.clone()),
        },
        ShardRecord::ScopedGrant { v: 12, coordinator: ShardId(1), participants: vec![ShardId(1), ShardId(3)], scope: issued, marked: 4 },
        ShardRecord::ScopedGrant { v: 20, coordinator: ShardId::HOME, participants: vec![ShardId::HOME], scope: derived, marked: 0 },
    ]
}

#[test]
fn an_unscoped_xact_writes_no_byte_of_the_scope() {
    use shard::{ScopedErase, Share, ShareKind, ShardId, ShardRecord, XactOutcome};
    let xact = |scoped: Option<ScopedErase>| Record::Shard(ShardRecord::Xact {
        v: 9, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Commit,
        writes: vec![Share { kind: ShareKind::Coordinator, hold: None, shard: ShardId(1), payload: vec![1], sections: Vec::new() }], scoped,
    });
    let unscoped = xact(None).encode().unwrap();
    let scoped = xact(Some(ScopedErase { units: vec![anchor_key(5)], plan: [8; 32], resolves: None })).encode().unwrap();
    assert!(scoped.len() > unscoped.len(), "the scope is an additive field of the same record");
    assert_eq!(Record::decode(&unscoped).unwrap(), xact(None));
}

#[test]
fn a_scoped_grant_that_misnames_its_scope_or_participants_is_refused() {
    use shard::{ScopedErase, ShardId, ShardRecord};
    let grant = |participants: Vec<ShardId>, units: Vec<rtdb_value::unit_digest::UnitAnchorKey>, marked: u64| Record::Shard(ShardRecord::ScopedGrant {
        v: 12, coordinator: ShardId(1), participants, scope: ScopedErase { units, plan: [8; 32], resolves: None }, marked,
    }).encode().unwrap();
    assert!(Record::decode(&grant(vec![ShardId(1)], vec![anchor_key(5)], 4)).is_ok());
    assert!(Record::decode(&grant(vec![ShardId(2)], vec![anchor_key(5)], 4)).is_err(), "the coordinator is a participant");
    assert!(Record::decode(&grant(vec![ShardId(1), ShardId(1)], vec![anchor_key(5)], 4)).is_err(), "each participant once");
    assert!(Record::decode(&grant(vec![ShardId(1)], vec![anchor_key(5)], 12)).is_err(), "written above the mark home raised");
    assert!(Record::decode(&grant(vec![ShardId(1)], vec![], 4)).is_err(), "it names a unit");
    assert!(Record::decode(&grant(vec![ShardId(1)], vec![anchor_key(5), anchor_key(5)], 4)).is_err(), "each unit once");
}

#[test]
fn the_reserved_shard_record_kinds_round_trip_at_their_own_tags() {
    use shard::{AdoptedTail, CopyKind, Share, ShareKind, ShardId, ShardRecord, XactOutcome};
    let mut records = shard_records();
    records.push(ShardRecord::Xact {
        v: 9, transaction: [1; 32], coordinator: ShardId(2), outcome: XactOutcome::Refuse, scoped: None,
        writes: vec![Share { kind: ShareKind::Coordinator, hold: None, shard: ShardId(2), payload: vec![], sections: Vec::new() }],
    });
    records.push(ShardRecord::Copy { v: 9, kind: CopyKind::Refuse });
    records.push(ShardRecord::Adopted { place: 11, from: ShardId(2), root: None, giver_cover: None, tail: AdoptedTail::Copied(vec![vec![1], vec![]]) });
    records.extend(scoped_records());
    let fields = [52u32, 56, 67, 56, 47, 47, 48, 49, 50, 57, 57, 65, 58, 62, 63, 64, 68, 68, 62, 72, 73, 73, 73, 71, 66, 59, 59, 59, 59, 52, 56, 48, 52, 60, 60];
    assert_eq!(records.len(), fields.len());
    for (field, record) in fields.into_iter().zip(records) {
        let record = Record::Shard(record);
        let encoded = record.encode().unwrap();
        let mut key = Vec::new();
        prost::encoding::encode_key(field, prost::encoding::WireType::LengthDelimited, &mut key);
        assert_eq!(&encoded[RECORD_HEADER.len()..][..key.len()], &key[..], "{record:?}");
        assert_eq!(Record::decode(&encoded).unwrap(), record);
    }
}

/// SHARD-v2 R60 L8: an `Adopted` whose giver was lost before the receiver adopted carries the additive `Lost` tail, which round
/// trips at the `Adopted` tag, and the bytes of a copied tail are not changed by it.
#[test]
fn an_adopted_with_a_lost_tail_round_trips_and_a_copied_one_keeps_its_bytes() {
    use shard::{AdoptedTail, ShardId, ShardRecord};
    let lost = Record::Shard(ShardRecord::Adopted { place: 11, from: ShardId(2), root: None, giver_cover: None, tail: AdoptedTail::Lost });
    let encoded = lost.encode().unwrap();
    assert_eq!(Record::decode(&encoded).unwrap(), lost);
    let copied = Record::Shard(ShardRecord::Adopted { place: 11, from: ShardId(2), root: None, giver_cover: None, tail: AdoptedTail::Copied(vec![vec![1]]) });
    assert_ne!(copied.encode().unwrap(), encoded, "a lost tail is told apart from an empty copied one");
    let empty = Record::Shard(ShardRecord::Adopted { place: 11, from: ShardId(2), root: None, giver_cover: None, tail: AdoptedTail::Copied(Vec::new()) });
    assert_eq!(Record::decode(&empty.encode().unwrap()).unwrap(), empty, "an empty copied tail stays copied");
}

#[test]
fn a_cell_range_place_round_trips_at_the_place_tag_and_a_malformed_one_is_refused() {
    use shard::{PlaceRange, ShardId, ShardRecord};
    let place = |places| ShardRecord::Place { places, shard: ShardId(2), epoch: 4, seat: None };
    let record = place(vec![
        PlaceRange::Cells { start: [0, 0, 0, 7, 0x80, 0, 0, 0], end: Some([0, 0, 0, 8, 0, 0, 0, 0]) },
        PlaceRange::Cells { start: [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 5], end: None },
    ]);
    let encoded = Record::Shard(record.clone()).encode().unwrap();
    let mut key = Vec::new();
    prost::encoding::encode_key(47, prost::encoding::WireType::LengthDelimited, &mut key);
    assert_eq!(&encoded[RECORD_HEADER.len()..][..key.len()], &key[..]);
    assert_eq!(Record::decode(&encoded).unwrap(), Record::Shard(record));
    let refused = |record: ShardRecord| Record::decode(&Record::Shard(record).encode().unwrap()).unwrap_err().code.name;
    let code = "rtdb.format/invalid-log-envelope";
    assert_eq!(refused(place(vec![PlaceRange::Cells { start: [0, 0, 0, 7, 0, 0, 0, 9], end: Some([0, 0, 0, 7, 0, 0, 0, 9]) }])), code);
    assert_eq!(refused(place(vec![PlaceRange::Cells { start: [0, 0, 0, 7, 0, 0, 0, 9], end: Some([0, 0, 0, 7, 0, 0, 0, 1]) }])), code);
}

#[test]
fn malformed_shard_records_are_refused() {
    use shard::{AdoptedTail, LastGrant, MarkGrant, PlaceRange, ReservationEvent, ShardId, ShardRecord, XactOutcome};
    let refused = |record: ShardRecord| Record::decode(&Record::Shard(record).encode().unwrap()).unwrap_err().code.name;
    let code = "rtdb.format/invalid-log-envelope";
    assert_eq!(refused(ShardRecord::Place { places: vec![], shard: ShardId(1), epoch: 1, seat: None }), code);
    assert_eq!(refused(ShardRecord::Place {
        places: vec![PlaceRange::Prefixes { start: [2, 0, 0, 0], end: Some([1, 0, 0, 0]) }], shard: ShardId(1), epoch: 1, seat: None,
    }), code);
    assert_eq!(refused(ShardRecord::Adopted { place: 1, from: ShardId(1), root: None, giver_cover: None, tail: AdoptedTail::Reference { first: 2, last: 1 } }), code);
    assert_eq!(refused(ShardRecord::Reservation { sequence: 0, event: ReservationEvent::Ended }), code, "no turn has sequence 0");
    let mut reserved = Vec::new();
    prost::encoding::bytes::encode(1, &vec![0u8; 31], &mut reserved);
    prost::encoding::bytes::encode(2, &vec![0u8; 32], &mut reserved);
    let mut reservation = Vec::new();
    prost::encoding::uint64::encode(1, &1, &mut reservation);
    prost::encoding::bytes::encode(2, &reserved, &mut reservation);
    let mut bytes = RECORD_HEADER.to_vec();
    prost::encoding::bytes::encode(59, &reservation, &mut bytes);
    assert_eq!(Record::decode(&bytes).unwrap_err().code.name, code, "a principal of 31 bytes");
    let mut bare = Vec::new();
    prost::encoding::uint64::encode(1, &1, &mut bare);
    let mut bytes = RECORD_HEADER.to_vec();
    prost::encoding::bytes::encode(59, &bare, &mut bytes);
    assert_eq!(Record::decode(&bytes).unwrap_err().code.name, code, "a reservation that is none of a reserve, an end and a lapse");
    assert_eq!(refused(ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 5, lease_v: 9, lease_t: 0, lease_r: 0, last_grant: LastGrant::Delta(vec![
        MarkGrant { shard: ShardId(1), version: 6, owed: None },
    ]), home_epoch: 1, fold: [0; 32] }), code, "a Mark lists no grant above its w");

    // An unknown Xact outcome and a transaction not of 32 bytes.
    let mut xact = Vec::new();
    prost::encoding::uint64::encode(1, &1, &mut xact);
    prost::encoding::bytes::encode(2, &vec![0u8; 32], &mut xact);
    prost::encoding::uint32::encode(3, &4, &mut xact);
    let mut bytes = RECORD_HEADER.to_vec();
    prost::encoding::bytes::encode(52, &xact, &mut bytes);
    assert_eq!(Record::decode(&bytes).unwrap_err().code.name, code);
    let mut short = Vec::new();
    prost::encoding::bytes::encode(2, &vec![0u8; 31], &mut short);
    prost::encoding::uint32::encode(3, &1, &mut short);
    let mut bytes = RECORD_HEADER.to_vec();
    prost::encoding::bytes::encode(52, &short, &mut bytes);
    assert_eq!(Record::decode(&bytes).unwrap_err().code.name, code);
    // A copy that is none of an xact, a refuse and a void.
    let mut copy = Vec::new();
    prost::encoding::uint64::encode(1, &1, &mut copy);
    let mut bytes = RECORD_HEADER.to_vec();
    prost::encoding::bytes::encode(56, &copy, &mut bytes);
    assert_eq!(Record::decode(&bytes).unwrap_err().code.name, code);
    assert!(Record::decode(&Record::Shard(ShardRecord::Xact {
        v: 1, transaction: [0; 32], coordinator: ShardId::HOME, outcome: XactOutcome::Refuse, scoped: None,
        writes: vec![shard::Share { kind: shard::ShareKind::Coordinator, hold: None, shard: ShardId::HOME, payload: vec![], sections: vec![] }],
    }).encode().unwrap()).is_ok());
    // R87 X.37.1: an Xact without its coordinator's share is refused on encode, as on every decode.
    assert_eq!(Record::Shard(ShardRecord::Xact {
        v: 1, transaction: [0; 32], coordinator: ShardId::HOME, outcome: XactOutcome::Refuse, writes: vec![], scoped: None,
    }).encode().unwrap_err().code, crate::errors::LOG_CORRUPTED);
}

#[test]
fn xact_void_is_a_non_folding_placed_decision() {
    use shard::{Share, ShareKind, ShardId, ShardRecord, XactOutcome};
    let make = |payload, scoped| Record::Shard(ShardRecord::Xact {
        v: 8, transaction: [4; 32], coordinator: ShardId(1), outcome: XactOutcome::Void,
        writes: vec![Share { kind: ShareKind::Coordinator, hold: None, shard: ShardId(1), payload, sections: Vec::new() }],
        scoped,
    });
    let valid = make(Vec::new(), None);
    let opened = Record::decode(&valid.encode().unwrap()).unwrap();
    assert_eq!(opened, valid);
    let Record::Shard(record) = opened else { panic!("expected Xact Void") };
    assert_eq!(record.share_of(), None);
    for invalid in [
        make(vec![1], None),
        make(Vec::new(), Some(shard::ScopedErase {
            units: vec![rtdb_value::unit_digest::UnitAnchorKey::of(b"test-unit").unwrap()], plan: [5; 32], resolves: None,
        })),
    ] {
        assert_eq!(Record::decode(&invalid.encode().unwrap()).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE);
    }
}

#[test]
fn every_shard_record_is_refused_with_its_typed_code() {
    for record in shard_records() {
        let refusal = record.unsupported();
        assert_eq!(refusal.code.name, shard::SHARD_RECORD_UNSUPPORTED, "{record:?}");
        assert_eq!(refusal.category(), rtdb_value::error::AnomalyCategory::Unsupported, "{record:?}");
        assert!(refusal.message.as_deref().is_some_and(|message| message.contains(record.name())), "{refusal:?}");
    }
}

#[test]
fn a_records_scope_is_derived_from_its_kind() {
    use shard::{RecordScope::{Global, Stream}, ShardRecord};
    let cases = [
        (Record::Beacon, Stream),
    ];
    for (record, scope) in cases {
        assert_eq!(record.scope(), scope, "{record:?}");
    }
    for record in shard_records() {
        let scope = match &record {
            ShardRecord::Place { .. } | ShardRecord::FlushedPlace { .. } | ShardRecord::Prepare { .. } | ShardRecord::Stream { .. }
            | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. } | ShardRecord::Reservation { .. }
            | ShardRecord::ScopedGrant { .. } | ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. }
            | ShardRecord::OwnerSegment { .. } | ShardRecord::Lease { .. } | ShardRecord::FenceIntent { .. } | ShardRecord::ScanCovered { .. }
            | ShardRecord::CutoverChecked { .. } | ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. } => Global,
            ShardRecord::Xact { .. } | ShardRecord::Held { .. } | ShardRecord::Copy { .. } | ShardRecord::Adopted { .. } | ShardRecord::AdoptedRoots { .. } => Stream,
        };
        assert_eq!(Record::Shard(record.clone()).scope(), scope, "{record:?}");
    }
}


#[test]
fn a_flushed_place_and_its_adopted_bind_the_ordered_giver_roots() {
    use rtdb_value::{coord::{Lsn, Version}, object::{ObjectName, ObjectRef, ObjectSpace}};
    use shard::{FlushedGiver, PlaceRange, ShardId, ShardRecord};

    let cells = |start: u64, end: u64| PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) };
    let givers = [(1, 2, 4), (2, 4, 6)].into_iter().map(|(shard, start, end)| FlushedGiver {
        shard: ShardId(shard), places: vec![cells(start, end)],
        root: ObjectRef { name: ObjectName { space: ObjectSpace::from_bytes([shard as u8; 32]), seq: 4 }, digest: [3; 32] },
        frontier: Version(7), through: Lsn(4),
    }).collect::<Vec<_>>();
    for operation in [
        ShardRecord::FlushedPlace { places: vec![cells(2, 6)], shard: ShardId::HOME, epoch: 1, givers: givers.clone() },
        ShardRecord::AdoptedRoots { place: 8, givers: givers.clone() },
    ] {
        let record = Record::Shard(operation);
        assert_eq!(Record::decode(&record.encode().unwrap()).unwrap(), record);
    }
    let duplicate = Record::Shard(ShardRecord::AdoptedRoots { place: 8, givers: vec![givers[0].clone(); 2] });
    assert!(Record::decode(&duplicate.encode().unwrap()).is_err());
    let future = Record::Shard(ShardRecord::AdoptedRoots { place: 7, givers });
    assert!(Record::decode(&future.encode().unwrap()).is_err());
}

#[test]
fn an_adopted_merge_round_trips_the_optional_framed_register() {
    use super::shard::{AdoptedTail, ShardId};
    use rtdb_value::schema::{Framed, SchemaId};

    let cover = Framed::from_parts("rtdb.fold.EdepCoverStamp".into(), SchemaId([2; 32]), vec![1, 2]);
    let record = ShardRecord::Adopted {
        place: 11,
        from: ShardId(2),
        root: Some([7; 32]),
        tail: AdoptedTail::Copied(Vec::new()),
        giver_cover: Some(cover.clone()),
    };
    assert_eq!(ShardRecord::try_decode(&record.encode().unwrap()).unwrap(), record);
    let bogus = ShardRecord::Adopted {
        place: 11,
        from: ShardId(2),
        root: None,
        tail: AdoptedTail::Copied(Vec::new()),
        giver_cover: Some(cover),
    };
    assert!(bogus.encode().is_err());
}
