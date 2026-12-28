use super::*;
use super::reservation::ReservationEvent;
use crate::table_keys::{ObjectId, ObjectKind};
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

fn reservation_records() -> [ReservationRecord; 4] {
    [
        ReservationRecord { sequence: 7, event: ReservationEvent::Reserved {
            principal: [3; 32], lapse: 900, footprint: vec![1, 2, 3],
        } },
        ReservationRecord { sequence: 7, event: ReservationEvent::Ended },
        ReservationRecord { sequence: 8, event: ReservationEvent::Lapsed },
        ReservationRecord { sequence: 9, event: ReservationEvent::Redeemed {
            principal: [3; 32], lapse: 900, footprint: vec![1, 2, 3],
            predecessor: 12, attempt: [5; 32], lease_micros: 300,
        } },
    ]
}

#[test]
fn dedicated_turn_records_round_trip_and_refuse_the_retired_outer_tag() {
    use prost::encoding::{bytes, uint64};
    use rtdb_storage_encoding::schema::{Framed, Schema};

    for record in reservation_records() {
        let section = Framed::encode(&record).unwrap();
        assert_eq!(section.family(), ReservationRecord::NAME);
        assert_eq!(section.decode::<ReservationRecord>().unwrap(), record);
    }

    let mut stock = Vec::new();
    bytes::encode(1, &vec![1; 32], &mut stock);
    bytes::encode(5, &vec![0], &mut stock);
    let mut redeemed = Vec::new();
    bytes::encode(1, &stock, &mut redeemed);
    for (tag, body) in [(2, stock), (5, redeemed)] {
        let mut event = Vec::new();
        uint64::encode(1, &1, &mut event);
        bytes::encode(tag, &body, &mut event);
        assert!(ReservationRecord::try_decode(&event).is_err());
        let mut legacy = Vec::new();
        bytes::encode(59, &event, &mut legacy);
        assert_eq!(Record::try_decode(&legacy).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE);
    }
}

fn field(tag: u32, body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    prost::encoding::bytes::encode(tag, &body.to_vec(), &mut bytes);
    bytes
}

#[test]
fn the_base_operation_preserves_the_whole_opaque_field() {
    for tag in (0..100).filter(|tag| operation::is_placed(u64::from(*tag))) {
        let bytes = field(tag, &[0xff, 0x00, 0x80]);
        let extension = Record::try_decode(&bytes).unwrap();
        assert_eq!(extension, Record::Extension { tag, bytes: bytes.clone() });
        assert_eq!(Schema::encode(&extension).unwrap(), bytes);
        assert_eq!(AlignedRecordFacts.project_extension(&extension).unwrap_err().code, crate::errors::RECORD_EXTENSION_UNSUPPORTED);
    }
}

#[test]
fn the_base_operation_checks_only_canonical_outer_framing() {
    use prost::encoding::{WireType, encode_key};

    let live = field(49, &[]);
    let mut noncanonical_length = live[..live.len() - 1].to_vec();
    noncanonical_length.extend([0x80, 0]);
    let mut varint = Vec::new();
    encode_key(49, WireType::Varint, &mut varint);
    varint.push(0);
    let mut duplicate = live.clone();
    duplicate.extend(&live);
    for bytes in [
        Vec::new(), live[..live.len()-1].to_vec(), noncanonical_length, varint, duplicate,
        field(59, &[]), field(61, &[]), field(69, &[]), field(70, &[]), field(74, &[]),
    ] {
        assert_eq!(Record::try_decode(&bytes).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE, "{bytes:02x?}");
    }
    let mismatched = Record::Extension { tag: 50, bytes: live };
    assert_eq!(Schema::encode(&mismatched).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE);
}

#[test]
fn the_retired_c9_fields_are_refused_alongside_live_record_kinds() {
    for tag in [69, 70] {
        let retired = field(tag, &[]);
        let live = field(49, &[]);
        for payload in [&retired, &[retired.as_slice(), &live].concat(), &[live.as_slice(), &retired].concat()] {
            assert_eq!(Record::try_decode(payload).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE);
        }
    }
}

#[test]
fn dedicated_turn_edit_payloads_keep_the_p11_bytes() {
    let stock = [
        &[0x0a, 32][..], &[3; 32], &[0x18, 0x88, 0x0e, 0x22, 3, 1, 2, 3],
    ].concat();
    let expected = [
        [&[0x08, 7, 0x12, 42][..], &stock].concat(),
        vec![0x08, 7, 0x1a, 0],
        vec![0x08, 8, 0x22, 0],
        [
            &[0x08, 9, 0x2a, 83, 0x0a, 42][..], &stock, &[0x10, 12, 0x1a, 32],
            &[5; 32], &[0x20, 0xac, 0x02],
        ].concat(),
    ];
    for (record, bytes) in reservation_records().into_iter().zip(expected) {
        assert_eq!(Schema::encode(&record).unwrap(), bytes);
        assert_eq!(ReservationRecord::try_decode(&bytes).unwrap(), record);
    }
}

#[test]
fn a_turn_that_no_replay_takes_is_not_written() {
    let [reserved, _, _, mut redeemed] = reservation_records();
    let unnumbered = ReservationRecord { sequence: 0, ..reserved };
    let ReservationEvent::Redeemed { lease_micros, .. } = &mut redeemed.event else { panic!("expected a redemption") };
    *lease_micros = 0;
    for refused in [unnumbered, redeemed] {
        assert_eq!(Schema::encode(&refused).unwrap_err().code, crate::errors::INVALID_LOG_ENVELOPE);
    }
}
