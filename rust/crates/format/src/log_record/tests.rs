use super::*;
use {rtdb_value::{timestamp::Timestamp, position::Pos}, rtdb_budget::kernel::{DatabaseId, ObjectRef}};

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
fn record_kinds_round_trip_with_fixed_tags() {
    let manifest = object(ObjectKind::Manifest);
    let pin = Pin {
        id: Uuid::from_u128(42),
        manifest,
        until: Some(0),
    };
    let records = [
        Record::Tx {
            payload: vec![2, 4, 8],
            objects: vec![object(ObjectKind::File)],
        },
        Record::Pin(pin.clone()),
        Record::Unpin { id: pin.id },
        Record::Settle { tx: rtdb_value::position::Version(1) },
        Record::Refuse { tx: rtdb_value::position::Version(u64::MAX) },
        Record::Commissioned,
        Record::Created { database: Uuid::from_u128(12), history: Uuid::from_u128(13), writer_epoch: 2 },
        Record::StorePurgeFloor {
            since: Basis::new([0xab; 16], u64::MAX),
            keep_from: rtdb_value::position::Version(u64::MAX - 1),
        },
        Record::StorePurgeReclaim {
            since: Basis::new([0xab; 16], u64::MAX),
            keep_from: rtdb_value::position::Version(u64::MAX - 1),
            clock: StorePurgeClock { census_micros: 7, lower_bound_micros: 8 },
        },
        Record::publish(&publication(), files()).unwrap(),
        Record::RootPublish(root_publish()),
        Record::Removed { names: vec![name(1), name(2)] },
        Record::Fork { child: Uuid::from_u128(7), at: Lsn(u64::MAX), root: [7; 32] },
        Record::Forked { parent: Uuid::from_u128(8), at: Lsn(1), root: [8; 32], cap: None, filter: None },
        Record::Forked { parent: Uuid::from_u128(8), at: Lsn(4), root: [8; 32], cap: Some(150),
            filter: Some(ForkFilter::prefix(&[])) },
        Record::Forked { parent: Uuid::from_u128(8), at: Lsn(4), root: [8; 32], cap: Some(150),
            filter: Some(ForkFilter::new(vec![
                rtdb_value::lineage::ForkKeyRange::new(vec![0x10], Some(vec![0x20])).unwrap(),
                rtdb_value::lineage::ForkKeyRange::new(vec![0xff], None).unwrap(),
            ]).unwrap()) },
        Record::ForkMaterialized { at: Version(4) },
        Record::ForkReleased { child: Uuid::from_u128(7) },
        Record::FormatFloor { version: 2 },
        Record::HistoryWindow { micros: 35 * 24 * 60 * 60 * 1_000_000 },
        Record::CensusRegister {
            previous: 1, declaration: crate::census::CensusRegister::with_counters(2, vec![
                crate::census::CensusGroup { name: "rows".into(), prefix: b"d/".to_vec() },
            ], vec![crate::census::CensusCounter {
                name: "balance".into(), table: rtdb_value::id::TableRef::new("public", "balances"),
                key: b"one".to_vec(), field: crate::census::COUNTER_FIELD.into(),
            }]).unwrap(),
            census: vec![PersistedCensus { shard: crate::log_record::shard::ShardId::HOME, digest: [13; 32] }],
        },
        Record::FlushCut { through_tx: rtdb_value::position::Version(u64::MAX), seal: [12; BATCH_SEAL_BYTES] },
        Record::Beacon,
        Record::HistoryPin { name: "nightly".into(), time: 150, expires: 300, after: None, original_at: None },
        Record::HistoryPin { name: "feed".into(), time: 150, expires: 300, after: Some(Version(7)), original_at: None },
        Record::HistoryPin { name: "feed".into(), time: 150, expires: 350, after: Some(Version(7)), original_at: Some(Version(8)) },
        Record::HistoryPinReleased { name: "nightly".into() },
        Record::Restored {
            cap: 150, position: Version(3), at: Lsn(9), root: [9; 32], kept: None, scope_change: None,
            previous_marker: None,
            census: vec![PersistedCensus { shard: crate::log_record::shard::ShardId::HOME, digest: [14; 32] }],
        },
        Record::Restored {
            cap: 150, position: Version(3), at: Lsn(9), root: [9; 32],
            kept: Some(KeptFork { child: Uuid::from_u128(10), name: "orders-before".into() }), scope_change: None,
            previous_marker: Some(Version(6)),
            census: vec![PersistedCensus { shard: crate::log_record::shard::ShardId::HOME, digest: [15; 32] }],
        },
        Record::EraseRecorded { at: Version(u64::MAX), ledger_at: u64::MAX - 1, masked_through: u64::MAX },
        Record::SketchesDropped { tables: vec![DroppedSketches { oid: 3, through: 150 }, DroppedSketches { oid: 9, through: i64::MAX }] },
        Record::Punctured { issuer: Uuid::from_u128(11), erase: Version(4) },
    ];
    // Fields 2, 3, 6, 9, 10, 11, 12, 13, 17, 18, 19, 20, 25, 27, 35, 40 and 41 stay unused.
    let fields = [1u32, 4, 5, 7, 8, 14, 52, 15, 16, 21, 22, 23, 24, 42, 42, 42, 32, 29, 26, 28, 53, 31, 36, 33, 33, 33, 34, 55, 55, 37, 38, 39];
    assert_eq!(records.len(), fields.len());
    for (field, record) in fields.into_iter().zip(records) {
        let encoded = record.encode().unwrap();
        let tag = (field << 3) | 2;
        let key: &[u8] = if tag >= 128 { &[(tag as u8) | 0x80, (tag >> 7) as u8] } else { &[tag as u8] };
        assert_eq!(&encoded[RECORD_HEADER.len()..][..key.len()], key, "{record:?}");
        assert_eq!(Record::decode(&encoded).unwrap(), record);
    }
}

#[test]
fn erase_acknowledgements_without_a_masking_mark_are_refused() {
    let mut previous = RECORD_HEADER.to_vec();
    previous.extend_from_slice(&[0xaa, 0x02, 0x02, 0x08, 0x09]);
    assert_eq!(Record::decode(&previous).unwrap_err().code, "rtdb.format/invalid-log-envelope");
    assert_eq!(crate::require_format(144).unwrap_err().code, crate::FORMAT_BELOW_FLOOR);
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
fn an_older_forked_record_without_filter_evidence_is_refused() {
    let birth = Record::Forked { parent: Uuid::from_u128(8), at: Lsn(4), root: [8; 32], cap: Some(150), filter: None };
    let mut previous = birth.encode().unwrap();
    previous[RECORD_HEADER.len()..][..2].copy_from_slice(&[0xca, 0x01]);
    assert_eq!(Record::decode(&previous).unwrap_err().code, "rtdb.format/invalid-log-envelope");
    assert_eq!(crate::require_format(119).unwrap_err().code, crate::FORMAT_BELOW_FLOOR);
}

#[test]
fn fork_filter_refuses_retired_single_selection_tags_and_invalid_range_sets() {
    let forked_with_filter = |filter_wire: &[u8]| {
        let mut body = Vec::new();
        body.extend_from_slice(&[0x0a, 16]);
        body.extend_from_slice(Uuid::from_u128(8).as_bytes());
        body.extend_from_slice(&[0x10, 4]);
        body.extend_from_slice(&[0x1a, 32]);
        body.extend_from_slice(&[8; 32]);
        body.push(0x2a);
        body.push(u8::try_from(filter_wire.len()).unwrap());
        body.extend_from_slice(filter_wire);
        let mut encoded = RECORD_HEADER.to_vec();
        encoded.extend_from_slice(&[0xd2, 0x02, u8::try_from(body.len()).unwrap()]);
        encoded.extend_from_slice(&body);
        encoded
    };

    let retired_prefix = [0x0a, 1, b'a'];
    let retired_range = [0x12, 6, 0x0a, 1, b'a', 0x12, 1, b'b'];
    let adjacent_ranges = [
        0x1a, 6, 0x0a, 1, b'a', 0x12, 1, b'b',
        0x1a, 6, 0x0a, 1, b'b', 0x12, 1, b'c',
    ];
    for rejected in [&retired_prefix[..], &retired_range[..], &adjacent_ranges[..]] {
        assert_eq!(Record::decode(&forked_with_filter(rejected)).unwrap_err().code, "rtdb.format/invalid-log-envelope");
    }
    let valid_union = [
        0x1a, 6, 0x0a, 1, b'a', 0x12, 1, b'b',
        0x1a, 6, 0x0a, 1, b'c', 0x12, 1, b'd',
    ];
    assert_eq!(
        Record::decode(&forked_with_filter(&valid_union)).unwrap(),
        Record::Forked {
            parent: Uuid::from_u128(8),
            at: Lsn(4),
            root: [8; 32],
            cap: None,
            filter: Some(ForkFilter::new(vec![
                rtdb_value::lineage::ForkKeyRange::new(b"a".to_vec(), Some(b"b".to_vec())).unwrap(),
                rtdb_value::lineage::ForkKeyRange::new(b"c".to_vec(), Some(b"d".to_vec())).unwrap(),
            ]).unwrap()),
        },
    );
    assert_eq!(crate::require_format(200).unwrap_err().code, crate::FORMAT_BELOW_FLOOR);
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
fn a_restore_record_carries_the_scopes_retry_and_surviving_receipt() {
    use crate::log_record::restore::{RestoreCutProof, RestoredCutSeal};

    let record = Record::Restored {
        cap: 150, position: Version(3), at: Lsn(9), root: [9; 32], kept: None,
        scope_change: Some(RestoreScopeChange {
            database: [1; 16], retry_digest: [2; 32], predecessor_epoch: 6, successor_epoch: 8,
            pool: "pool".into(), cell: "cell".into(), cut_time_micros: Some(150), kept_database: Some([7; 16]),
            proof: Some(RestoreCutProof::Exact(RestoredCutSeal { frame_digest: [3; 32], sealed: vec![4, 5] })),
        }),
        previous_marker: Some(Version(5)),
        census: vec![PersistedCensus { shard: crate::log_record::shard::ShardId::HOME, digest: [6; 32] }],
    };
    let mut encoded = record.encode().unwrap();
    assert_eq!(Record::decode(&encoded).unwrap(), record);
    encoded[RECORD_HEADER.len() - 1] = 1;
    assert_eq!(Record::decode(&encoded).unwrap_err().code, "rtdb.format/invalid-log-envelope");

    let zero_prev = Record::Restored {
        cap: 150, position: Version(3), at: Lsn(9), root: [9; 32], kept: None, scope_change: None,
        previous_marker: Some(Version(0)),
        census: vec![PersistedCensus { shard: crate::log_record::shard::ShardId::HOME, digest: [6; 32] }],
    };
    assert_eq!(zero_prev.encode().unwrap_err().code, "rtdb.format/invalid-log-envelope");
}

#[test]
fn restored_and_census_register_records_refuse_missing_persisted_census() {
    let restore = Record::Restored {
        cap: 150, position: Version(3), at: Lsn(9), root: [9; 32], kept: None, scope_change: None,
        previous_marker: None, census: Vec::new(),
    };
    assert_eq!(restore.encode().unwrap_err().code, "rtdb.format/invalid-log-envelope");
    let edit = Record::CensusRegister {
        previous: 1, declaration: crate::census::CensusRegister::new(2, Vec::new()).unwrap(), census: Vec::new(),
    };
    assert_eq!(edit.encode().unwrap_err().code, "rtdb.format/invalid-log-envelope");

    // Wire bytes for Restored (field 55: 0xba 0x03) and CensusRegister (field 53: 0xaa 0x03) without persisted census.
    let mut old_restore = RECORD_HEADER.to_vec();
    old_restore.extend_from_slice(&[0xba, 0x03, 36, 0x10, 3, 0x22, 32]);
    old_restore.extend_from_slice(&[9; 32]);
    assert_eq!(Record::decode(&old_restore).unwrap_err().code, "rtdb.format/invalid-log-envelope");

    let mut old_edit = RECORD_HEADER.to_vec();
    old_edit.extend_from_slice(&[0xaa, 0x03, 4, 0x08, 1, 0x10, 2]);
    assert_eq!(Record::decode(&old_edit).unwrap_err().code, "rtdb.format/invalid-log-envelope");
}

#[test]
fn a_publish_adding_a_derived_file_with_no_planned_mark_is_refused() {
    use crate::log::proto::{ArtefactRecord, publication};
    let derived = publication::DerivedFile {
        object: Some(publication::PhysicalObject { sealed: None, name: Some(name(40).into()), sha256: Some(vec![9; 32]), length: Some(16), version: None }),
        metadata: Some(ArtefactRecord { kind: Some("entity-history".into()), ..Default::default() }),
        planned: None,
    };
    let unplanned = crate::derived_publication(1, Pos(6), vec![(name(7), vec![derived])]).unwrap();
    assert!(Record::Publish(unplanned.clone()).encode().is_err(), "a writer never appends a derived file with no mark");

    let mut format87 = RECORD_HEADER.to_vec();
    prost::encoding::message::encode(21, &crate::log::proto::Publication::from(&unplanned), &mut format87);
    assert!(Record::decode(&format87).is_err(), "an erase could not tell such a file from one built after it");

    let planned = Record::Publish(unplanned.planned_under(&[([3; 16], Some(5)), ([4; 16], None)]).unwrap());
    assert_eq!(Record::decode(&planned.encode().unwrap()).unwrap(), planned);
    let Record::Publish(record) = planned else { unreachable!() };
    let (_, file) = &record.derivations()[0].artefacts()[0];
    assert!(!file.planned_before([3; 16], 5) && file.planned_before([3; 16], 6), "planned at entry 5, before entry 6");
    assert!(file.planned_before([4; 16], 0), "planned before any entry of a ledger it saw empty");
    assert!(file.planned_before([5; 16], 0), "planned before any entry of a ledger it did not read");
}

fn name(seq: u64) -> kernel::ObjectName {
    kernel::ObjectName { database_id: DatabaseId([9; 32]), seq }
}

fn publication() -> kernel::Publication {
    kernel::Publication {
        table_oid: 1,
        base: rtdb_value::position::Lsn(3),
        inputs: vec![],
        tail: Some((Pos(3), Pos(8))),
        outputs: vec![ObjectRef { name: name(4), digest: [5; 32] }],
        drop_markers_below: None,
        absorbs_erase: Some(Pos(2)), horizon: None,
    }
}

fn files() -> Vec<crate::log::proto::publication::File> {
    use crate::log::proto::publication;
    vec![publication::File {
        data: Some(publication::PhysicalObject { sealed: None, name: Some(name(4).into()), sha256: Some(vec![5; 32]), length: Some(16), version: None }),
        trie_key: Some(rtdb_columnar::object_keys::TrieKey::l0(rtdb_value::position::Pos(8)).unwrap().to_string()),
        ..Default::default()
    }]
}

fn root_publish() -> kernel::RootPublish {
    kernel::RootPublish {
        frontier: rtdb_value::position::Version(8),
        through: rtdb_value::position::Lsn(8),
        root: [1; 32],
        codec: 2,
        chain: [3; 32],
        fold: [4; 32],
        t_through: Timestamp(-5),
        reader_lease_floor: rtdb_value::timestamp::Timestamp::MIN,
        writer_history_floor: 0,
    }
}

#[test]
fn store_purge_census_requires_ordered_clock_coverage() {
    let since = Basis::new([0xab; 16], 8);
    let record = |census_micros, lower_bound_micros| Record::StorePurgeReclaim {
        since, keep_from: rtdb_value::position::Version(7), clock: StorePurgeClock { census_micros, lower_bound_micros },
    };
    assert!(record(7, 6).encode().is_err());
    assert!(record(-1, 6).encode().is_err());
    let before_first_sample = record(0, -1);
    assert_eq!(Record::decode(&before_first_sample.encode().unwrap()).unwrap(), before_first_sample);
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
    let mut bytes = Record::Settle { tx: rtdb_value::position::Version(10) }.encode().unwrap();
    for end in 0..bytes.len() {
        assert!(Record::decode(&bytes[..end]).is_err());
    }
    bytes[RECORD_HEADER.len() - 1] += 1;
    assert!(Record::decode(&bytes).is_err());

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
    assert!(Record::Pin(Pin { id: Uuid::from_u128(1), manifest: object(ObjectKind::File), until: None }).encode().is_err());
    let mut reversed_tail = publication();
    reversed_tail.tail = Some((Pos(8), Pos(3)));
    assert!(Record::publish(&reversed_tail, files()).is_err());
}

#[test]
fn a_record_of_a_retired_tag_is_refused_without_a_kind() {
    for field in [2u32, 3, 6, 9, 10, 11, 12, 13, 20, 27, 30] {
        let mut retired = RECORD_HEADER.to_vec();
        prost::encoding::encode_key(field, prost::encoding::WireType::LengthDelimited, &mut retired);
        retired.push(0);
        assert_eq!(Record::decode(&retired).unwrap_err().code, "rtdb.format/invalid-log-envelope", "field {field}");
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
    use shard::{AdoptedTail, Hold, HoldKey, HoldRange, PlaceRange, Share, ShardId, ShardOutcome, ShardRecord};
    vec![
        ShardRecord::Slot {
            slot: 9, transaction: [1; 32], coordinator: ShardId(2), coordinator_epoch: 3,
            hold: Hold {
                keys: vec![HoldKey { table_oid: 4, iid: [5; 16] }],
                ranges: vec![HoldRange { table_oid: 4, start: [0; 16], end: Some([6; 16]) }, HoldRange { table_oid: 7, start: [8; 16], end: None }],
            },
        },
        ShardRecord::Settle {
            slot: 9, transaction: [1; 32], outcome: ShardOutcome::Committed,
            shares: vec![Share { shard: ShardId::HOME, payload: vec![1, 2] }, Share { shard: ShardId(2), payload: vec![3] }],
        },
        ShardRecord::Apply { slot: 9, share: vec![3] },
        ShardRecord::Void { slot: 9 },
        ShardRecord::Place {
            places: vec![PlaceRange::Home, PlaceRange::Prefixes { start: [0, 0, 0, 0], end: Some([0x80, 0, 0, 0]) },
                PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: None }],
            shard: ShardId(2), epoch: 4,
        },
        ShardRecord::Adopted { place: 11, from: ShardId(2), root: Some([7; 32]), tail: AdoptedTail::Reference { first: 5, last: 10 } },
        ShardRecord::Prepare { shard: ShardId(3), database: Uuid::from_u128(12) },
        ShardRecord::Stream { shard: ShardId(3), database: Uuid::from_u128(12) },
        ShardRecord::VersionLease { through_version: u64::MAX, through_micros: 150 },
    ]
}

#[test]
fn the_reserved_shard_record_kinds_round_trip_at_their_own_tags() {
    use shard::{AdoptedTail, ShardId, ShardOutcome, ShardRecord};
    let mut records = shard_records();
    records.push(ShardRecord::Settle { slot: 9, transaction: [1; 32], outcome: ShardOutcome::Refused, shares: vec![] });
    records.push(ShardRecord::Adopted { place: 11, from: ShardId(2), root: None, tail: AdoptedTail::Copied(vec![vec![1], vec![]]) });
    let fields = [43u32, 44, 45, 46, 47, 48, 49, 50, 51, 44, 48];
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

#[test]
fn malformed_shard_records_are_refused() {
    use shard::{AdoptedTail, Hold, HoldRange, PlaceRange, ShardId, ShardOutcome, ShardRecord};
    let refused = |record: ShardRecord| Record::decode(&Record::Shard(record).encode().unwrap()).unwrap_err().code;
    let code = "rtdb.format/invalid-log-envelope";
    assert_eq!(refused(ShardRecord::Place { places: vec![], shard: ShardId(1), epoch: 1 }), code);
    assert_eq!(refused(ShardRecord::Place {
        places: vec![PlaceRange::Prefixes { start: [2, 0, 0, 0], end: Some([1, 0, 0, 0]) }], shard: ShardId(1), epoch: 1,
    }), code);
    assert_eq!(refused(ShardRecord::Slot {
        slot: 1, transaction: [0; 32], coordinator: ShardId::HOME, coordinator_epoch: 1,
        hold: Hold { keys: vec![], ranges: vec![HoldRange { table_oid: 1, start: [1; 16], end: Some([1; 16]) }] },
    }), code);
    assert_eq!(refused(ShardRecord::Adopted { place: 1, from: ShardId(1), root: None, tail: AdoptedTail::Reference { first: 2, last: 1 } }), code);

    // A settle's outcome other than committed (1) or refused (2), and a transaction not of 32 bytes.
    let mut settle = Vec::new();
    prost::encoding::uint64::encode(1, &1, &mut settle);
    prost::encoding::bytes::encode(2, &vec![0u8; 32], &mut settle);
    prost::encoding::uint32::encode(3, &3, &mut settle);
    let mut bytes = RECORD_HEADER.to_vec();
    prost::encoding::bytes::encode(44, &settle, &mut bytes);
    assert_eq!(Record::decode(&bytes).unwrap_err().code, code);
    let mut short = Vec::new();
    prost::encoding::bytes::encode(2, &vec![0u8; 31], &mut short);
    prost::encoding::uint32::encode(3, &1, &mut short);
    let mut bytes = RECORD_HEADER.to_vec();
    prost::encoding::bytes::encode(44, &short, &mut bytes);
    assert_eq!(Record::decode(&bytes).unwrap_err().code, code);
    // A slot without its hold.
    let mut slot = Vec::new();
    prost::encoding::bytes::encode(2, &vec![0u8; 32], &mut slot);
    let mut bytes = RECORD_HEADER.to_vec();
    prost::encoding::bytes::encode(43, &slot, &mut bytes);
    assert_eq!(Record::decode(&bytes).unwrap_err().code, code);
    assert!(Record::decode(&Record::Shard(ShardRecord::Settle {
        slot: 1, transaction: [0; 32], outcome: ShardOutcome::Refused, shares: vec![],
    }).encode().unwrap()).is_ok());
}

#[test]
fn every_shard_record_is_refused_with_its_typed_code() {
    for record in shard_records() {
        let refusal = record.unsupported();
        assert_eq!(refusal.code, shard::SHARD_RECORD_UNSUPPORTED, "{record:?}");
        assert_eq!(refusal.category, rtdb_value::error::AnomalyCategory::Unsupported, "{record:?}");
        assert!(refusal.message.as_deref().is_some_and(|message| message.contains(record.name())), "{refusal:?}");
    }
}

#[test]
fn a_records_scope_is_derived_from_its_kind() {
    use shard::{RecordScope::{Global, Stream}, ShardRecord};
    let manifest = object(ObjectKind::Manifest);
    let since = Basis::new([0xab; 16], 8);
    let cases = [
        (Record::Tx { payload: vec![], objects: vec![] }, Stream),
        (Record::publish(&publication(), files()).unwrap(), Stream),
        (Record::RootPublish(root_publish()), Stream),
        (Record::Removed { names: vec![name(1)] }, Stream),
        (Record::FlushCut { through_tx: rtdb_value::position::Version(1), seal: [0; BATCH_SEAL_BYTES] }, Stream),
        (Record::SketchesDropped { tables: vec![DroppedSketches { oid: 3, through: 1 }] }, Stream),
        (Record::Settle { tx: rtdb_value::position::Version(1) }, Stream),
        (Record::Refuse { tx: rtdb_value::position::Version(1) }, Stream),
        (Record::StorePurgeFloor { since, keep_from: Version(1) }, Stream),
        (Record::StorePurgeReclaim { since, keep_from: Version(1), clock: StorePurgeClock { census_micros: 0, lower_bound_micros: 0 } }, Stream),
        (Record::Beacon, Stream),
        (Record::Pin(Pin { id: Uuid::from_u128(1), manifest, until: None }), Global),
        (Record::Unpin { id: Uuid::from_u128(1) }, Global),
        (Record::HistoryPin { name: "n".into(), time: 1, expires: 2, after: None, original_at: None }, Global),
        (Record::HistoryPinReleased { name: "n".into() }, Global),
        (Record::HistoryWindow { micros: 1 }, Global),
        (Record::Commissioned, Global),
        (Record::Created { database: Uuid::from_u128(2), history: Uuid::from_u128(3), writer_epoch: 2 }, Global),
        (Record::Fork { child: Uuid::from_u128(2), at: Lsn(1), root: [0; 32] }, Global),
        (Record::ForkReleased { child: Uuid::from_u128(2) }, Global),
        (Record::Forked { parent: Uuid::from_u128(2), at: Lsn(1), root: [0; 32], cap: None, filter: None }, Global),
        (Record::ForkMaterialized { at: Version(1) }, Global),
        (Record::Restored {
            cap: 1, position: Version(1), at: Lsn(2), root: [0; 32], kept: None, scope_change: None,
            previous_marker: None,
            census: vec![PersistedCensus { shard: crate::log_record::shard::ShardId::HOME, digest: [1; 32] }],
        }, Global),
        (Record::FormatFloor { version: 2 }, Global),
        (Record::EraseRecorded { at: Version(1), ledger_at: 1, masked_through: 1 }, Global),
        (Record::Punctured { issuer: Uuid::from_u128(3), erase: Version(1) }, Global),
        (Record::LineageMask { erases: vec![([1; 16], 4)], revocations: vec![([2; 16], 7)], census: vec![PersistedCensus { shard: crate::log_record::shard::ShardId::HOME, digest: [1; 32] }] }, Global),
    ];
    for (record, scope) in cases {
        assert_eq!(record.scope(), scope, "{record:?}");
    }
    for record in shard_records() {
        let scope = match &record {
            ShardRecord::Place { .. } | ShardRecord::Prepare { .. } | ShardRecord::Stream { .. }
            | ShardRecord::VersionLease { .. } => Global,
            ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Apply { .. } | ShardRecord::Void { .. }
            | ShardRecord::Adopted { .. } => Stream,
        };
        assert_eq!(Record::Shard(record.clone()).scope(), scope, "{record:?}");
    }
}

#[test]
fn lineage_mask_roundtrips_under_tag_54_and_rejects_empty_or_short_ids() {
    let record = Record::LineageMask {
        erases: vec![([1; 16], 5), ([2; 16], 9)],
        revocations: vec![([3; 16], 11)],
        census: vec![PersistedCensus { shard: crate::log_record::shard::ShardId::HOME, digest: [1; 32] }],
    };
    let encoded = record.encode().unwrap();
    let tag = (54u32 << 3) | 2;
    let key = [(tag as u8) | 0x80, (tag >> 7) as u8];
    assert_eq!(&encoded[RECORD_HEADER.len()..][..key.len()], &key);
    assert_eq!(Record::decode(&encoded).unwrap(), record);

    let empty = Record::LineageMask { erases: Vec::new(), revocations: Vec::new(), census: vec![PersistedCensus { shard: crate::log_record::shard::ShardId::HOME, digest: [1; 32] }] }.encode().unwrap();
    assert_eq!(Record::decode(&empty).unwrap_err().code, "rtdb.format/invalid-log-envelope");

    let mut without_census = RECORD_HEADER.to_vec();
    without_census.extend_from_slice(&[key[0], key[1], 22, 0x0a, 20, 0x0a, 16]);
    without_census.extend_from_slice(&[1; 16]);
    without_census.extend_from_slice(&[0x10, 5]);
    assert_eq!(Record::decode(&without_census).unwrap_err().code, "rtdb.format/invalid-log-envelope");

    let mut short_id = RECORD_HEADER.to_vec();
    // field 54 (length-delimited), len 4, field 1 (erases) len 2, field 1 (database_id) len 0
    short_id.extend_from_slice(&[key[0], key[1], 4, 0x0a, 2, 0x0a, 0]);
    assert_eq!(Record::decode(&short_id).unwrap_err().code, "rtdb.format/invalid-log-envelope");
}
