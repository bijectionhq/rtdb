use rtdb_index::lifecycle::SectionCoverage;
use rtdb_storage_encoding::{coord::{DatabaseId, Version as LogVersion}, id::PlacementClass, key_id::KeyId};

use super::*;
use rtdb_submit::submit::{AddResult, Refusal};

fn check_owner_writers(stored: &Receipt) {
    for include_adapter in [false, true] {
        let mut reference = receipt(stored).unwrap();
        if !include_adapter { reference.adapter = None; }
        let expected = reference.encode_to_vec();
        let prefix = vec![0xfe, 0x01, 0x80];
        let (n, write) = receipt_writer(stored, include_adapter).unwrap();
        assert_eq!(n, expected.len());
        assert_eq!(write(prefix.clone()).unwrap(), [prefix, expected].concat());
    }
}

#[test]
fn a_nested_message_is_appended_in_its_declared_length() {
    use answer_writer::Nested as _;

    for size in [0, 1, 126, 127, 128, 16_383, 16_384, 70_000] {
        for count in [0, 1, 200] {
            let refused = proto::AdapterRefusal::default();
            let applied = proto::adapter_evidence::Applied {
                batch_digest: Some(vec![0x80; size]),
                erasures: vec![vec![7; 16]; count],
                ..Default::default()
            };
            let mut out = vec![0xfe, 0x01, 0x80];
            let (one, none) = (applied.encode_to_vec(), refused.encode_to_vec());
            for _ in 0..2 { one.emit(&mut out); }
            none.emit(&mut out);
            assert_eq!((one.length(), none.length()), (applied.encoded_len(), refused.encoded_len()));
            assert_eq!(out, [&[0xfe, 0x01, 0x80][..], &one, &one, &none].concat());
            assert_eq!(proto::adapter_evidence::Applied::decode(&one[..]).unwrap(), applied);
        }
    }
}

#[test]
fn every_declared_receipted_refusal_preserves_its_code_and_context() {
    let codes = REFUSAL_CODES.iter().map(|(_, code)| code.clone())
        .chain([rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict).code()]);
    for code in codes {
        let error = Anomaly::from_code(code, "a definite refusal").with_context("before", 12.into());
        let original = Outcome::Refused { error: error.clone() };
        check_owner_writers(&Receipt { outcome: original.clone(), ..record(Vec::new(), Metadata::default()).receipt });
        let stored = outcome(&original).unwrap();
        assert!(matches!(stored.kind, Some(proto::outcome::Kind::RecordedRefusal(_))));
        assert_eq!(outcome_of(answer::outcome(&stored.encode_to_vec()).unwrap()).unwrap(), original);
        assert!(encode_refusal(&error.with_prior_use_unknown()).is_err());
    }
}

#[test]
fn a_refusal_has_one_label_and_keeps_the_kind_bound_to_its_code() {
    use proto::RecordedRefusalCode as Wire;

    let error = Anomaly::from_code(crate::errors::CLOCK_REFUSED, "clock refused");
    let (tag, details) = encode_refusal(&error).unwrap();
    assert_eq!(tag, Wire::ClockRefused as i32);
    assert!(decode_refusal(Wire::Kind as i32, &details).is_err());
    assert!(decode_refusal(Wire::ErasedUnit as i32, &details).is_err());
    assert!(decode_refusal(0, &details).is_err());
    assert!(decode_refusal(i32::MAX, &details).is_err());
    assert_eq!(decode_refusal(tag, &details).unwrap(), error);

    let same_family = Anomaly::from_code(rtdb_value::error::public::GLOBAL_CHANGED.code(), "different refusal");
    assert_eq!(same_family.kind, error.kind);
    assert!(decode_refusal(tag, &serde_json::to_vec(&same_family).unwrap()).is_err());

    let mut mismatched = error;
    mismatched.kind = rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal);
    assert!(encode_refusal(&mismatched).is_err());
    assert!(decode_refusal(tag, &serde_json::to_vec(&mismatched).unwrap()).is_err());

    let mut erased = Anomaly::erased(vec![1, 2]);
    let (tag, details) = encode_refusal(&erased).unwrap();
    assert_eq!(tag, Wire::ErasedUnit as i32);
    assert_eq!(decode_refusal(tag, &details).unwrap(), erased);
    erased.code = Anomaly::erased(vec![1, 3]).code;
    assert!(encode_refusal(&erased).is_err());
}

#[test]
fn only_a_single_packed_list_of_ordered_failures_selects_otherwise() {
    for failed in [vec![0], vec![1, 127, 128, 16_383, 16_384, usize::MAX], (0..256).collect()] {
        let original = Outcome::Otherwise { failed };
        check_owner_writers(&Receipt { outcome: original.clone(), ..record(Vec::new(), Metadata::default()).receipt });
        let stored = outcome(&original).unwrap().encode_to_vec();
        assert_eq!(outcome_of(answer::outcome(&stored).unwrap()).unwrap(), original);
    }
    for failed in [vec![], vec![0, 0], vec![3, 2]] {
        let wire = proto::Outcome {
            kind: Some(proto::outcome::Kind::Otherwise(proto::outcome::Otherwise {
                failed: failed.iter().map(|&i| i as u64).collect(),
            })),
        };
        assert!(super::decision(&Outcome::Otherwise { failed }).is_err());
        assert!(answer::outcome(&wire.encode_to_vec()).is_none());
    }
    for invalid in [
        &[18, 2, 10, 0][..],                  // Explicit empty packed list.
        &[18, 2, 8, 1],                      // Unpacked field.
        &[18, 4, 10, 2, 129, 0],             // Non-minimal ordinal.
        &[18, 4, 10, 2, 0, 128],             // Interrupted second ordinal.
        &[18, 6, 10, 1, 0, 10, 1, 1],       // Two packed lists.
        &[18, 5, 10, 1, 0, 8, 1],           // Mixed forms.
    ] {
        assert!(answer::outcome(invalid).is_none());
    }
}

#[test]
fn a_retired_or_uncertain_refusal_never_becomes_a_retry_answer() {
    use rtdb_storage_encoding::submessage;

    let error = Anomaly::from_code(crate::errors::WINDOW_EXPIRED, "window closed");
    let mut row = record(Vec::new(), Metadata::default()).receipt;
    row.outcome = Outcome::Refused { error: error.clone() };
    let bytes = receipt(&row).unwrap().encode_to_vec();
    assert_eq!(receipt_of(&bytes).unwrap(), row);
    let (_, suffix) = recorded::Origin::split(&bytes).unwrap();
    let (typed, rest) = submessage::split(suffix, 34).unwrap();
    let invalid = |branch: &[u8]| {
        let mut damaged = bytes[..bytes.len() - suffix.len()].to_vec();
        submessage::append(&mut damaged, 34, branch);
        damaged.extend_from_slice(rest);
        assert!(receipt_of(&damaged).is_err());
    };
    for refusal in [error.clone(), error.with_prior_use_unknown()] {
        let json = serde_json::to_vec(&refusal).unwrap();
        let mut retired = Vec::new();
        submessage::append(&mut retired, 26, &json);
        invalid(&retired);
        invalid(&[retired.as_slice(), typed].concat());
        invalid(&[typed, retired.as_slice()].concat());
        if refusal.prior_use_unknown() {
            let mut denied = Vec::new();
            let body = proto::RecordedRefusal {
                code: Some(proto::RecordedRefusalCode::WindowExpired as i32), details: Some(json),
            };
            submessage::append(&mut denied, 34, &body.encode_to_vec());
            invalid(&denied);
        }
    }
    invalid(&[typed, typed].concat());
    invalid(&[10, 0, 18, 0]);
    invalid(&[10, 1, 0]);
}

#[test]
fn an_untyped_schema_key_records_the_original_refusal() {
    let fields = StructFields::from([("_id".to_owned(), LogicalType::Nothing)]);
    let error = rtdb_fold_persisted::history::TableSchema::default().declare(&fields).unwrap_err();
    assert_eq!(error.code, rtdb_fold_persisted::errors::SCHEMA_KEY);
    assert_eq!(record_plain_refusal(&error).unwrap(), Outcome::Refused { error });
}

const TEST_KEY_LEDGER: [u8; 17] = [0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1];

fn test_key() -> rtdb_domain::retry_identity::RetryIdentity {
    rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()
}

fn record(effects: Vec<Effect>, metadata: Metadata) -> ResolvedTransact {
    let request = GuardedWrite {
        key: test_key(), require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(),
        otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None,
        anchor: Place::Home,
    };
    let request = RecordedRequest::refused(&request).unwrap();
    ResolvedTransact {
        fingerprint: [9; 32],
        receipt: Receipt {
            key: test_key(), basis: Basis::new([7; 16], 3), system_time: Timestamp(30),
            outcome: Outcome::Otherwise { failed: vec![0, 2] }, replayed: false, erasure: Some(Timestamp(40)), adapter: None,
            reservation_guard: None, decision: None,
        },
        metadata, effects, receipt_units: Default::default(), ended_labels: Default::default(), dated_units: Vec::new(), receipt_namespace: Some([1; 32]), admitted_at: Timestamp(20), census_moment: Timestamp(30),
        request: Some(request), adapter_frame: None, opened: Default::default(), appended: None,
    }
}

fn first_mint(
    unit: KeyId, founder: DatabaseId, window: std::num::NonZeroU64,
) -> rtdb_query::erase::dated_work::OpenedDatedWork<'static> {
    use rtdb_query::erase::dated_work::{OpenedDatedWork, RequestExpiry, RequestIdentity, UnitEvidence};

    OpenedDatedWork {
        request: RequestExpiry {
            identity: RequestIdentity {
                database: DatabaseId([7; 16]), namespace: Some([1; 32]), key: &TEST_KEY_LEDGER, fingerprint: [9; 32],
            },
            founder, issued_at: Timestamp(19), expires_at: Timestamp(42),
            lifetime_at_issuance_micros: std::num::NonZeroU64::new(23).unwrap(),
        },
        witnessed_lower: Some(Timestamp(29)),
        mint_window_micros: Some(window),
        units: std::collections::BTreeMap::from([(unit, UnitEvidence::FirstMint {
            predecessor: Basis::new([7; 16], 2),
        })]),
    }
}

#[test]
fn a_dated_unit_keeps_its_ordered_stamp_and_fixed_expiry_in_the_transaction_batch() {
    use std::num::NonZeroU64;
    use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader};
    use crate::record_codec::OpeningPurpose;
    use rtdb_storage_encoding::coord::WriterEpoch;
    use rtdb_storage_encoding::list_value::ListValue;
    use crate::log_entry::{OpenedBody, agrees_with_header};

    let unit_bytes = b"unit-incarnation".to_vec();
    let units = ListValue::try_from_cells([Ok(Value::Binary(unit_bytes.clone()))].into_iter()).unwrap();
    let effect = Effect::Put {
        table: TableRef::new("public", "docs"),
        valid: Interval::ALL,
        cells: StructFields::from([(rtdb_schema::model::UNITS.to_owned(), Value::List(units))]),
    };
    let unit = KeyId::of(&unit_bytes);
    let mut tx = record(vec![effect], Metadata::default());
    let founder = DatabaseId([6; 16]);
    tx.admitted_at = Timestamp(17);
    tx.census_moment = Timestamp(99);
    assert_eq!(
        tx.admit_dated_work(founder, first_mint(unit, founder, NonZeroU64::new(25).unwrap())).unwrap(),
        Timestamp(42),
    );
    assert!(tx.admit_dated_work(founder, first_mint(unit, founder, NonZeroU64::new(100).unwrap())).is_err());
    let record = TransactionRecord::Tx(tx);
    let entry = record.entry(&MetadataSections::default()).unwrap();
    let Some(EntryBatch::Application(opened)) = EntryBatch::read(&entry).unwrap() else {
        panic!("expected application batch");
    };
    let [admission] = opened.dated_units() else { panic!("expected one admission"); };
    assert_eq!(admission.unit(), unit);
    assert_eq!(admission.founder(), founder);
    assert_eq!(admission.origin().basis, Basis::new([7; 16], 3));
    assert_eq!(admission.origin().system_time, Timestamp(30));
    assert_eq!(admission.expires_at(), Timestamp(55));

    let body = OpenedBody::Sections(entry);
    let header = ContinuingHeader {
        segment: rtdb_log::SegmentId(0),
        idle_rounds: Vec::new(),
        time: ContinuingTime::Committed(Timestamp(30)),
        coordinates: FrameCoordinates::aligned(1),
        digest: [3; 32],
        commitment: None,
    };
    let agrees = |database, position, header| agrees_with_header(
        uuid::Uuid::from_bytes(database), position, WriterEpoch(2), &body,
        &FrameHeader::Continuing(header), OpeningPurpose::OrderedReplay, |_| unreachable!(),
    );
    assert!(agrees([7; 16], 2, header.clone()).unwrap());
    assert!(agrees([8; 16], 2, header.clone()).is_err());
    assert!(agrees([7; 16], 3, header.clone()).is_err());
    assert!(!agrees([7; 16], 2, ContinuingHeader { time: ContinuingTime::Committed(Timestamp(31)), ..header }).unwrap());

    let bytes = record.encode().unwrap();
    let mutations: [fn(&mut proto::TransactionRecord); 5] = [
        |wire: &mut proto::TransactionRecord| wire.dated_units[0].founder_database_id = vec![0; 16],
        |wire: &mut proto::TransactionRecord| wire.dated_units[0].mint_micros = Some(99),
        |wire: &mut proto::TransactionRecord| wire.dated_units[0].expires_micros = Some(30),
        |wire: &mut proto::TransactionRecord| wire.dated_units[0].unit_digest = vec![3; 32],
        |wire: &mut proto::TransactionRecord| wire.dated_units.push(wire.dated_units[0].clone()),
    ];
    for mutate in mutations {
        let mut wire = proto::TransactionRecord::decode(bytes.as_ref()).unwrap();
        mutate(&mut wire);
        assert!(TransactionRecord::decode(&wire.encode_to_vec()).is_err());
    }
}

#[tokio::test]
async fn a_dated_unit_cannot_be_sealed_in_an_untimed_restore_frame() {
    use std::num::NonZeroU64;
    use rtdb_storage_encoding::coord::Lsn;
    use rtdb_format_keys::log_record::ContinuingRecord;
    use {rtdb_frame_evidence::frame_header::FrameCoordinates, rtdb_history::lineage::Restored};
    use crate::{log_entry::{capture_continuing, encode_captured}, record_codec::{Entry, RecordCodec}};
    use rtdb_storage_encoding::{coord::WriterEpoch, schema::Framed};
    use rtdb_storage_encoding::list_value::ListValue;

    let unit = b"unit-incarnation".to_vec();
    let units = ListValue::try_from_cells([Ok(Value::Binary(unit.clone()))].into_iter()).unwrap();
    let mut tx = record(vec![Effect::Put {
        table: TableRef::new("public", "docs"), valid: Interval::ALL,
        cells: StructFields::from([(rtdb_schema::model::UNITS.to_owned(), Value::List(units))]),
    }], Metadata::default());
    let founder = DatabaseId([6; 16]);
    tx.admit_dated_work(founder, first_mint(KeyId::of(&unit), founder, NonZeroU64::MIN)).unwrap();
    let batch = TransactionRecord::Tx(tx).entry(&MetadataSections::default()).unwrap();
    let restore = Framed::encode(&Restored {
        cap: 10, marker_commit_micros: 30, position: LogVersion(1), at: rtdb_storage_encoding::coord::Lsn(2),
        root: [1; 32], scope_change: None, previous_marker: None,
    }).unwrap();
    let sections = rtdb_history::Entry::new(batch.sections().iter().cloned().chain([restore]).collect()).unwrap();
    let mut entry = Entry {
        epoch: WriterEpoch(2), record: ContinuingRecord::Beacon, sections,
        witnessed: Vec::new(), fork: None, coordinates: FrameCoordinates::default(),
    };
    let codec = RecordCodec::aligned(uuid::Uuid::from_bytes([7; 16]));
    let frame = capture_continuing(
        &std::sync::Arc::new(codec), Lsn(2), FrameCoordinates::aligned(1), rtdb_log::SegmentId(3), &[], &entry,
    ).unwrap();
    let error = encode_captured(frame, &mut entry).await.unwrap_err();
    assert_eq!(error.code, crate::errors::INVALID_RESOLVED_TRANSACTION);
}

fn every_effect() -> Vec<Effect> {
    let table = TableRef::new("public", "docs");
    let valid = Interval::new(Timestamp(1), Timestamp(9)).unwrap();
    vec![
        Effect::Put { table: table.clone(), valid, cells: StructFields::from([("_id".to_owned(), Value::I64(1)), ("n".to_owned(), Value::Utf8("x".into()))]) },
        Effect::Delete { table: table.clone(), id: EntityId::String("a".into()), valid, units: [b"unit/removal".to_vec()].into() },
        Effect::Erase { table: table.clone(), id: EntityId::Uuid([4; 16]) },
        Effect::CountGroup {
            group: rtdb_fold_persisted::history::CountedGroup { table: table.clone(), constraint: "c".into(), epoch: 2, group: [5; 32] },
            count: rtdb_fold_persisted::history::GroupCount::from_steps(vec![(Timestamp::MIN, 2), (Timestamp(7), -1)]).unwrap(),
        },
        Effect::EraseIid { table: table.clone(), id: EntityId::Integer(3), iid: Iid([6; 16]) },
        Effect::EraseVersions {
            table: table.clone(), id: EntityId::Integer(-3), iid: Iid([7; 16]),
            versions: vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(4), version: 0, ordinal: 1 }],
            ends_visible: true,
            kept_counts: Default::default(),
        },
        Effect::Place { table: table.clone(), placement: PlacementClass::Group { name: "g".into(), column: "tenant".into() } },
        Effect::DeletePlaced { table: table.clone(), id: EntityId::Binary(vec![1]), iid: Iid([8; 16]), valid: Interval::ALL, units: [b"unit/removal".to_vec()].into() },
        Effect::CensusIndex { table, rows: vec![(Iid([9; 16]), vec![(valid, 24)])] },
        Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[0xaa; 32], [0xbb; 32]], part: 0, more: false },
        Effect::RowsOwed { subjects: 7 },
    ]
}

#[test]
fn a_record_or_receipt_behind_a_zero_byte_is_refused() {
    use super::super::receipts::StoredReceipt;

    let tx = record(Vec::new(), Metadata::default());
    let row = StoredReceipt::of(&tx).unwrap().encode().unwrap();
    let bytes = TransactionRecord::Tx(tx.clone()).encode().unwrap();
    for lead in [&[0u8][..], &[0, 0], &[0, 3, 0xff, 2, 3]] {
        assert!(TransactionRecord::decode(&[lead, &bytes].concat()).is_err());
        assert!(StoredReceipt::decode(&[lead, &row].concat(), tx.anchor()).is_err());
    }
    assert!(TransactionRecord::decode(&[]).is_err());
    assert!(StoredReceipt::decode(&[], tx.anchor()).is_err());
}

#[test]
fn distinct_native_admission_samples_can_encode_the_same_receipt_row() -> Result<()> {
    use super::super::receipts::StoredReceipt;

    let encode = |sample| -> Result<_> {
        let mut tx = record(Vec::new(), Metadata::default());
        tx.receipt.basis = Basis::new([7; 16], 5);
        tx.receipt.system_time = Timestamp(120);
        tx.receipt.outcome = Outcome::Then;
        tx.receipt.erasure = None;
        tx.census_moment = Timestamp(120);
        tx.admitted_at = sample;
        let bytes = TransactionRecord::Tx(tx).encode()?;
        let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&bytes)?;
        assert_eq!(decoded.admitted_at, sample);
        let row = StoredReceipt::of(&decoded)?.encode()?;
        Ok((bytes, row))
    };
    let (early, first) = encode(Timestamp(90))?;
    let (late, second) = encode(Timestamp(100))?;
    assert_ne!(early, late);
    assert_eq!(first, second);
    Ok(())
}

#[test]
fn native_receipt_bytes_do_not_determine_ordered_effects() -> Result<()> {
    use super::super::receipts::StoredReceipt;

    let encode = |effects: Vec<Effect>| -> Result<_> {
        let mut tx = record(effects.clone(), Metadata::default());
        tx.receipt.outcome = Outcome::Then;
        tx.receipt.erasure = None;
        let bytes = TransactionRecord::Tx(tx).encode()?;
        let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&bytes)?;
        assert_eq!(decoded.effects(), effects.as_slice());
        let row = StoredReceipt::of(&decoded)?.encode()?;
        Ok((bytes, row))
    };
    let put = |id| Effect::Put {
        table: TableRef::new("public", "docs"),
        valid: Interval::ALL,
        cells: StructFields::from([("_id".to_owned(), Value::I64(id))]),
    };
    let (forward, first) = encode(vec![put(1), put(2)])?;
    let (reverse, second) = encode(vec![put(2), put(1)])?;
    assert_ne!(forward, reverse);
    assert_eq!(first, second);
    Ok(())
}

/// The effects that `check_carried` counts as always readable, each with the values a stricter decoder would refuse.
#[test]
fn an_effect_without_cells_reads_back_as_it_was_written() {
    let table = TableRef::new("", "a b");
    let empty = Interval::new(Timestamp(5), Timestamp(5)).unwrap();
    let ids = [
        EntityId::Keyword(rtdb_storage_encoding::id::Keyword::from_name(":in progress")), EntityId::String(String::new()),
        EntityId::Integer(i64::MIN), EntityId::Uuid([0; 16]), EntityId::Binary(Vec::new()),
    ];
    let units = std::collections::BTreeSet::from([Vec::new(), vec![1]]);
    let mut effects = vec![
        Effect::FamilyErase { issuer: [0; 16], position: u64::MAX, units: Vec::new(), part: 0, more: true },
        Effect::RowsOwed { subjects: 0 },
        Effect::RowsOwed { subjects: u64::MAX },
        Effect::FamilyErase { issuer: [1; 16], position: 0, units: vec![[2; 32], [2; 32]], part: u64::MAX, more: false },
        Effect::CensusIndex { table: table.clone(), rows: Vec::new() },
        Effect::CensusIndex { table: table.clone(), rows: vec![(Iid([3; 16]), Vec::new()), (Iid([3; 16]), vec![(empty, 0), (Interval::ALL, u64::MAX)])] },
    ];
    effects.extend([
        PlacementClass::Home, PlacementClass::PartitionBy { column: String::new() },
        PlacementClass::Group { name: String::new(), column: "c".into() },
    ].map(|placement| Effect::Place { table: table.clone(), placement }));
    for id in ids {
        effects.push(Effect::Delete { table: table.clone(), id: id.clone(), valid: empty, units: units.clone() });
        effects.push(Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid: Iid([4; 16]), valid: Interval::ALL, units: Default::default() });
        effects.push(Effect::EraseIid { table: table.clone(), id: id.clone(), iid: Iid([5; 16]) });
        effects.push(Effect::Erase { table: table.clone(), id });
    }
    for carried in effects {
        assert_eq!(effect_of(effect(&carried)).unwrap(), carried);
    }
}

#[test]
fn an_aligned_record_round_trips_its_effects_receipt_and_admission() {
    let mut tx = record(every_effect(), Metadata::default());
    tx.census_moment = Timestamp(35);
    let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&TransactionRecord::Tx(tx.clone()).encode().unwrap()).unwrap();
    assert_eq!(decoded.effects(), tx.effects());
    assert_eq!(decoded.receipt(), tx.receipt());
    assert_eq!(decoded.admission(), tx.admission());
    assert_eq!(decoded.census_moment(), Timestamp(35));
    assert_ne!(decoded.census_moment(), decoded.receipt().system_time);
    assert_eq!(decoded.receipt_namespace(), tx.receipt_namespace());
    assert_eq!(decoded.recorded_request(), tx.recorded_request());
    assert!(decoded.metadata().is_empty());
}

#[test]
fn opening_a_batch_moves_the_request_and_row_buffers_and_checks_the_same_fields() {
    let effect = Effect::Delete {
        table: TableRef::new("app", "records"), id: EntityId::Binary(vec![9; 4096]),
        valid: Interval::ALL, units: Default::default(),
    };
    let tx = record(vec![effect], Metadata::default());
    let message = record_for_entry(&tx).unwrap();
    let request = message.recorded_request.as_ref().unwrap().as_ptr();
    let Some(proto::effect::Kind::Delete(delete)) = &message.effects[0].kind else { unreachable!() };
    let Some(proto::entity_id::Kind::Binary(key)) = &delete.id.as_ref().unwrap().kind else { unreachable!() };
    let key = key.as_ptr();
    let TransactionRecord::Tx(opened) = TransactionRecord::from_batch_record(message).unwrap();
    assert_eq!(opened.effects(), tx.effects());
    assert_eq!(opened.receipt(), tx.receipt());
    assert_eq!(opened.recorded_request().unwrap().as_bytes().as_ptr(), request);
    let Effect::Delete { id: EntityId::Binary(id), .. } = &opened.effects()[0] else { unreachable!() };
    assert_eq!(id.as_ptr(), key);

    let damaged: [fn(&mut proto::TransactionRecord); 9] = [
        |r| r.fingerprint = None,
        |r| r.fingerprint = Some(vec![8; 31]),
        |r| r.receipt = None,
        |r| r.receipt = Some(Default::default()),
        |r| r.recorded_request = None,
        |r| r.ended_labels_count = Some(1),
        |r| r.effects[0].kind = None,
        |r| r.authority = Some(Default::default()),
        |r| r.row_addresses = Some(Default::default()),
    ];
    for damage in damaged {
        let mut message = record_for_entry(&tx).unwrap();
        damage(&mut message);
        let expected = TransactionRecord::decode(&message.encode_to_vec()).unwrap_err();
        let actual = TransactionRecord::from_batch_record(message).unwrap_err();
        assert_eq!(actual.code, expected.code);
        assert_eq!(actual.message, expected.message);
    }
}

#[test]
fn a_record_carried_whole_keeps_its_definitions() {
    let mut metadata = Metadata::default();
    metadata.define(TableRef::new("public", "docs"), BranchTable { erasable: true, ..BranchTable::default() });
    let tx = record(Vec::new(), metadata.clone());
    let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&TransactionRecord::Tx(tx).encode().unwrap()).unwrap();
    assert_eq!(decoded.metadata(), &metadata);
}

#[test]
fn a_record_cannot_replace_its_fingerprint_or_receipt_after_the_body() {
    let bytes = TransactionRecord::Tx(record(Vec::new(), Metadata::default())).encode().unwrap();
    let schema = proto::TransactionRecord::decode(bytes.clone()).unwrap();
    assert_eq!(schema.encode_to_vec().as_slice(), bytes.as_ref());
    for extra in [[10, 0], [18, 0]] {
        let mut repeated = bytes.to_vec();
        repeated.extend_from_slice(&extra);
        assert_eq!(TransactionRecord::decode(&repeated).unwrap_err().code,
            crate::errors::INVALID_FAMILY_RECORD);
    }
}

#[test]
fn a_record_without_its_request_or_binding_another_key_is_refused() {
    let unrequested = ResolvedTransact { request: None, ..record(Vec::new(), Metadata::default()) };
    assert_eq!(TransactionRecord::Tx(unrequested).encode().unwrap_err().code.name, "rtdb.tx/record-encoding");

    let mut rekeyed = record(Vec::new(), Metadata::default());
    rekeyed.receipt.key = rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap();
    let bytes = TransactionRecord::Tx(rekeyed).encode().unwrap();
    assert_eq!(TransactionRecord::decode(&bytes).unwrap_err().code.name, "rtdb/invalid-resolved-transaction");

    let mut message = proto::TransactionRecord::decode(TransactionRecord::Tx(record(Vec::new(), Metadata::default())).encode().unwrap()).unwrap();
    message.recorded_request = None;
    assert_eq!(TransactionRecord::decode(&message.encode_to_vec()).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
}

#[test]
fn a_record_whose_list_of_an_erase_got_lost_is_refused() {
    let table = TableRef::new("app", "t");
    let effects = vec![
        Effect::EraseVersions {
            table: table.clone(), id: EntityId::Integer(1), iid: Iid([8; 16]),
            versions: vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(20), version: 0, ordinal: 1 }], ends_visible: true,
            kept_counts: Default::default(),
        },
        Effect::Delete { table, id: EntityId::Integer(2), valid: Interval::ALL, units: [b"unit/removal".to_vec()].into() },
        Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[0xaa; 32]], part: 0, more: true },
    ];
    let read = |lose: fn(&mut proto::effect::Kind)| {
        effects.iter().cloned().map(|sent| {
            let mut wire = effect(&sent);
            lose(wire.kind.as_mut().unwrap());
            effect_of(wire).is_ok()
        }).collect::<Vec<_>>()
    };
    use proto::effect::Kind;
    assert_eq!(read(|_| ()), [true; 3]);
    assert_eq!(read(|kind| match kind {
        Kind::EraseVersions(erase) => erase.versions.clear(),
        Kind::Delete(delete) => delete.units.clear(),
        Kind::FamilyErase(family) => family.units.clear(),
        _ => unreachable!(),
    }), [false; 3]);
    assert_eq!(read(|kind| match kind {
        Kind::EraseVersions(erase) => erase.versions_count = None,
        Kind::Delete(delete) => delete.units_count = None,
        Kind::FamilyErase(family) => family.more = None,
        _ => unreachable!(),
    }), [false; 3]);
}

#[test]
fn a_record_whose_receipt_carries_adapter_evidence_is_refused() {
    let mut message = proto::TransactionRecord::decode(TransactionRecord::Tx(record(Vec::new(), Metadata::default())).encode().unwrap()).unwrap();
    let evidence = Evidence::Refused(Refusal::KeyConflict);
    message.receipt.as_mut().unwrap().adapter = Some(super::evidence(&evidence).unwrap());
    assert_eq!(TransactionRecord::decode(&message.encode_to_vec()).unwrap_err().code.name, "rtdb/invalid-resolved-transaction");
}

#[test]
fn a_receipt_round_trips_its_recorded_adapter_evidence_and_refuses_an_unquery_witness() {
    let original = record(Vec::new(), Metadata::default()).receipt;
    let applied = Evidence::Applied {
        head: super::evidence_head(original.timed_cut()),
        batch_digest: [3; 32],
        adds: vec![AddResult { mutation_ordinal: 1, effective_delta: -4 }],
        erasures: vec![[1; 16]],
    };
    let conditional_denial = Evidence::Applied {
        head: super::evidence_head(original.timed_cut()),
        batch_digest: [4; 32],
        adds: Vec::new(), erasures: Vec::new(),
    };
    for adapter in [
        applied, conditional_denial,
        Evidence::Refused(Refusal::OutsideWindow(rtdb_submit::submit::WindowSide::Early)),
        Evidence::Refused(Refusal::OutsideWindow(rtdb_submit::submit::WindowSide::Late)),
        Evidence::Refused(Refusal::ClockExhausted),
    ] {
        let outcome = match &adapter {
            Evidence::Refused(cause) => Outcome::Refused { error: super::adapter_resolve::recorded_refusal(cause) },
            _ => Outcome::Then,
        };
        let stored = Receipt { outcome, adapter: Some(adapter), ..record(Vec::new(), Metadata::default()).receipt };
        check_owner_writers(&stored);
        let mut contradictory = receipt(&stored).unwrap();
        contradictory.outcome = Some(super::outcome(&Outcome::Otherwise { failed: vec![0] }).unwrap());
        assert!(receipt_of(&contradictory.encode_to_vec()).is_err());
        if matches!(stored.adapter, Some(Evidence::Applied { .. })) {
            let mut changed = stored.clone();
            changed.system_time = Timestamp(31);
            assert!(receipt(&changed).is_err());
        } else {
            let mut changed = stored.clone();
            let Outcome::Refused { error } = &mut changed.outcome else { panic!("expected refusal") };
            error.kind = invalid_record().kind;
            assert!(check_adapter_receipt(&changed).unwrap_err().prior_use_unknown());
            assert!(receipt_writer(&changed, true).is_err());
        }
        assert_eq!(receipt_of(&receipt(&stored).unwrap().encode_to_vec()).unwrap(), stored);
    }
    assert!(evidence(&Evidence::Unrecorded(Refusal::KeyConflict)).is_err(), "an unrecorded refusal is never stored");
}

#[test]
fn a_refusal_that_no_submission_records_has_no_receipt() {
    for cause in [
        Refusal::BasisRetired { guard: 1, floor: LogVersion(4) },
        Refusal::Erased { mutation: 2, unit: b"subject".to_vec() },
        Refusal::Expired { mutation: 2 },
        Refusal::IndexBuilding { mutation: 1, coverage: SectionCoverage { held: 2, missing: 1, owners: 2 } },
        Refusal::UnknownTable { table: rtdb_schema::model::TableName::new("app", "t").unwrap() },
        Refusal::IncompatibleDefinition { mutation: 2, table: rtdb_schema::model::TableName::new("app", "t").unwrap() },
    ] {
        assert_eq!(adapter_refusal_of(adapter_refusal(&cause).unwrap()).unwrap(), cause);
        let clock = super::adapter_resolve::recorded_refusal(&Refusal::ClockExhausted);
        let stored = Receipt {
            outcome: Outcome::Refused { error: clock }, adapter: Some(Evidence::Refused(cause)),
            ..record(Vec::new(), Metadata::default()).receipt
        };
        assert!(check_adapter_receipt(&stored).unwrap_err().prior_use_unknown());
    }
}

#[test]
fn an_erase_by_unit_names_its_units_by_digest() {
    use {rtdb_storage_encoding::key_id::KeyId, crate::{erased_units::{marker_id, marker_table}, record_effect::closed_by}};
    let marker = |unit: &[u8]| Effect::Put {
        table: marker_table(), valid: Interval::ALL, cells: StructFields::from([("_id".to_owned(), marker_id(unit).as_value())]),
    };
    let erase = record(vec![marker(b"a"), marker(b"b")], Metadata::default());
    assert_eq!(closed_by(erase.effects()), vec![KeyId::of(b"a"), KeyId::of(b"b")]);

    let docs = Effect::Put {
        table: TableRef::new("public", "docs"), valid: Interval::ALL, cells: StructFields::from([("_id".to_owned(), Value::I64(1))]),
    };
    let write = record(vec![docs], Metadata::default());
    assert!(closed_by(write.effects()).is_empty());
}

/// SHARD-v2 R44: a kept count's event round-trips with its expiry evidence, and an event whose carried identity is not the
/// digest of the event it names (a forged or tampered field) is refused before it reaches any settle-once ledger.
#[test]
fn a_kept_event_round_trips_and_a_forged_identity_is_refused() {
    let table = TableRef::new("app", "rows");
    let key = rtdb_storage_encoding::row_key::row_key(b"eu", b"r1");
    let event = rtdb_index::kept_total::KeptEvent {
        database: [7; 16], ended_at: 3, owner: 1, table: table.clone(), generation: 2, projection: [4; 32], place: b"eu".to_vec(),
        version: rtdb_index::projection::VersionId { iid: [6; 16], system_from: 20, version: 0, ordinal: 1 }, deadline: Some(90),
    };
    let mut group = rtdb_storage_encoding::index_key::ordered_component(b"eu");
    assert!(rtdb_storage_encoding::index_key::ordered_field(&rtdb_storage_encoding::index_key::FieldValue::Int64(8), &mut group));
    let group = rtdb_index::kept_total::KeptGroup::new(group, vec![-9]).unwrap();
    let erase = Effect::EraseVersions {
        table: table.clone(), id: EntityId::Binary(key), iid: Iid([6; 16]),
        versions: vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(20), version: 0, ordinal: 1 }], ends_visible: true,
        kept_counts: std::collections::BTreeSet::from([crate::record_effect::KeptCount {
            index: "total".into(), projection: [4; 32], event: Some(event.clone()), group: Some(group),
        }]),
    };
    assert_eq!(effect_of(effect(&erase)).unwrap(), erase);

    let mut missing_source = effect(&erase);
    let Some(proto::effect::Kind::EraseVersions(carried)) = missing_source.kind.as_mut() else { panic!("an erase by versions") };
    carried.kept_counts[0].event = None;
    assert!(effect_of(missing_source).is_err());

    let mut forged = effect(&erase);
    let Some(proto::effect::Kind::EraseVersions(carried)) = forged.kind.as_mut() else { panic!("an erase by versions") };
    carried.kept_counts[0].event.as_mut().unwrap().generation = 3;
    let refused = effect_of(forged).unwrap_err();
    assert_eq!(refused.code, crate::errors::KEPT_EVENT_FORGED);
}

#[test]
fn a_carried_payload_with_retired_routed_receipts_refuses_before_replay() {
    use rtdb_fold_persisted::sections::{RowAddress, RowAddresses};
    use rtdb_storage_encoding::schema::Schema;

    let mut payload = TransactionRecord::Tx(record(Vec::new(), Metadata::default())).carried_payload().unwrap();
    let TransactionRecord::Tx(plain) = TransactionRecord::from_carried(payload.as_ref()).unwrap();
    assert!(plain.row_addresses().is_none());

    let address = |cell| RowAddress { table: rtdb_storage_encoding::id::TableRef::new("public", "docs"), cell, owner: 1, governed: false };
    let addresses = RowAddresses::from_writer([7; 16], rtdb_storage_encoding::coord::Version(3), vec![
        (address(rtdb_domain::cell::Cell::At(1)), [1; 32]), (address(rtdb_domain::cell::Cell::At(2)), [2; 32]),
    ]).unwrap();
    let mut record = proto::TransactionRecord::decode(payload.payload.as_slice()).unwrap();
    record.row_addresses = Some(proto::OwnerSection {
        family: Some(RowAddresses::NAME.to_owned()),
        schema: Some(RowAddresses::ID.0.to_vec()),
        body: Some(addresses.encode().unwrap()),
    });
    payload.payload = record.encode_to_vec();
    let refused = TransactionRecord::from_carried(payload.as_ref()).err().unwrap();
    assert_eq!(refused.code, rtdb_format_keys::errors::RECORD_EXTENSION_UNSUPPORTED);
}

#[test]
fn nested_puts_keep_packed_values_and_optional_fields_byte_exact() {
    use std::sync::Arc;
    use arrow_array::{Float32Array, StringArray};
    use arrow_schema::{DataType, Field};
    use rtdb_storage_encoding::{decimal_text::DecimalValue, id::Keyword, list_value::ListValue};

    for (size, sorted) in [(0, false), (124, true), (127, false), (128, true), (16_384, false)] {
        let text = "a".repeat(size);
        let strings = ListValue::from_scalar_arrow(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![Some(""), None, Some(text.as_str())])),
        ).unwrap().unwrap();
        let floats = ListValue::from_f32(Float32Array::from(vec![Some(-0.0), None, Some(f32::from_bits(0x7fc0_0001))]));
        let units = ListValue::from_binary_slices([text.as_bytes(), b"", b"\0"].into_iter());
        let nested = Value::Struct(StructFields::from([
            ("tags".into(), Value::List(strings)),
            ("v".into(), Value::FixedSizeList(floats)),
            ("ids".into(), Value::Set(vec![Value::Uuid([0; 16]), Value::Uri(String::new())])),
            ("amount".into(), Value::Decimal(DecimalValue {
                unscaled: vec![0xff; 16], precision: 20, scale: -2, bit_width: 128,
            })),
        ]));
        let put = Effect::Put {
            table: TableRef::new("public", "nested"), valid: Interval::ALL,
            cells: StructFields::from([
                ("_id".into(), Value::Uuid([0; 16])),
                ("map".into(), Value::Map {
                    entries: vec![
                        (Value::Keyword(Keyword::from_name("a")), nested),
                        (Value::Keyword(Keyword::from_name("b")), Value::List(units)),
                    ],
                    sorted,
                }),
            ]),
        };
        let tx = record(vec![put], Metadata::default());
        let mut reference = record_fields(&tx, true).unwrap();
        reference.fingerprint = Some(tx.fingerprint.to_vec());
        reference.receipt = Some(receipt(&tx.receipt).unwrap());
        let bytes = wire_encode::encode_tx_direct(&tx).unwrap();
        assert_eq!(bytes, reference.encode_to_vec());
        let prefix = Sha256::new().chain_update(b"prior commit");
        let digest: [u8; 32] = prefix.clone().chain_update(&bytes).finalize().into();
        assert_eq!(TransactionRecord::Tx(tx).digest_encoded(prefix).unwrap(), digest);
        assert_eq!(TransactionRecord::decode(&bytes).unwrap().encode().unwrap().as_ref(), bytes.as_slice());
    }
}

#[test]
fn direct_tx_wire_encoder_matches_prost_record_fields_byte_for_byte() {
    use rtdb_storage_encoding::{
        id::{EntityId, TableRef},
        list_value::ListValue,
        logical::TimeUnit,
        ordered::StructFields,
        value::Value,
    };
    use rtdb_value::time::Interval;

    let mut fast_cells = StructFields::new();
    fast_cells.insert("_id".into(), Value::Binary(vec![1, 2, 3, 4]));
    fast_cells.insert("a_null".into(), Value::Null);
    fast_cells.insert("b_bool".into(), Value::Bool(true));
    fast_cells.insert("c_i64".into(), Value::I64(-987654321));
    fast_cells.insert("d_u64".into(), Value::U64(42));
    fast_cells.insert("e_f64".into(), Value::F64(3.25));
    fast_cells.insert("f_utf8".into(), Value::Utf8("hello-world".into()));
    fast_cells.insert("g_bin".into(), Value::Binary(vec![0xaa, 0xbb]));
    fast_cells.insert("h_fixed".into(), Value::FixedSizeBinary(vec![7; 16]));
    fast_cells.insert("i_ts_utc".into(), Value::instant(1_700_000_000_000_000, TimeUnit::Microsecond, "UTC"));
    fast_cells.insert("j_ts_local".into(), Value::timestamp(1000, TimeUnit::Millisecond, None).unwrap());
    fast_cells.insert("k_units_empty".into(), Value::List(ListValue::from_binary_slices(std::iter::empty())));
    fast_cells.insert("l_units_small".into(), Value::List(ListValue::from_binary_slices([b"u1".as_slice(), b"u2".as_slice()].into_iter())));
    fast_cells.insert("m_units_large".into(), Value::List(ListValue::from_binary_slices([b"a".as_slice(), b"b".as_slice(), b"c".as_slice()].into_iter())));

    let mut fallback_cells = StructFields::new();
    fallback_cells.insert("_id".into(), Value::Uuid([9; 16]));
    fallback_cells.insert("nested".into(), Value::Struct(StructFields::from([("x".into(), Value::I32(-7))])));

    let effects = vec![
        Effect::Put {
            table: TableRef::new("app", "orders"),
            valid: Interval::from_micros(100, i64::MAX).unwrap(),
            cells: fast_cells,
        },
        Effect::Put {
            table: TableRef::new("app", "nested"),
            valid: Interval::ALL,
            cells: fallback_cells,
        },
        Effect::Delete {
            table: TableRef::new("app", "orders"),
            id: EntityId::Binary(vec![5, 6]),
            valid: Interval::from_micros(-10, 50).unwrap(),
            units: [b"del-u1".to_vec()].into_iter().collect(),
        },
        Effect::Erase {
            table: TableRef::new("public", "raw"),
            id: EntityId::String("gone".into()),
        },
    ];
    let mut tx = record(effects.clone(), Metadata::default());
    tx.receipt_namespace = Some([0x33; 32]);
    tx.receipt_units = [b"ru1".to_vec(), b"ru2".to_vec()].into_iter().collect();
    tx.ended_labels = [b"lbl-a".to_vec()].into_iter().collect();
    tx.dated_units = vec![rtdb_query::erase::dated_work::DatedUnitAdmission::from_committed(
        KeyId::of(b"del-u1"),
        tx.receipt.basis.database,
        tx.receipt.timed_cut(),
        Timestamp(1234),
    )];
    tx.request = Some(crate::family::request::RecordedRequest::order(vec![0x11, 0x22, 0x33]));
    tx.adapter_frame = Some(vec![0x44, 0x55]);

    let prost_encode = |r: &ResolvedTransact| {
        let message = record_fields(r, true).unwrap();
        let (length, write) = receipt_writer(&r.receipt, false).unwrap();
        recorded::encode_record(&r.fingerprint, length, message.encoded_len(), write, |mut bytes| {
            message.encode(&mut bytes).ok()?;
            Some(bytes)
        }).unwrap()
    };

    let direct = wire_encode::encode_tx_direct(&tx).unwrap();
    let prost_bytes = prost_encode(&tx);
    assert_eq!(direct, prost_bytes, "wire_encode::encode_tx_direct must match prost::Message::encode byte-for-byte");
    let expected: [u8; 32] = Sha256::digest(&prost_bytes).into();
    assert_eq!(wire_encode::digest_tx(&tx, Sha256::new()).unwrap(), expected);
    tx.request = None;
    assert_eq!(wire_encode::digest_tx(&tx, Sha256::new()).unwrap_err().code, wire_encode::encode_tx_direct(&tx).unwrap_err().code);

    let clean = record(effects, Metadata::default());
    let clean_direct = wire_encode::encode_tx_direct(&clean).unwrap();
    let clean_prost = prost_encode(&clean);
    assert_eq!(clean_direct, clean_prost);
    let TransactionRecord::Tx(roundtripped) = TransactionRecord::decode(&clean_direct).unwrap();
    assert_eq!(roundtripped.effects, clean.effects);
}
