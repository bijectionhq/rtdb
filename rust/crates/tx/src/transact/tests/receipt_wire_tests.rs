use super::*;

#[test]
fn only_a_certain_selected_history_miss_is_an_empty_receipt() {
    let answer = receipt(b"present");
    assert_eq!(optional_receipt(Ok(answer.clone())), Ok(Some(answer)));
    let missing = unknown_receipt();
    assert_eq!(optional_receipt::<Receipt>(Err(missing.clone())), Ok(None));
    let elsewhere = Anomaly::from_code(missing.code.public_code(), "Another record is absent");
    for refusal in [missing.with_prior_use_unknown(), elsewhere, super::super::receipts::conflicting_key()] {
        assert_eq!(optional_receipt::<Receipt>(Err(refusal.clone())), Err(refusal));
    }
}

#[test]
fn covered_transaction_requires_the_original_database_and_mapped_version() {
    let mut decision = receipt(b"covered");
    assert!(decision.original_at([7; 16], 3));
    assert!(!decision.original_at([8; 16], 3));
    assert!(!decision.original_at([7; 16], 5));
    decision.replayed = true;
    assert!(!decision.original_at([7; 16], 3));
}

#[test]
fn terminal_publication_intent_requires_recorded_adapter_evidence() -> Result<()> {

    let mut native = stored(&[4; 16]);
    native.receipt_namespace = None;
    let bytes = native.encode()?;
    let mut message = rtdb_tx_contract::proto::StoredReceipt::decode(bytes.as_slice()).unwrap();
    for intent in [[0; 32], [7; 32]] {
        native.publication_intent = Some(intent);
        assert!(native.encode().is_err());
        message.publication_intent = Some(intent.to_vec());
        let error = StoredReceipt::decode(&message.encode_to_vec(), native.anchor).unwrap_err();
        assert_eq!(error.code, invalid_record().code);
        assert!(error.prior_use_unknown());
    }
    Ok(())
}

#[test]
fn a_stored_receipt_survives_its_row_encoding() {
    let original = stored(&[4; 16]);
    let decoded = StoredReceipt::decode(&original.encode().unwrap(), original.anchor).unwrap();
    assert_eq!(decoded.receipt, original.receipt);
    assert!(decoded.fingerprint == [9; 32]);
    assert_eq!(decoded.receipt_namespace, Some([1; 32]));
}

#[test]
fn request_local_answers_never_enter_a_record_or_a_retained_row() {
    use rtdb_submit::submit::{Evidence, GlobalRef, Guard, Refusal};

    let row = stored(&[4; 16]);
    assert!(!row.receipt.is_request_local());
    let mut replay = row.clone();
    replay.receipt = replay.receipt.into_replay();
    assert_eq!(replay.receipt, Receipt { replayed: true, ..row.receipt.clone() });
    assert_eq!(replay.receipt.clone().into_replay(), replay.receipt);
    let mut guarded = row.clone();
    guarded.receipt.reservation_guard = Some(Guard::Global {
        record: GlobalRef::Named(vec![1]), generation: rtdb_storage_encoding::coord::Version(3),
    });
    let mut unrecorded = row;
    unrecorded.receipt.adapter = Some(Evidence::Unrecorded(Refusal::KeyConflict));
    for local in [replay, guarded, unrecorded] {
        assert!(local.receipt.is_request_local());
        assert!(!local.receipt.original_at([7; 16], 3));
        assert!(super::super::outcome::receipt_writer(&local.receipt, false).is_err());
        assert!(local.encode().unwrap_err().prior_use_unknown());
    }
}

#[test]
fn receipt_origins_have_one_encoding_and_cannot_be_replaced() -> Result<()> {

    let mut row = stored(&[4; 16]);
    for (position, micros) in [(0, i64::MIN), (127, -1), (128, 0), (u64::MAX, i64::MAX)] {
        row.receipt.basis = Basis::new([7; 16], position);
        row.receipt.system_time = Timestamp(micros);
        row.receipt.erasure = Some(Timestamp(micros));
        let expected = super::super::outcome::receipt(&row.receipt)?.encode_to_vec();
        let (length, write) = super::super::outcome::receipt_writer(&row.receipt, true)?;
        assert_eq!(length, expected.len());
        assert_eq!(write(Vec::new()).unwrap(), expected);
        let (origin, answer) = super::super::recorded::Origin::split(&expected).unwrap();
        assert_eq!(origin.key, row.receipt.key.as_bytes());
        assert_eq!((origin.database, origin.position, origin.time), ([7; 16], position, micros));
        for n in 0..expected.len() - answer.len() {
            assert!(super::super::recorded::Origin::split(&expected[..n]).is_none());
        }
        let reopened = StoredReceipt::decode(&row.encode()?, row.anchor)?;
        assert_eq!(reopened.receipt, row.receipt);
        for extra in [[10, 0], [18, 0], [24, 0], [34, 0], [40, 0], [48, 0], [74, 1]] {
            let mut repeated = expected.clone();
            repeated.extend_from_slice(&extra);
            assert!(super::super::outcome::receipt_of(&repeated).is_err());
        }
        let (_, after) = rtdb_storage_encoding::submessage::split(answer, 34).unwrap();
        assert_eq!(after[0], 48);
        for marker in [0, 1, 2] {
            let mut flagged = expected.clone();
            let boundary = expected.len() - after.len();
            flagged.insert(boundary, 40);
            flagged.insert(boundary + 1, marker);
            assert!(super::super::outcome::receipt_of(&flagged).is_err());
        }
        let mut redundant = expected;
        assert!(redundant[1] < 128);
        redundant[1] |= 128;
        redundant.insert(2, 0);
        assert!(super::super::outcome::receipt_of(&redundant).is_err());
    }
    Ok(())
}

#[test]
fn each_receipt_body_has_the_single_outer_encoding_written_by_its_schema() -> Result<()> {

    let mut original = applied_row(&[4; 16]);
    for namespace in [None, Some([5; 32])] {
        for intent in [None, Some([7; 32])] {
            original.receipt_namespace = namespace;
            original.publication_intent = intent;
            let schema = rtdb_tx_contract::proto::StoredReceipt {
                receipt: Some(super::super::outcome::receipt(&original.receipt)?),
                fingerprint: Some(original.fingerprint.to_vec()),
                receipt_namespace: namespace.map(|value| value.to_vec()),
                publication_intent: intent.map(|value| value.to_vec()),
            };
            let bytes = original.encode()?;
            assert_eq!(bytes, schema.encode_to_vec());
            let reopened = StoredReceipt::decode(&bytes, original.anchor)?;
            assert_eq!(reopened.receipt, original.receipt);
            assert_eq!(reopened.fingerprint, original.fingerprint);
            assert_eq!(reopened.receipt_namespace, namespace);
            assert_eq!(reopened.publication_intent, intent);
            for suffix in [&[18, 32][..], &[42, 32][..]] {
                let mut repeated_or_unknown = bytes.clone();
                repeated_or_unknown.extend_from_slice(suffix);
                repeated_or_unknown.extend_from_slice(&[0; 32]);
                assert!(StoredReceipt::decode(&repeated_or_unknown, original.anchor).is_err());
            }
        }
    }
    Ok(())
}

#[test]
fn frozen_stored_receipt_bytes_always_carry_their_fingerprint() -> Result<()> {

    let mut original = stored(&[4; 16]);
    original.receipt.erasure = None;
    let frozen = hex_bytes(concat!(
        "0a2f0a110004040404040404040404040404040404",
        "12140a10070707070707070707070707070707071003183c22020a00",
        "12200909090909090909090909090909090909090909090909090909090909090909",
        "1a200101010101010101010101010101010101010101010101010101010101010101",
    ));
    assert_eq!(original.encode()?, frozen);
    assert_eq!(StoredReceipt::decode(&frozen, original.anchor)?.receipt, original.receipt);
    let mut message = rtdb_tx_contract::proto::StoredReceipt::decode(frozen.as_slice()).unwrap();
    assert_eq!(message.receipt.as_ref().unwrap().key.as_deref(), Some(original.receipt.key.as_bytes()));
    assert_eq!(message.encode_to_vec(), frozen);
    for marker in [0, 1] {
        let mut flagged = frozen.clone();
        let end = 2 + usize::from(flagged[1]);
        flagged[1] += 2;
        flagged.insert(end, 40);
        flagged.insert(end + 1, marker);
        assert!(StoredReceipt::decode(&flagged, original.anchor).is_err());
    }
    let mut overlong = frozen.clone();
    overlong[1] |= 0x80;
    overlong.insert(2, 0);
    assert!(StoredReceipt::decode(&overlong, original.anchor).is_err());
    let mut reversed = frozen.clone();
    let fields = reversed.len() - 2 * 34;
    reversed[fields..].rotate_left(34);
    assert!(StoredReceipt::decode(&reversed, original.anchor).is_err());
    message.fingerprint = None;
    let fingerprintless = message.encode_to_vec();
    assert_eq!(StoredReceipt::decode(&fingerprintless, original.anchor).unwrap_err().code, invalid_record().code,
        "a body always carries its fingerprint: erasure redacts a receipt row whole, never a body's fingerprint alone");
    let redacted = super::super::receipts::Retained::<StoredReceipt>::Redacted { position: 3, system_time: Timestamp(30) };
    assert_eq!(redacted.body().unwrap_err().code, crate::ledger::retry_unverifiable(3).code,
        "a redacted row still occupies its key and answers neither a replay nor a conflict");
    Ok(())
}

/// M6: every stored-receipt answer is the one receipt rule of `judge_step::decide_receipt` (unrun).
#[test]
fn a_stored_receipt_answers_by_the_one_receipt_rule() -> Result<()> {
    use super::super::receipts::Retained;
    let stored = stored(&[4; 16]);
    let key = &stored.receipt.key;
    let retention = std::time::Duration::from_micros(100);
    let live = Retained::Body(stored.clone()).at_floor(key, retention, None);
    assert!(live.clone().body()?.compare(stored.fingerprint));
    assert!(!live.clone().body()?.compare([0; 32]));
    let undone = Retained::<StoredReceipt>::Redacted { position: 3, system_time: Timestamp(30) };
    assert_eq!(undone.clone().at_floor(key, retention, Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(129)))).body().unwrap_err().code,
        crate::ledger::retry_unverifiable(3).code);
    for row in [live, undone] {
        let expired = row.at_floor(key, retention, Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(130))));
        assert!(matches!(expired.at_floor(key, retention, Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(140)))), Retained::Expired { horizon: Timestamp(130) }));
    }
    assert!(Retained::Body(stored.clone()).at_floor(key, std::time::Duration::MAX, Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(i64::MAX)))).body().is_ok());
    Ok(())
}

#[test]
fn retry_compares_every_byte_in_the_requested_domain() {
    use super::super::receipts::{Retained, publication_step};
    use rtdb_query::judge::judge_step::ReceiptStep;

    let mut row = applied_row(b"same-key");
    row.fingerprint = [0; 32];
    row.publication_intent = None;
    assert!(row.compare([0; 32]));
    assert_eq!(publication_step(Some(Retained::Body(row.clone())), [0; 32]), ReceiptStep::KeyConflict);
    for index in 0..32 {
        let mut intent = row.fingerprint;
        intent[index] = 1;
        row.publication_intent = Some(intent);
        let row = StoredReceipt::decode(&row.encode().unwrap(), row.anchor).unwrap();
        assert!(!row.compare(intent));
        assert_eq!(publication_step(Some(Retained::Body(row.clone())), row.fingerprint), ReceiptStep::KeyConflict);
        assert_eq!(publication_step(Some(Retained::Body(row.clone())), intent), ReceiptStep::Replay(row.receipt));
    }
}

#[test]
fn the_same_publish_conflict_can_leave_different_stock_obligations() {
    use super::super::receipts::{Retained, publication_step};
    use rtdb_query::judge::judge_step::ReceiptStep;

    let mut row = applied_row(b"same-key");
    row.receipt_namespace = None;
    let intent = [2; 32];
    assert_eq!(publication_step(None, intent), ReceiptStep::Proceed);
    assert_eq!(publication_step(Some(Retained::Body(row.clone())), intent), ReceiptStep::KeyConflict);
    assert!(!row.consumed_publication());

    row.publication_intent = Some([1; 32]);
    assert_eq!(publication_step(Some(Retained::Body(row.clone())), intent), ReceiptStep::KeyConflict);
    assert!(row.consumed_publication());
    let cause = rtdb_submit::submit::Refusal::ClockExhausted;
    row.receipt.outcome = Outcome::Refused { error: super::super::adapter_resolve::recorded_refusal(&cause) };
    row.receipt.adapter = Some(rtdb_submit::submit::Evidence::Refused(cause));
    assert!(!row.consumed_publication());
    assert_eq!(publication_step(Some(Retained::Body(row.clone())), [1; 32]), ReceiptStep::Replay(row.receipt));

    let undone = Retained::Redacted { position: 3, system_time: Timestamp(30) };
    assert_eq!(publication_step(Some(undone), intent), ReceiptStep::RetryUnverifiable { position: 3 });
    assert_eq!(publication_step(Some(Retained::Expired { horizon: Timestamp(130) }), intent), ReceiptStep::KeyExpired);
}

#[test]
fn a_receipt_row_fills_every_declared_receipts_column_under_its_lookup_id() {
    let units = BTreeSet::from([b"subject-unit".to_vec(), b"tenant-unit".to_vec()]);
    let expected_key = test_key(&[4; 16]);
    let receipt = stored(expected_key.as_bytes());
    let row = receipt.row(&units).unwrap();
    let id = row.id();
    assert_eq!(id, receipt_id(Some([1; 32]), expected_key.as_bytes()));
    let EntityId::Binary(bytes) = &id else { panic!("a binary receipt id") };
    let address = bytes.as_ptr();
    let body_address = row.encoded.as_ptr();
    let cells = row.cells(id).unwrap();
    let Some(Value::Binary(bytes)) = cells.get("_id") else { panic!("a binary receipt id") };
    assert_eq!(bytes.as_ptr(), address);
    let restaged = receipt.row(&units).unwrap();
    let id = restaged.id();
    assert_eq!(cells.get("_id"), Some(&id.as_value()));
    assert_eq!(restaged.cells(id).unwrap(), cells);
    for column in receipts_columns().keys() {
        assert!(cells.contains_key(column), "missing {column}");
    }
    assert_eq!(cells.get(RECEIPT_NAMESPACE), Some(&Value::FixedSizeBinary(vec![1; 32])));
    assert_eq!(cells.get(RECEIPT_KEY), Some(&Value::Binary(expected_key.into_bytes())));
    assert!(matches!(cells.get(RECEIPT_BODY), Some(Value::Binary(_))));
    assert_eq!(crate::erased_units::row_units(cells.get(RECEIPT_UNITS)), units.iter().cloned().collect::<Vec<_>>(),
        "the receipt row attaches the units it depends on, so the family mask redacts it");
    let (anchor, namespace, key, body) = ReceiptRow::columns(&cells).unwrap();
    assert_eq!((anchor, namespace, key), (Place::Home, Some([1; 32]), test_key(&[4; 16]).as_bytes()));
    let Some(Value::Binary(stored_key)) = cells.get(RECEIPT_KEY) else { panic!("missing key") };
    assert!(std::ptr::eq(key, stored_key.as_slice()));
    let Some(Value::Binary(encoded)) = cells.get(RECEIPT_BODY) else { panic!("missing body") };
    assert!(std::ptr::eq(body, encoded.as_slice()));
    assert_eq!(body.as_ptr(), body_address);
}

#[test]
fn an_unarmable_receipt_does_not_expire_at_the_maximum_floor() {
    use super::super::receipts::Retained;
    let key = RetryIdentity::perpetual(vec![4; 16]).unwrap();
    let row = Retained::<StoredReceipt>::Redacted { position: 3, system_time: Timestamp(i64::MAX - 1) };
    let floor = Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(i64::MAX)));
    assert!(matches!(row.clone().at_floor(&key, std::time::Duration::from_micros(1), floor),
        Retained::Expired { horizon: Timestamp(i64::MAX) }));
    assert!(matches!(row.at_floor(&key, std::time::Duration::from_micros(2), floor),
        Retained::Redacted { position: 3, .. }));
}

#[test]
fn the_receipt_body_and_lookup_id_share_one_namespace() -> Result<()> {
    let mut body = stored(&[4; 16]);
    for namespace in [None, Some([1; 32]), Some([2; 32])] {
        body.receipt_namespace = namespace;
        let empty = BTreeSet::new();
        let row = body.row(&empty)?;
        let decoded = StoredReceipt::decode(&row.encoded, row.anchor)?;
        assert_eq!(row.namespace, decoded.receipt_namespace);
        assert_eq!(row.id(), receipt_id(namespace, body.receipt.key.as_bytes()));
    }
    Ok(())
}

#[test]
fn an_unscoped_receipt_row_has_a_null_namespace() {
    let key = test_key(&[4; 16]);
    let units = BTreeSet::new();
    let row = ReceiptRow { namespace: None, key: &key, encoded: vec![1], anchor: rtdb_storage_encoding::id::Place::Home, units: &units, decision: None };
    let id = row.id();
    assert_eq!(row.cells(id).unwrap().get(RECEIPT_NAMESPACE), Some(&Value::Null));
}

/// SHARD-v1 §11 F8 vectors: the lineage secret is `0x5a` × 32, the namespace `[1; 32]`, the key `attempt`, and the
/// anchor `place("", "acme")`.
#[test]
fn a_receipt_anchored_at_a_place_takes_that_place_s_id_and_iid_and_a_home_receipt_keeps_its_own() {
    use rtdb_storage_encoding::id::Place;
    let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    let keys = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
    let anchor = Place::At(keys.place("", &EntityId::String("acme".into())));
    assert_eq!(anchor, Place::At([0x15, 0xb7, 0x45, 0x9a]));
    let table = keys.table(&rtdb_fold_core::temporal::time_map::receipts_table());

    let home_vector = rtdb_fold_core::temporal::time_map::anchored_receipt_id(Place::Home, Some([1; 32]), b"attempt");
    assert_eq!(home_vector, receipt_id(Some([1; 32]), b"attempt"), "a home receipt keeps today's id");
    assert_eq!(home_vector, EntityId::Binary(hex_bytes("74e028198f06e88021d28ad647cbaec8")));
    assert_eq!(hex(&table.at(Place::Home, &home_vector).0), "efe9e50224e952ffd7133032632018de");
    assert_eq!(table.at(Place::Home, &home_vector), table.of(&home_vector));

    let anchored_vector = rtdb_fold_core::temporal::time_map::anchored_receipt_id(anchor, Some([1; 32]), b"attempt");
    assert_eq!(anchored_vector, EntityId::Binary(hex_bytes("74e028198f06e88021d28ad647cbaec815b7459a")));
    assert_eq!(&table.at(anchor, &anchored_vector).0[..4], &[0x15, 0xb7, 0x45, 0x9a]);

    let EntityId::Binary(prefix) = home_vector else { panic!("binary receipt id") };
    for width in [1, 2, 3, 5] {
        let mut malformed = prefix.clone();
        malformed.extend(vec![0; width]);
        assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(
            &malformed, Some([1; 32]), b"attempt",
        ), None);
    }

    let key = test_key(b"attempt");
    let units = BTreeSet::new();
    let row = |anchor| ReceiptRow { namespace: Some([1; 32]), key: &key, encoded: vec![1], anchor, units: &units, decision: None };
    let home = row(Place::Home);
    let anchored = row(anchor);
    assert_eq!(home.id(), receipt_id(Some([1; 32]), key.as_bytes()));
    assert_eq!(&table.at(anchor, &anchored.id()).0[..4], &[0x15, 0xb7, 0x45, 0x9a]);

    for row in [home, anchored] {
        let anchor = row.anchor;
        let id = row.id();
        let cells = row.cells(id).unwrap();
        let Some(Value::Binary(id)) = cells.get("_id") else { panic!("a binary _id") };
        assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(id, Some([1; 32]), key.as_bytes()),
            Some(anchor), "staging reads the anchor back from the row's _id");
    }
    assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(&[0; 16], Some([1; 32]), key.as_bytes()), None);
}
