use rtdb_unit_store::unit_store::UnitStore;
use rtdb_fold_core::temporal::time_map::{RECEIPT_BODY, RECEIPT_KEY, RECEIPT_NAMESPACE, RECEIPT_UNITS, receipt_id, receipts_columns};

use prost::Message as _;

use super::db_writer::{ReceiptRow, Version, visible};
use crate::family::request::{ANCHOR_CANONICAL, FENCE_LINEAGE_CANONICAL};
use crate::typed::derive::RowHistories;
use crate::valid_time::ValidTimeBound;

use super::*;

mod basis_reads;
mod pairs;
mod series_limit;
mod text_definitions;

fn test_key(bytes: &[u8]) -> RetryIdentity {
    if let Ok(key) = RetryIdentity::decode_ledger_bytes(bytes) {
        return key;
    }
    let mut payload = bytes.to_vec();
    if payload.len() < 16 {
        payload.resize(16, b'_');
    }
    RetryIdentity::perpetual(payload).unwrap()
}

fn receipt(key: &[u8]) -> Receipt {
    Receipt {
        key: test_key(key), basis: Basis::new([7; 16], 3), system_time: Timestamp(30), outcome: Outcome::Then,
        replayed: false, erasure: rtdb_history::erasure_time::legal_erase_by(Timestamp(30)),
        adapter: None, reservation_guard: None, admission: None, decision: None, cancelled_deadlines: Vec::new(),
    }
}

#[test]
fn only_a_certain_selected_history_miss_is_an_empty_receipt() {
    let answer = receipt(b"present");
    assert_eq!(optional_receipt(Ok(answer.clone())), Ok(Some(answer)));
    let missing = unknown_receipt();
    assert_eq!(optional_receipt::<Receipt>(Err(missing.clone())), Ok(None));
    let elsewhere = Anomaly::from_code(missing.kind.code(), "Another record is absent");
    for refusal in [missing.with_prior_use_unknown(), elsewhere, super::receipts::conflicting_key()] {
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

fn stored(key: &[u8]) -> StoredReceipt {
    StoredReceipt {
        receipt: receipt(key), fingerprint: [9; 32], receipt_namespace: Some([1; 32]), publication_intent: None,
        anchor: Default::default(),
    }
}

fn applied_row(key: &[u8]) -> StoredReceipt {
    use rtdb_typed::submit::{Branch, Evidence};

    let mut row = stored(key);
    row.receipt.adapter = Some(Evidence::Applied {
        head: super::outcome::evidence_head(row.receipt.timed_cut()),
        branch: Branch::Primary, batch_digest: [3; 32],
        adds: Vec::new(), condition_adds: Vec::new(), row_deadlines: Vec::new(), cancelled: Vec::new(),
        erasures: Vec::new(), fit_denials: Vec::new(), fences: Vec::new(),
    });
    row
}

#[test]
fn terminal_publication_intent_requires_recorded_adapter_evidence() -> Result<()> {

    let mut native = stored(&[4; 16]);
    native.receipt_namespace = None;
    let bytes = native.encode()?;
    let mut message = crate::family::proto::StoredReceipt::decode(bytes.as_slice()).unwrap();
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
    use rtdb_typed::submit::{Evidence, GlobalRef, Guard, Refusal};

    let row = stored(&[4; 16]);
    assert!(!row.receipt.is_request_local());
    let mut replay = row.clone();
    replay.receipt = replay.receipt.into_replay();
    assert_eq!(replay.receipt, Receipt { replayed: true, ..row.receipt.clone() });
    assert_eq!(replay.receipt.clone().into_replay(), replay.receipt);
    let mut guarded = row.clone();
    guarded.receipt.reservation_guard = Some(Guard::Global {
        record: GlobalRef::Named(vec![1]), generation: rtdb_value::coord::Version(3),
    });
    let mut unrecorded = row;
    unrecorded.receipt.adapter = Some(Evidence::Unrecorded(Refusal::KeyConflict));
    for local in [replay, guarded, unrecorded] {
        assert_eq!(local.receipt.clone().into_answer(), local.receipt);
        assert!(local.receipt.is_request_local());
        assert!(!local.receipt.original_at([7; 16], 3));
        assert!(super::outcome::receipt_writer(&local.receipt, false).is_err());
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
        let expected = super::outcome::receipt(&row.receipt)?.encode_to_vec();
        let (length, write) = super::outcome::receipt_writer(&row.receipt, true)?;
        assert_eq!(length, expected.len());
        assert_eq!(write(Vec::new()).unwrap(), expected);
        let (origin, answer) = super::recorded::Origin::split(&expected).unwrap();
        assert_eq!(origin.key, row.receipt.key.as_bytes());
        assert_eq!((origin.database, origin.position, origin.time), ([7; 16], position, micros));
        for n in 0..expected.len() - answer.len() {
            assert!(super::recorded::Origin::split(&expected[..n]).is_none());
        }
        let reopened = StoredReceipt::decode(&row.encode()?, row.anchor)?;
        assert_eq!(reopened.receipt, row.receipt);
        for extra in [[10, 0], [18, 0], [24, 0], [34, 0], [40, 0], [48, 0], [74, 1]] {
            let mut repeated = expected.clone();
            repeated.extend_from_slice(&extra);
            assert!(super::outcome::receipt_of(&repeated).is_err());
        }
        let (_, after) = rtdb_value::submessage::split(answer, 34).unwrap();
        assert_eq!(after[0], 48);
        for marker in [0, 1, 2] {
            let mut flagged = expected.clone();
            let boundary = expected.len() - after.len();
            flagged.insert(boundary, 40);
            flagged.insert(boundary + 1, marker);
            assert!(super::outcome::receipt_of(&flagged).is_err());
        }
        let mut redundant = expected;
        assert!(redundant[1] < 128);
        redundant[1] |= 128;
        redundant.insert(2, 0);
        assert!(super::outcome::receipt_of(&redundant).is_err());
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
            let schema = crate::family::proto::StoredReceipt {
                receipt: Some(super::outcome::receipt(&original.receipt)?),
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

#[tokio::test]
async fn ordered_admission_bytes_stay_with_application_events_after_replay() -> Result<()> {
    use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};
    use rtdb_format::event::EventAdmission;
    use rtdb_value::{admission::{ClientAdmissionTag}, schema::{Framed, Schema}};
    use rtdb_domain::admission::{AuthorityPosition, PermitOrigin, PermitProvenance, WriteAdmission};
    use rtdb_domain::{
        names::CellName, tenant::TenantSelector,
    };

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([4; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, memory);
    let table = TableRef::new("public", "docs");
    let mut request = native_request(&[8; 16]);
    request.then.rows = vec![RowEffect::Put { table: table.clone(), rows: vec![Row {
        id: EntityId::String("a".into()), valid: None,
        cells: StructFields::from([("body".to_owned(), Cell::Value(Value::Utf8("value".into())))]),
    }], if_absent: false }];
    let tag = ClientAdmissionTag::from_versioned(1, &[0xff, 0, 0xfe])?;
    let realm = CellName::try_from("cell".to_owned())?;
    let provenance = PermitProvenance::recorded(&realm, PermitProvenance::VERSION,
        AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 12)?,
        PermitOrigin::Configured { actor: TenantSelector::Local { realm: realm.clone(), subject: "writer".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, grant: [3; 32] },
    )?;
    let encoded = |client_tag| EventAdmission::from_encoded(&rtdb_wire::admission::encode_write_admission(&WriteAdmission {
        provenance: provenance.clone(), client_tag,
    }));
    let admission = encoded(Some(tag.clone()))?;
    request = request.with_client_admission_tag(Some(tag)).with_permit_provenance(Some(provenance.clone()))?;
    assert_eq!(request.write_admission.as_ref(), Some(&admission));
    let unattached = rtdb_history::Entry::single(&admission)?;
    assert!(EntryBatch::read(&unattached).is_err());
    let authority = WriteAuthority { receipt_namespace: [9; 32], labels: None };
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    let predecessor = state.cut();
    let mut reads = ReadSet::empty(predecessor);
    let mut budget = read_admission(4 << 20)?;
    let append = loop {
        match state.resolve_scoped(&request, &reads, 1, Timestamp(20), &[], &claims, authority)? {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), &buffers, &keys, predecessor, &mut budget).await?)?,
            Resolved::Decided(append) => {
                let event = append.write().tables()[&table].batch().unwrap().view().read_event(0)?;
                assert_eq!(event.admission.as_ref(), Some(&admission));
                let TransactionRecord::Tx(decided) = append.record();
                assert_eq!(decided.receipt().admission.as_ref(), Some(&admission), "the writer releases what it committed");
                break append;
            }
            _ => panic!("the ordered write must stage its event"),
        }
    };
    let entry = append.entry()?;
    let stripped = entry.sections().iter().filter(|section| section.family() != EventAdmission::NAME);
    let missing = rtdb_history::Entry::new(stripped.clone().cloned().collect())?;
    assert!(EntryBatch::read(&missing).is_err());
    for substituted in [encoded(None)?, encoded(Some(ClientAdmissionTag::from_versioned(1, &[])?))?] {
        let changed = rtdb_history::Entry::new(stripped.clone().cloned()
            .chain(std::iter::once(Framed::encode(&substituted)?)).collect())?;
        assert!(EntryBatch::read(&changed).is_err());
    }
    let Some(EntryBatch::Application(record)) = EntryBatch::read(&entry)? else {
        panic!("expected the committed application record");
    };
    let basis = record.receipt().basis;
    assert!(record.dated_units().is_empty());
    assert_eq!(crate::log_entry::tx_continuing_hints(&record, basis)?.time,
        crate::log_entry::sections_facts(&entry, basis)?.0);
    for other in [Basis::new([5; 16], basis.position()), Basis::new(basis.database_id(), basis.position() + 1)] {
        assert!(crate::log_entry::tx_continuing_hints(&record, other).is_err());
        assert!(crate::log_entry::sections_facts(&entry, other).is_err());
    }
    let staged = state.apply_staged(1, TransactionRecord::Tx(record))?.staged.unwrap();
    assert_eq!(staged.tables()[&table].batch().unwrap().view().read_event(0)?.admission.as_ref(), Some(&admission));
    assert!(staged.tables()[&receipts_table()].batch().unwrap().view().read_event(0)?.admission.is_none());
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
    let mut message = crate::family::proto::StoredReceipt::decode(frozen.as_slice()).unwrap();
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
    let redacted = super::receipts::Retained::<StoredReceipt>::Redacted { position: 3, system_time: Timestamp(30) };
    assert_eq!(redacted.body().unwrap_err().code, crate::ledger::retry_unverifiable(3).code,
        "a redacted row still occupies its key and answers neither a replay nor a conflict");
    Ok(())
}

/// M6: every stored-receipt answer is the one receipt rule of `judge_step::decide_receipt` (unrun).
#[test]
fn a_stored_receipt_answers_by_the_one_receipt_rule() -> Result<()> {
    use super::receipts::Retained;
    let stored = stored(&[4; 16]);
    let key = &stored.receipt.key;
    let retention = std::time::Duration::from_micros(100);
    let live = Retained::Body(stored.clone()).at_floor(key, retention, None);
    assert!(live.clone().body()?.compare(stored.fingerprint));
    assert!(!live.clone().body()?.compare([0; 32]));
    let undone = Retained::<StoredReceipt>::Redacted { position: 3, system_time: Timestamp(30) };
    assert_eq!(undone.clone().at_floor(key, retention, Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(Timestamp(129)))).body().unwrap_err().code,
        crate::ledger::retry_unverifiable(3).code);
    for row in [live, undone] {
        let expired = row.at_floor(key, retention, Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(Timestamp(130))));
        assert!(matches!(expired.at_floor(key, retention, Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(Timestamp(140)))), Retained::Expired { horizon: Timestamp(130) }));
    }
    assert!(Retained::Body(stored.clone()).at_floor(key, std::time::Duration::MAX, Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(Timestamp(i64::MAX)))).body().is_ok());
    Ok(())
}

#[test]
fn retry_compares_every_byte_in_the_requested_domain() {
    use super::receipts::{Retained, publication_step};
    use rtdb_typed::judge::judge_step::ReceiptStep;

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
    use super::receipts::{Retained, publication_step};
    use rtdb_typed::judge::judge_step::ReceiptStep;

    let mut row = applied_row(b"same-key");
    row.receipt_namespace = None;
    let intent = [2; 32];
    assert_eq!(publication_step(None, intent), ReceiptStep::Proceed);
    assert_eq!(publication_step(Some(Retained::Body(row.clone())), intent), ReceiptStep::KeyConflict);
    assert!(!row.consumed_publication());

    row.publication_intent = Some([1; 32]);
    assert_eq!(publication_step(Some(Retained::Body(row.clone())), intent), ReceiptStep::KeyConflict);
    assert!(row.consumed_publication());
    let cause = rtdb_typed::submit::Refusal::ClockExhausted;
    row.receipt.outcome = Outcome::Refused { error: super::adapter_resolve::recorded_refusal(&cause) };
    row.receipt.adapter = Some(rtdb_typed::submit::Evidence::Refused(cause));
    assert!(!row.consumed_publication());
    assert_eq!(publication_step(Some(Retained::Body(row.clone())), [1; 32]), ReceiptStep::Replay(row.receipt));

    let undone = Retained::Redacted { position: 3, system_time: Timestamp(30) };
    assert_eq!(publication_step(Some(undone), intent), ReceiptStep::RetryUnverifiable { position: 3 });
    assert_eq!(publication_step(Some(Retained::Expired { horizon: Timestamp(130) }), intent), ReceiptStep::KeyExpired);
}

#[test]
fn frozen_fence_families_keep_their_descriptor_ids() {
    use rtdb_fold_persisted::history::{FenceEdits, FenceFloors};
    use rtdb_value::schema::Schema;

    assert_eq!(FenceEdits::ID.0.as_slice(), hex_bytes("cfe47897661854eae22ed0dce43b35762bfbd6b87c50a3d63203eb7cacb95144"));
    assert_eq!(FenceFloors::ID.0.as_slice(), hex_bytes("0b4c7c026411b7a1da853dfc79ecdec7e2e0ce16ee9a18ed5b480d990855d38e"));
}

#[test]
fn a_receipt_row_fills_every_declared_receipts_column_under_its_lookup_id() {
    let units = BTreeSet::from([b"subject-unit".to_vec(), b"tenant-unit".to_vec()]);
    let expected_key = test_key(&[4; 16]);
    let row = stored(expected_key.as_bytes()).row(&units).unwrap();
    let id = row.id();
    assert_eq!(id, receipt_id(Some([1; 32]), expected_key.as_bytes()));
    let cells = row.cells();
    assert_eq!(cells.get("_id"), Some(&id.as_value()));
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
}

#[test]
fn an_unarmable_receipt_does_not_expire_at_the_maximum_floor() {
    use super::receipts::Retained;
    let key = RetryIdentity::perpetual(vec![4; 16]).unwrap();
    let row = Retained::<StoredReceipt>::Redacted { position: 3, system_time: Timestamp(i64::MAX - 1) };
    let floor = Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(Timestamp(i64::MAX)));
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
        let row = body.row(&BTreeSet::new())?;
        let decoded = StoredReceipt::decode(&row.encoded, row.anchor)?;
        assert_eq!(row.namespace, decoded.receipt_namespace);
        assert_eq!(row.id(), receipt_id(namespace, body.receipt.key.as_bytes()));
    }
    Ok(())
}

#[test]
fn an_unscoped_receipt_row_has_a_null_namespace() {
    let row = ReceiptRow { namespace: None, key: test_key(&[4; 16]), encoded: vec![1], anchor: rtdb_value::id::Place::Home, units: BTreeSet::new(), admission: None, decision: None };
    assert_eq!(row.cells().get(RECEIPT_NAMESPACE), Some(&Value::Null));
}

/// SHARD-v1 §11 F8 vectors: the lineage secret is `0x5a` × 32, the namespace `[1; 32]`, the key `attempt`, and the
/// anchor `place("", "acme")`.
#[test]
fn a_receipt_anchored_at_a_place_takes_that_place_s_id_and_iid_and_a_home_receipt_keeps_its_own() {
    use rtdb_value::id::Place;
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
    let row = |anchor| ReceiptRow { namespace: Some([1; 32]), key: key.clone(), encoded: vec![1], anchor, units: BTreeSet::new(), admission: None, decision: None };
    let home = row(Place::Home);
    let anchored = row(anchor);
    assert_eq!(home.id(), receipt_id(Some([1; 32]), key.as_bytes()));
    assert_eq!(&table.at(anchor, &anchored.id()).0[..4], &[0x15, 0xb7, 0x45, 0x9a]);

    for row in [home, anchored] {
        let anchor = row.anchor;
        let cells = row.cells();
        let Some(Value::Binary(id)) = cells.get("_id") else { panic!("a binary _id") };
        assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(id, Some([1; 32]), key.as_bytes()),
            Some(anchor), "staging reads the anchor back from the row's _id");
    }
    assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(&[0; 16], Some([1; 32]), key.as_bytes()), None);
}

/// What the record of an ordinary transaction under `key` keeps of its request.
fn native_request(key: &[u8]) -> GuardedWrite {
    GuardedWrite {
        key: test_key(key), require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(),
        otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None,
        anchor: Place::Home,
    }
}

fn request(key: &[u8]) -> RecordedRequest { RecordedRequest::refused(&native_request(key)).unwrap() }

fn hex_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap()).collect()
}

#[test]
fn transaction_entries_use_one_schema_and_refuse_a_retired_descriptor() -> Result<()> {
    use rtdb_fold_persisted::sections::TxBatch;
    use rtdb_history::Entry;
    use rtdb_value::schema::{Framed, Schema, SchemaId};

    // The TxBatch descriptor immediately preceding the joint P9 and P11 cutover.
    let retired = SchemaId(hex_bytes("cbaad68599c979eca83d87810b36a3e6d9212cba88d06d5bc51e111a42cb7264").try_into().unwrap());
    let put = Effect::Delete { table: TableRef::new("app", "rows"), id: EntityId::Integer(1), valid: Interval::ALL, units: Default::default() };
    for effects in [vec![], vec![put]] {
        let tx = ResolvedTransact {
            receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
            fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), receipt_namespace: None,
            effects: effects.clone(), admitted_at: Timestamp(30), census_moment: Timestamp(30),
            request: Some(request(b"key")), adapter_frame: None, write_admission: None, reaction_retirements: None,
            opened: Default::default(), appended: None,
        };
        let record = TransactionRecord::Tx(tx);
        let plain = Entry::single(&TxBatch { payload: record.encode()?.to_vec(), objects: Vec::new() })?;
        let entry = record.entry(&MetadataSections::default())?;
        assert_eq!(entry.encode()?, plain.encode()?);
        let [batch] = entry.sections() else { panic!("expected exactly one batch") };
        assert_eq!((batch.family(), batch.schema()), (TxBatch::NAME, TxBatch::ID));
        let Some(EntryBatch::Application(decoded)) = EntryBatch::read(&entry)? else {
            panic!("expected an application batch");
        };
        assert_eq!(decoded.effects(), effects.as_slice());

        let old_entry = Entry::new(vec![Framed::from_parts(batch.family().into(), retired, batch.bytes().to_vec())])?;
        assert_eq!(EntryBatch::read(&old_entry).unwrap_err().code, rtdb_value::errors::BEHIND_SCHEMA);
    }
    Ok(())
}

#[test]
fn a_trust_batch_opens_its_exact_singleton_bytes_as_an_untimed_observation() -> Result<()> {
    use rtdb_fold_persisted::history::TrustRevocations;
    use rtdb_fold_persisted::sections::TxBatch;
    use rtdb_history::{Entry, frame_header::ContinuingTime};
    use rtdb_value::{schema::Schema};
    use rtdb_domain::{principal_revocation::TerminalPrincipalRevocation};

    let row = TerminalPrincipalRevocation::new("cell".into(), [1; 32], uuid::Uuid::from_bytes([2; 16]))?;
    let edit = TrustRevocations::new(vec![row])?.unwrap();
    let entry = trust_only_entry(&edit)?;
    let [section] = entry.sections() else { panic!("expected one trust batch section"); };
    assert_eq!((section.family(), section.schema()), (TxBatch::NAME, TxBatch::ID));
    assert_eq!(section.bytes(), hex_bytes(concat!(
        "1a40623e1a3c0a3a0a0463656c6c1220",
        "0101010101010101010101010101010101010101010101010101010101010101",
        "1a1002020202020202020202020202020202",
    )).as_slice());
    let wrong_id = rtdb_value::schema::SchemaId([0x42; 32]);
    let wrong = Entry::new(vec![rtdb_value::schema::Framed::from_parts(
        TxBatch::NAME.into(), wrong_id, section.bytes().to_vec(),
    )])?;
    assert_eq!(EntryBatch::read(&wrong).unwrap_err().code, rtdb_value::errors::BEHIND_SCHEMA);
    assert!(matches!(EntryBatch::read(&entry)?, Some(EntryBatch::Trust(observed)) if observed == edit));
    assert!(is_trust_only_entry(&entry)?);
    assert!(matches!(crate::log_entry::sections_facts(&entry, Basis::new([1; 16], 1))?.0, ContinuingTime::Untimed));

    let extra = Entry::single(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 })?;
    let mixed = Entry::new(entry.sections().iter().chain(extra.sections()).cloned().collect())?;
    assert_eq!(EntryBatch::read(&mixed).unwrap_err().code, invalid_record().code);
    assert_eq!(is_trust_only_entry(&mixed).unwrap_err().code, invalid_record().code);
    Ok(())
}

#[test]
fn a_transaction_and_its_dedicated_turn_end_share_one_continuing_entry() -> Result<()> {
    use rtdb_fold_persisted::sections::TxBatch;
    use rtdb_format::log_record::{ContinuingRecord as Record, reservation::{ReservationEvent, ReservationRecord}};
    use rtdb_history::Entry;

    let tx = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), receipt_namespace: None,
        effects: Vec::new(), admitted_at: Timestamp(30), census_moment: Timestamp(30),
        request: Some(request(b"key")), adapter_frame: None, write_admission: None, reaction_retirements: None,
        opened: Default::default(), appended: None,
    };
    let payload = TransactionRecord::Tx(tx).encode()?.to_vec();
    let sections = Entry::single(&TxBatch { payload, objects: Vec::new() })?;
    let record = Record::Reservation(ReservationRecord { sequence: 12, event: ReservationEvent::Ended });
    {
        use rtdb_value::schema::Schema;
        let standalone = crate::log_entry::encode_continuing(&record, &Entry::default())?;
        let envelope = Entry::try_decode(&standalone)?;
        let mut extra = standalone.clone();
        extra.extend_from_slice(&[16, 0]);
        assert_eq!(crate::log_entry::decode_continuing(&extra).unwrap_err().code, rtdb_history::errors::INVALID_ENTRY);
        let section = envelope.section(ReservationRecord::NAME).unwrap();
        assert_eq!(section.schema().0, *b"RTDB dedicated turn section v1\0\0");
        assert_eq!(section.bytes(), b"\x08\x0c\x1a\x00");
        assert_eq!(crate::log_entry::decode_continuing(&standalone)?, (record.clone(), Entry::default()));
        assert_eq!(ReservationRecord::try_decode(b"\x08\x00\x1a\x00").unwrap_err().code,
            rtdb_format::errors::INVALID_LOG_ENVELOPE);
    }
    let bytes = crate::log_entry::encode_continuing(&record, &sections)?;
    let (decoded, transaction_sections) = crate::log_entry::decode_continuing(&bytes)?;
    assert_eq!(decoded, record);
    assert_eq!(transaction_sections, sections);
    let lapse = Record::Reservation(ReservationRecord { sequence: 12, event: ReservationEvent::Lapsed });
    assert!(crate::log_entry::encode_continuing(&lapse, &sections).is_err());
    Ok(())
}

#[test]
fn an_anchored_request_carries_its_anchor_in_its_canonical_encoding_and_a_home_request_keeps_its_bytes() {
    use rtdb_value::id::Place;
    let home = GuardedWrite {
        key: test_key(&[4; 16]), require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(), otherwise: Effects::default(),
        requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None, anchor: Place::Home,
    };
    let bytes = home.canonical_request().unwrap();
    assert_eq!(bytes.as_bytes(), crate::family::request::guarded_write(&home).encode_to_vec().as_slice(),
        "a home request's canonical bytes are its message");
    assert_eq!(RecordedRequest::refused(&home).unwrap().anchor(), Place::Home);

    let anchored = GuardedWrite { anchor: Place::At([0x15, 0xb7, 0x45, 0x9a]), ..home.clone() };
    let canonical = anchored.canonical_request().unwrap();
    assert!(canonical.as_bytes().ends_with(bytes.as_bytes()));
    assert_ne!(canonical, bytes, "the anchor is part of what the request's digest covers");
    assert_ne!(anchored.logical_sha256().unwrap(), home.logical_sha256().unwrap());
    assert_eq!(RecordedRequest::refused(&anchored).unwrap().anchor(), anchored.anchor);
    let decoded = canonical.decode().unwrap();
    assert_eq!(decoded.anchor, anchored.anchor);
    assert_eq!(decoded.key, anchored.key);
    assert_eq!(bytes.decode().unwrap().anchor, Place::Home);

    let truncated = &canonical.as_bytes()[..canonical.as_bytes().len() - bytes.as_bytes().len() - 1];
    assert!(GuardedWrite::decode_canonical_request(truncated).is_err());
}

#[test]
fn no_canonical_message_begins_with_the_anchor_tag_s_first_byte() {
    let request = request_value(vec![4; 16]);
    let message = crate::family::request::guarded_write(&request);
    assert_eq!(message.encode_to_vec()[0], 0x0a, "the key, field 1 as bytes, is encoded first");
    assert_eq!(ANCHOR_CANONICAL[0] & 7, 7, "the anchor tag's first byte names wire type 7, which no protobuf key takes");
    assert!(crate::family::proto::RequestKey::decode(ANCHOR_CANONICAL).is_err());
}

fn request_value(key: Vec<u8>) -> GuardedWrite {
    use rtdb_typed::submit::{Mutation, Submit};
    use rtdb_typed::model::TableName;
    let table = TableRef::new("public", "docs");
    let cells = StructFields::from([
        ("z".to_owned(), Cell::TxTime),
        ("_id".to_owned(), Cell::Value(Value::Utf8("a".into()))),
        ("a".to_owned(), Cell::Value(Value::F64(-0.0))),
    ]);
    GuardedWrite {
        key: rtdb_value::retry_identity::RetryIdentity::perpetual(key).unwrap(),
        require: vec![LINEARIZABLE.into(), RELATIVE_VALID_TIME.into(), LINEARIZABLE.into()],
        window: Window { not_before: Some(Timestamp(1)), before: None },
        guards: vec![
            Guard::Unchanged(rtdb_keys::claims::Claim::from_bytes(vec![1, 2])),
            Guard::Version { table: table.clone(), id: EntityId::Integer(-3), valid_at: Some(Timestamp(4)), expect: super::Version::Written(Basis::new([7; 16], 3)) },
        ],
        then: Effects {
            catalog: vec![
                CatalogEffect::Declare { table: table.clone(), change: Declaration::Schema(StructFields::from([("a".to_owned(), LogicalType::Null)])) },
                CatalogEffect::Declare { table: table.clone(), change: Declaration::GroupedConstraint {
                    name: "one".into(),
                    rule: GroupedCount { column: "g".into(), prefix_bytes: Some(4), equals: [("k".to_owned(), vec![1])].into(), valid_at: None, n: 1 },
                } },
                CatalogEffect::Declare { table: table.clone(), change: Declaration::History(rtdb_fold_persisted::meta::HistoryAccess::Archive) },
            ],
            rows: vec![
                RowEffect::Put { table: table.clone(), rows: vec![Row {
                    id: EntityId::String("a".into()),
                    valid: Some(ValidTime::Relative { from: ValidTimeBound::TransactionMicros(-5), to: ValidTimeBound::Instant(Timestamp::MAX) }),
                    cells,
                }], if_absent: true },
                RowEffect::ErasePlaced { table: table.clone(), rows: vec![PlacedEntity { id: EntityId::Uuid([2; 16]), locality: EntityId::Binary(vec![3]) }], permit_digest: Some([5; 32]) },
            ],
        },
        otherwise: Effects::rows(vec![RowEffect::Delete { table, ids: vec![EntityId::String("b".into())], valid: Some(Interval::new(Timestamp(1), Timestamp(2)).unwrap().into()) }]),
        requires: Vec::new(),
        adapter: Some(AdapterSubmission { principal: [6; 32], span: None, custody_edep: None, decision: None, generation_lease: None, visibility: rtdb_value::labels::DecisionVisibility::unrestricted(),
            fences: FencePremises::default(), fence_gate: None, fence_admission: None, fence_read_count: None, fence_actor: None,
            work: None,
            append: Default::default(),
            publication_manifest: None, publication_intent: None, publication_settlement: None, publication_live_until: None,
            staged_unchanged: Default::default(),
            staged_absent: Default::default(),
            witnesses: Default::default(), answers: Default::default(), answer_floor: Default::default(), turn: Default::default(), closed_ancestors: false, binding_retirement: None, binding_adoption: None, hold_family: None, looked_up: None, held_copies: None, submit: Submit {
            fence_lineage: None, blinding: None,
            database_id: [3; 32], retry_key: test_key(&[5; 16]), guards: Vec::new(),
            ops: vec![Mutation::Delete { table: TableName::new("app", "notes").unwrap(), place: b"p".to_vec(), id: b"a".to_vec(), units: Default::default() }],
            alternative: None, within: None,
        } }),
        request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None, anchor: Place::Home,
    }
}

#[test]
fn a_canonical_request_decodes_to_the_request_it_encodes_and_has_one_encoding() {
    let request = request_value(vec![4; 16]);
    let canonical = request.canonical_request().unwrap();
    let decoded = canonical.decode().unwrap();
    assert_eq!(decoded.canonical_request().unwrap(), canonical);
    assert_eq!(decoded.require, vec![LINEARIZABLE.to_owned(), RELATIVE_VALID_TIME.to_owned()], "features ascending and distinct");
    let RowEffect::Put { rows, .. } = &decoded.then.rows[0] else { panic!("a put") };
    assert_eq!(rows[0].cells.keys().map(String::as_str).collect::<Vec<_>>(), ["_id", "a", "z"], "cells in name order");
    assert_eq!(decoded.adapter.as_ref().unwrap().submit, request.adapter.as_ref().unwrap().submit);
}

#[test]
fn client_admission_bytes_bind_native_and_adapter_retry_fingerprints() -> Result<()> {
    let mut request = request_value(vec![4; 16]);
    let mut native = BTreeSet::new();
    let mut adapter = BTreeSet::new();
    let payload = b"opaque identity \xff\x00";
    for tag in [None, Some(b"".as_slice()), Some(payload.as_slice()), Some(b"different".as_slice())] {
        request.client_admission_tag = tag.map(|tag| ClientAdmissionTag::from_versioned(1, tag).unwrap()).map(ClientAdmission::Payload);
        let canonical = request.canonical_request()?;
        let reopened = canonical.decode()?;
        assert_eq!(reopened.canonical_request()?, canonical);
        assert_eq!(reopened.client_admission_tag, request.client_admission_digest().map(ClientAdmission::Commitment));
        assert!(!canonical.as_bytes().windows(payload.len()).any(|window| window == payload));
        assert!(native.insert(request.retry_fingerprint(&canonical)));
        let submission = reopened.adapter.as_ref().unwrap();
        assert!(adapter.insert(crate::adapter::ordered_fingerprint(submission, &submission.submit, reopened.client_admission_digest()).unwrap()));
    }
    Ok(())
}

#[test]
fn a_fence_lineage_travels_in_the_canonical_request_with_its_bound_actor_and_scopes_the_fingerprint() -> Result<()> {
    use rtdb_typed::fence::{FenceActor, FenceKey, FenceLineage, FenceLineageName, FenceNamespace, FenceValue, FenceWrite};
    use rtdb_value::coord::{DatabaseId, LogId};

    let principal = [8; 32];
    let actor = FenceActor::new([5; 32]);
    let raise = rtdb_typed::submit::Mutation::Fence(FenceWrite::Raise {
        key: FenceKey { lineage: FenceLineage::first(DatabaseId([2; 16])), slot: 1 },
        value: FenceValue::at(3).unwrap(),
        issued_under: None,
    });
    let named = |name| rtdb_typed::submit::Submit {
        fence_lineage: Some(FenceLineageName::new(name).unwrap()), blinding: None,
        database_id: LogId::of(DatabaseId([7; 16])).bytes(), retry_key: test_key(&[9; 16]), guards: Vec::new(),
        ops: vec![raise.clone()], alternative: None, within: None,
    };
    let unbound = GuardedWrite::adapter(principal, named("installation-a"));
    assert_eq!(unbound.fence_namespace(), None, "a submitted name without an authenticated actor names no lineage");
    assert!(unbound.canonical_request().is_err(), "a fence lineage never orders without its authenticated actor");
    let request = unbound.with_fence_actor(Some(actor));
    let encoded = request.canonical_request()?;
    let decoded = GuardedWrite::decode_canonical_request(encoded.as_bytes())?;
    let (_, submit) = decoded.adapter_submit().unwrap();
    assert_eq!(submit, &named("installation-a"));
    let installation_a = FenceNamespace::of_lineage(actor, &FenceLineageName::new("installation-a").unwrap());
    assert_eq!(decoded.fence_namespace(), Some(installation_a));
    assert_eq!(request.fence_namespace(), Some(installation_a));
    let regranted = GuardedWrite::adapter([9; 32], named("installation-a")).with_fence_actor(Some(actor));
    assert_eq!(regranted.fence_namespace(), Some(installation_a), "another grant of the same actor names the same lineage");
    let stranger = GuardedWrite::adapter(principal, named("installation-a")).with_fence_actor(Some(FenceActor::new([6; 32])));
    assert_ne!(stranger.fence_namespace(), Some(installation_a));
    let unnamed = rtdb_typed::submit::Submit { fence_lineage: None, ..named("installation-a") };
    let payload = crate::family::request::guarded_write(&GuardedWrite::adapter(principal, unnamed)).encode_to_vec();
    assert_eq!(encoded.as_bytes(), [FENCE_LINEAGE_CANONICAL, &[5; 32], &[14], b"installation-a", &payload].concat());
    assert!(GuardedWrite::decode_canonical_request(&payload).is_err(), "a fence write without its lineage is refused");
    let truncated = [FENCE_LINEAGE_CANONICAL, &[5; 31]].concat();
    assert!(GuardedWrite::decode_canonical_request(&truncated).is_err(), "a lineage prefix carries its whole actor");
    let unfenced = request_value(vec![4; 16]).with_fence_actor(Some(actor));
    assert_eq!(unfenced.fence_namespace(), None);
    assert_eq!(unfenced.canonical_request()?, request_value(vec![4; 16]).canonical_request()?, "an actor without a lineage name adds no bytes");

    let counted = rtdb_typed::submit::Submit {
        fence_lineage: None,
        ops: vec![rtdb_typed::submit::Mutation::AddOwnerCounter(rtdb_typed::owner_counter::Add {
            key: rtdb_typed::owner_counter::Key { window_end_micros: 10, scope: b"meter".to_vec() }, close_at_micros: 11, amount: 1,
        })],
        ..named("installation-a")
    };
    assert!(GuardedWrite::adapter(principal, counted.clone()).canonical_request().is_err(), "a counter never orders without its actor");
    let counted = GuardedWrite::adapter(principal, counted).with_fence_actor(Some(actor));
    let encoded = counted.canonical_request()?;
    let decoded = GuardedWrite::decode_canonical_request(encoded.as_bytes())?;
    assert_eq!(decoded.canonical_request()?, encoded, "a request restores the actor of its counter");
    assert_eq!(decoded.fence_namespace(), None, "a counter names no lineage");

    let ordinary = request_value(vec![4; 16]).canonical_request()?;
    assert!(ordinary.as_bytes().windows(FENCE_LINEAGE_CANONICAL.len()).all(|window| window != FENCE_LINEAGE_CANONICAL),
            "an unfenced request keeps its bytes");
    assert_ne!(crate::adapter::fingerprint(&named("installation-a")).unwrap(), crate::adapter::fingerprint(&named("installation-b")).unwrap());
    Ok(())
}

#[test]
fn owner_custody_edep_is_canonical_and_required_on_the_matching_record() -> Result<()> {
    let request = request_value(vec![4; 16]);
    let encoded = request.canonical_request()?;
    let stamp = 0;
    let wrong = 1;
    let stamped = request.clone().with_custody_edep(Some(stamp.clone()))?.canonical_request()?;
    let decoded = stamped.decode()?;
    assert_eq!(decoded.canonical_request()?, stamped);
    let recorded = RecordedRequest::of(&decoded, Answered::Applied(rtdb_typed::submit::Branch::Primary))?;
    assert_eq!(recorded.custody_edep()?, Some(stamp.clone()));
    assert_eq!(recorded.decode()?.custody_edep(), Some(stamp.clone()));
    assert_eq!(recorded.payload()?, RecordedRequest::of(&request, Answered::Applied(rtdb_typed::submit::Branch::Primary))?.payload()?);
    assert_eq!(stamped.as_bytes(), [b"\xffrtdb.custody-edep.v1\0".as_slice(), &0u64.to_be_bytes(), encoded.as_bytes()].concat());
    assert!(GuardedWrite::decode_canonical_request(b"\xffrtdb.edep-cover.v1\0").is_err());
    assert_eq!(crate::adapter::bind_custody_edep_fingerprint([9; 32], Some(0)), [0xa9, 0x06, 0xec, 0x12, 0xaa, 0xcf, 0x8c, 0x1c, 0xc9, 0xbf, 0x91, 0x0e, 0x69, 0x94, 0x68, 0x2d, 0x59, 0xea, 0x39, 0x12, 0x0a, 0x6f, 0xc1, 0x94, 0x31, 0x53, 0x0a, 0xf0, 0xc3, 0xa5, 0xde, 0x6e]);
    assert_eq!(crate::adapter::bind_custody_edep_fingerprint([9; 32], None), [9; 32]);
    let ordinary = request.adapter.as_ref().unwrap();
    let stamped_submission = decoded.adapter.as_ref().unwrap();
    assert_ne!(
        crate::adapter::ordered_fingerprint(ordinary, &ordinary.submit, None).unwrap(),
        crate::adapter::ordered_fingerprint(stamped_submission, &stamped_submission.submit, None).unwrap(),
    );

    let mut tx = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt: receipt(decoded.key.as_bytes()), metadata: Metadata::default(), receipt_namespace: None,
        effects: vec![Effect::Delete { table: TableRef::new("app", "notes"), id: EntityId::String("a".into()), valid: Interval::ALL, units: Default::default() }],
        admitted_at: Timestamp(30), census_moment: Timestamp(30), request: Some(recorded),
        adapter_frame: Some(Vec::new()), write_admission: None, reaction_retirements: None, opened: Default::default(), appended: None,
    };
    assert!(tx.check_custody_edep_binding().is_err());
    tx.metadata.set_custody_edep(Some(wrong), &tx.effects);
    assert!(tx.check_custody_edep_binding().is_err());
    tx.metadata.set_custody_edep(Some(stamp), &tx.effects);
    tx.check_custody_edep_binding()?;
    assert_eq!(tx.custody_edep(), Some(stamp));
    tx.effects.clear();
    assert!(tx.check_custody_edep_binding().is_err());
    Ok(())
}

#[test]
fn an_attempt_has_one_receipt_key_inline_and_staged_and_a_publication_binds_the_exact_manifest() {
    let adapter = request_value(vec![4; 16]).adapter.unwrap();
    let ordinary = GuardedWrite::adapter(adapter.principal, adapter.submit.clone());
    let make = |manifest| GuardedWrite::publication_admitted(
        adapter.principal, adapter.submit.clone(), manifest, None, DecisionVisibility::unrestricted(),
    );
    let first = make([1; 32]);
    let changed = make([2; 32]);
    assert_eq!(ordinary.key, first.key);
    assert_eq!(first.key, changed.key);
    for (write, manifest) in [(first, [1; 32]), (changed, [2; 32])] {
        let decoded = write.canonical_request().unwrap().decode().unwrap();
        assert_eq!(decoded.key, write.key);
        let submission = decoded.adapter.unwrap();
        assert_eq!(submission.publication_manifest, Some(manifest));
        assert_eq!(submission.publication_intent, Some(crate::publication::publish_intent(manifest, None, None)));
    }
    let fingerprint = |manifest| crate::adapter::submission_fingerprint(&adapter.submit, manifest, None).unwrap();
    assert_ne!(fingerprint(Some([1; 32])), fingerprint(Some([2; 32])));
    assert_ne!(fingerprint(Some([1; 32])), fingerprint(None));

    let empty_tail = crate::publication::Part::new(Vec::new(), Vec::new(), None).unwrap();
    let without_tail = crate::publication::publish_intent([1; 32], None, None);
    let with_tail = crate::publication::publish_intent([1; 32], Some(&empty_tail), None);
    assert_ne!(without_tail, with_tail);
    let fingerprint = |intent| crate::adapter::submission_fingerprint(&adapter.submit, Some([1; 32]), Some(intent)).unwrap();
    assert_ne!(fingerprint(without_tail), fingerprint(with_tail));
}

#[test]
fn publication_scope_is_request_local_and_the_retired_part_token_is_refused() {
    use rtdb_value::labels::{LabelScope, ReaderScope};

    let adapter = request_value(vec![4; 16]).adapter.unwrap();
    let part = crate::publication::Part::new(Vec::new(), Vec::new(), None).unwrap();
    let mut retired = part.encode();
    prost::encoding::bytes::encode(4, &vec![11; 32], &mut retired);
    assert_eq!(crate::publication::Part::decode(&retired), Err(crate::publication::PartError::InvalidEncoding));

    let request = |visibility| GuardedWrite::publication_admitted(adapter.principal, adapter.submit.clone(), [4; 32], Some(&part), visibility);
    let scoped = request(ReaderScope::scoped(LabelScope { read: [b"low".to_vec()].into(), write: [b"low".to_vec()].into() }).for_decision());
    let unrestricted = request(DecisionVisibility::unrestricted());
    let canonical = scoped.canonical_request().unwrap();
    assert_eq!(canonical, unrestricted.canonical_request().unwrap());
    let fingerprint = |request: &GuardedWrite| {
        let adapter = request.adapter.as_ref().unwrap();
        crate::adapter::ordered_fingerprint(adapter, &adapter.submit, request.client_admission_digest()).unwrap()
    };
    assert_eq!(fingerprint(&scoped), fingerprint(&unrestricted));
    let reopened = canonical.decode().unwrap();
    assert_eq!(fingerprint(&reopened), fingerprint(&scoped));
    assert_eq!(reopened.adapter.unwrap().publication_intent, scoped.adapter.unwrap().publication_intent);
}

#[test]
fn bytes_that_do_not_re_encode_to_themselves_are_not_a_canonical_request() {
    let request = request_value(vec![4; 16]);
    let mut message = crate::family::request::guarded_write(&request);
    message.require.reverse();
    let unsorted = message.encode_to_vec();
    assert_eq!(GuardedWrite::decode_canonical_request(&unsorted).unwrap_err().code.name, "rtdb/transaction-encoding");
    let mut message = crate::family::request::guarded_write(&request);
    message.then.as_mut().unwrap().rows[0].kind = Some(crate::family::proto::row_effect::Kind::Put(crate::family::proto::row_effect::Put {
        table: Some(crate::family::table_ref(&TableRef::new("public", "docs"))),
        rows: vec![crate::family::proto::RequestRow {
            id: Some(crate::family::entity_id(&EntityId::String("a".into()))),
            valid: Some(crate::family::proto::ValidTime {
                kind: Some(crate::family::proto::valid_time::Kind::FromCommit(crate::family::proto::Empty {})),
            }),
            cells: ["b", "a"].map(|name| crate::family::proto::RequestCell {
                name: Some(name.into()), kind: Some(crate::family::proto::request_cell::Kind::TxBasis(crate::family::proto::Empty {})),
            }).into(),
        }],
        if_absent: Some(false),
    }));
    assert_eq!(GuardedWrite::decode_canonical_request(&message.encode_to_vec()).unwrap_err().code.name, "rtdb/transaction-encoding");
    assert_eq!(GuardedWrite::decode_canonical_request(&[0x0a]).unwrap_err().code.name, "rtdb/transaction-encoding");
}

#[test]
fn an_expired_interval_reads_as_absent_while_the_put_interval_is_visible() {
    let put = Version {
        system_from: Timestamp(10), position: None, valid: Interval::new(Timestamp(10), Timestamp(20)).unwrap(),
        cells: Some(StructFields::from([("_id".into(), Value::Utf8("a".into()))])),
    };
    let expired = Version { system_from: Timestamp(10), position: None, valid: Interval::new(Timestamp(20), Timestamp::MAX).unwrap(), cells: None };
    let history = [expired, put];
    assert!(visible(&history, Timestamp(15)).is_some());
    assert!(visible(&history, Timestamp(25)).is_none());
}

#[test]
fn claim_clock_intervals_compose_at_both_valid_boundaries() -> Result<()> {
    let crossed = |a, b| crate::claim_step::crosses_boundary(a, b, 11, 13);
    assert!(!crossed(11, 12));
    assert!(crossed(10, 11));
    assert!(crossed(12, 13));
    for start in 10..=14 {
        for split in start..=14 {
            for end in split..=14 {
                assert_eq!(crossed(start, end), crossed(start, split) || crossed(split, end));
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_sql_claim_detects_later_writes_and_erases_at_its_system_time() -> Result<()> {
    use std::collections::BTreeSet;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::{live::TransactionBuffer, persisted::ReadKey};
    use rtdb_value::claim::{ClaimFootprint, ClaimRegion};

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = MemoryBudget::new(1 << 20);
    let mut head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let table = TableRef::new("public", "docs");
    let keep = EntityId::Integer(1);
    let erase = EntityId::Integer(2);
    let covered = EntityId::Integer(4);
    let cut = |position| Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(10) };
    for version in [1, 2] {
        let at = cut(version);
        let mut tx = TransactionBuffer::new(head.snapshot().clone(), db_writer::tx_key(at)?, Arc::clone(&budget))?;
        let row = |id: &EntityId| StructFields::from([("_id".into(), id.as_value()), ("revision".into(), Value::I64(version as i64))]);
        tx.put(table.clone(), row(&keep), Interval::ALL)?;
        if version == 1 {
            tx.put(table.clone(), row(&erase), Interval::ALL)?;
            for id in [3, 4] { tx.put(table.clone(), row(&EntityId::Integer(id)), Interval::new(Timestamp(12), Timestamp(15))?)?; }
        } else {
            tx.put(table.clone(), row(&covered), Interval::ALL)?;
            tx.erase(table.clone(), &erase)?;
        }
        let live = head.live().apply(&tx.stage()?)?;
        head = HeadState::from_parts((**head.catalog()).clone(), Arc::new(head.meta.advance(at)?), live, head.snapshot().lineage_keys().clone())?;
    }
    let iids = [&keep, &erase].map(|id| head.snapshot().lineage_keys().table(&table).of(id));
    let covered = head.snapshot().lineage_keys().table(&table).of(&covered);
    let keys: BTreeSet<_> = iids.into_iter().flat_map(|iid| [
            db_writer::claim_read(&table, iid, true, 1), db_writer::claim_read(&table, iid, true, 2),
            db_writer::claim_read(&table, iid, false, 2),
        ])
        .chain([true, false].map(|standing| db_writer::claim_read(&table, covered, standing, 2)))
        .chain([
            ReadKey::BatchTime { pos: 1 },
            ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() },
        ]).collect();
    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let mut admission = rtdb_catalog::Admission::read(&budget)?;
    let prefetched = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, cut(2), &mut admission).await?;
    let reads = db_writer::Reads::new(&prefetched, &head);
    let view = state::View { head: &head, cut: cut(2), reads: &reads };
    let row_claim = |iid, standing, version| ClaimEvidence {
        basis: cut(version).basis, footprint: ClaimFootprint::from_regions([ClaimRegion::Row { table: table.clone(), iid, standing }]),
        binding: Default::default(), live_at: None, valid_at: None,
    };
    for (iid, standing) in iids.into_iter().flat_map(|iid| [(iid, true), (iid, false)]) {
        let claim = |version| row_claim(iid, standing, version);
        let visibility = DecisionVisibility::unrestricted();
        assert!(!decide::claim_unchanged(&view, &claim(1), Timestamp(10), &visibility, &decide::WrittenRows::default())?);
        assert!(decide::claim_unchanged(&view, &claim(2), Timestamp(10), &visibility, &decide::WrittenRows::default())?);
    }
    for (standing, holds) in [(true, true), (false, false)] {
        assert_eq!(decide::claim_unchanged(&view, &row_claim(covered, standing, 2), Timestamp(12), &DecisionVisibility::unrestricted(),
            &decide::WrittenRows::default())?, holds, "a version that ended before the claim begins to be valid at 12");
    }
    assert!(head.meta.table(&table).is_none());
    assert!(head.snapshot().contains_table(&table));
    let database_claim = |version| ClaimEvidence {
        basis: cut(version).basis, footprint: ClaimFootprint::default(), binding: Default::default(), live_at: None, valid_at: None,
    };
    let visibility = DecisionVisibility::unrestricted();
    assert!(!decide::claim_unchanged(&view, &database_claim(1), Timestamp(10), &visibility, &decide::WrittenRows::default())?);
    assert!(decide::claim_unchanged(&view, &database_claim(2), Timestamp(10), &visibility, &decide::WrittenRows::default())?);
    let table_claim = ClaimEvidence {
        basis: cut(2).basis, footprint: ClaimFootprint::from_regions([ClaimRegion::Table(table.clone())]),
        binding: Default::default(), live_at: None, valid_at: None,
    };
    let point_claim = row_claim(iids[0], false, 2);
    let written = decide::WrittenRows::default();
    assert!(decide::claim_unchanged(&view, &table_claim, Timestamp(11), &visibility, &written)?);
    assert!(!decide::claim_unchanged(&view, &table_claim, Timestamp(12), &visibility, &written)?);
    assert!(decide::claim_unchanged(&view, &point_claim, Timestamp(12), &visibility, &written)?);
    Ok(())
}

/// Whatever a later commit writes over a claimed row fails the claim, also where no statement at the claim's instant shows it:
/// a slice of the past, one of the future, an end of the row, and the same content once more after a delete.
#[tokio::test]
async fn a_row_claim_fails_after_any_later_write_of_the_row_and_holds_after_one_of_another() -> Result<()> {
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_value::claim::{ClaimFootprint, ClaimRegion};

    #[derive(Clone, Copy)]
    enum Write { Put(i64, Interval), Delete(Interval), Erase }

    let table = TableRef::new("public", "docs");
    let id = EntityId::Integer(1);
    let at = |position: u64| Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(10 * position as i64) };
    let cases = [
        ("a slice of the past", false, vec![Write::Put(1, Interval::new(Timestamp(1), Timestamp(5))?)]),
        ("a slice of the future", false, vec![Write::Put(1, Interval::new(Timestamp(1_000), Timestamp(2_000))?)]),
        ("an end of the row", false, vec![Write::Delete(Interval::new(Timestamp(1_000), Interval::ALL.upper())?)]),
        ("a delete and the same row again", false, vec![Write::Delete(Interval::ALL), Write::Put(1, Interval::ALL)]),
        ("an erase", false, vec![Write::Erase]),
        ("another row", true, vec![Write::Put(2, Interval::ALL)]),
    ];
    for (name, holds, later) in cases {
        let store = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut head = HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        // The first version is covered at the claim's cut by the second.
        let put = Write::Put(1, Interval::ALL);
        let mut last = 0;
        for write in [put, put].into_iter().chain(later) {
            last += 1;
            let mut tx = TransactionBuffer::new(head.snapshot().clone(), db_writer::tx_key(at(last))?, Arc::clone(&budget))?;
            match write {
                Write::Put(id, valid) => tx.put(table.clone(), StructFields::from([("_id".into(), Value::I64(id))]), valid)?,
                Write::Delete(valid) => tx.delete(table.clone(), &id, valid)?,
                Write::Erase => tx.erase(table.clone(), &id)?,
            }
            let live = head.live().apply(&tx.stage()?)?;
            head = HeadState::from_parts((**head.catalog()).clone(), Arc::new(head.meta.advance(at(last))?), live, head.snapshot().lineage_keys().clone())?;
        }
        let iid = head.snapshot().lineage_keys().table(&table).of(&id);
        let keys = [db_writer::claim_read(&table, iid, true, 2), db_writer::claim_read(&table, iid, false, 2), ReadKey::BatchTime { pos: 2 }].into();
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = rtdb_catalog::Admission::read(&budget)?;
        let held = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, at(last), &mut admission).await?;
        let reads = db_writer::Reads::new(&held, &head);
        let view = state::View { head: &head, cut: at(last), reads: &reads };
        for standing in [true, false] {
            let claim = ClaimEvidence {
                basis: at(2).basis, footprint: ClaimFootprint::from_regions([ClaimRegion::Row { table: table.clone(), iid, standing }]),
                binding: Default::default(), live_at: None, valid_at: None,
            };
            assert_eq!(decide::claim_unchanged(&view, &claim, at(last).system_time, &DecisionVisibility::unrestricted(),
                &decide::WrittenRows::default())?, holds, "{name}, standing: {standing}");
        }
    }
    Ok(())
}

/// Holds one row at cut 10 and asserts [`decide::claim_unchanged`] for every footprint naming it. Each case is the
/// instants the statements judged the row's lifetime and its valid time at (`None` for the claim's cut), the commit time, and
/// whether the claim holds.
async fn assert_claims_over_one_row(expires: Option<i64>, valid: Interval, cases: &[((Option<i64>, Option<i64>), i64, bool)]) -> Result<()> {
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_value::claim::{ClaimFootprint, ClaimRegion};

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let table = TableRef::new("public", "docs");
    let at = Cut { basis: Basis::new([1; 16], 1), system_time: Timestamp(10) };
    let mut tx = TransactionBuffer::new(head.snapshot().clone(), db_writer::tx_key(at)?, Arc::clone(&budget))?;
    let mut row = StructFields::from([("_id".into(), Value::I64(1))]);
    if let Some(value) = expires {
        row.insert("_expires".into(), Value::instant(value, TimeUnit::Microsecond, "UTC"));
    }
    tx.put(table.clone(), row, valid)?;
    let live = head.live().apply(&tx.stage()?)?;
    let head = HeadState::from_parts((**head.catalog()).clone(), Arc::new(head.meta.advance(at)?), live, head.snapshot().lineage_keys().clone())?;
    let iid = head.snapshot().lineage_keys().table(&table).of(&EntityId::Integer(1));
    let keys = [
        ReadKey::Point { table: table.clone(), iid }, ReadKey::BatchTime { pos: 1 },
        ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() },
    ].into();
    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let mut admission = rtdb_catalog::Admission::read(&budget)?;
    let prefetched = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, at, &mut admission).await?;
    let reads = db_writer::Reads::new(&prefetched, &head);
    let view = state::View { head: &head, cut: at, reads: &reads };
    for footprint in [
        ClaimFootprint::from_regions([ClaimRegion::Row { table: table.clone(), iid, standing: true }]),
        ClaimFootprint::from_regions([ClaimRegion::Row { table: table.clone(), iid, standing: false }]),
        ClaimFootprint::from_regions([ClaimRegion::Table(table.clone())]),
        ClaimFootprint::default(),
    ] {
        for &((live_at, valid_at), now, holds) in cases {
            let claim = ClaimEvidence {
                basis: at.basis, footprint: footprint.clone(), binding: Default::default(),
                live_at: live_at.map(Timestamp), valid_at: valid_at.map(Timestamp),
            };
            let unchanged = decide::claim_unchanged(&view, &claim, Timestamp(now), &DecisionVisibility::unrestricted(), &decide::WrittenRows::default())?;
            assert_eq!(unchanged, holds, "lifetime judged at {live_at:?}, valid time at {valid_at:?}, decided at {now}");
        }
    }
    Ok(())
}

#[test]
fn a_claim_over_a_row_whose_expiry_cannot_be_read_is_refused_whatever_else_changed() {
    let version = |position, expires: Value| Version {
        system_from: Timestamp(10), position: Some(position), valid: Interval::ALL,
        cells: Some(StructFields::from([("_expires".into(), expires)])),
    };
    let judged = crate::claim_step::Judged { position: 1, time: 10, live_at: 10, valid_at: 10, now: 11 };
    let later = version(2, Value::Null);
    assert!(decide::history_stands(&judged, &[version(1, Value::Null)]).unwrap());
    assert!(!decide::history_stands(&judged, std::slice::from_ref(&later)).unwrap());
    for history in [vec![version(1, Value::I64(11))], vec![later, version(1, Value::I64(11))]] {
        let refused = decide::history_stands(&judged, &history).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::EVENT_ROW);
    }
}

/// The row expires at 11.
#[tokio::test]
async fn a_sql_claim_fails_once_a_row_it_judged_alive_has_expired() -> Result<()> {
    let at = |time| (Some(time), Some(time));
    assert_claims_over_one_row(Some(11), Interval::ALL, &[
        ((None, None), 10, true), ((None, None), 11, false), (at(10), 11, false), (at(11), 12, true), (at(11), 10, false),
    ]).await
}

/// The row is valid in [11, 13). On a quiet database the cut stays at 10 while each retry judges at a later time, so a
/// boundary the statement already read must not fail its claim.
#[tokio::test]
async fn a_sql_claim_holds_past_a_valid_time_boundary_its_statement_already_read() -> Result<()> {
    let at = |time| (Some(time), Some(time));
    assert_claims_over_one_row(None, Interval::new(Timestamp(11), Timestamp(13))?, &[
        ((None, None), 10, true), ((None, None), 11, false), (at(10), 11, false), (at(11), 12, true), (at(12), 13, false),
        (at(13), 14, true), (at(11), 10, false),
    ]).await
}

/// A tracked query reads lifetimes at its cut, 10, and valid time at its node's clock. The first row expires at 11, so the
/// query at 12 still showed it, and one instant for both rules would let the claim pass at 13.
#[tokio::test]
async fn a_tracked_querys_claim_judges_a_lifetime_from_its_cut_and_valid_time_from_its_clock() -> Result<()> {
    assert_claims_over_one_row(Some(11), Interval::ALL, &[((None, Some(12)), 13, false), ((None, Some(12)), 10, true)]).await?;
    // The second row is valid in [11, 13). The clock at 12 read past its start, and a clock ahead of the commit saw it early.
    assert_claims_over_one_row(None, Interval::new(Timestamp(11), Timestamp(13))?, &[
        ((None, Some(12)), 12, true), ((None, Some(12)), 13, false), ((None, Some(11)), 10, false), ((None, Some(9)), 10, true),
    ]).await
}

/// An erase under a hold copies each erased version into `sys.held`, and every typed erase writes its rows' change
/// entries: puts, which a suspended database's backstop and scan refused as commits. They are classified by their
/// origin, the record's own erase-only submit, so the erase records while suspended; a client's put never is.
#[test]
fn an_erase_only_submit_s_own_change_entries_and_held_copies_leave_a_suspension_unbroken() {
    use rtdb_typed::submit::{EraseUnits, Hold, Mutation as AdapterMutation, Submit};
    use rtdb_typed::{seek::Index, model::{TableName, legal_hold_definition}};
    let notes = TableName { schema: "public".into(), name: "notes".into() };
    let held = legal_hold_definition();
    let typed = |ops: Vec<AdapterMutation>| GuardedWrite::adapter([4; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: [1; 32], retry_key: test_key(&[9; 16]), guards: Vec::new(), ops, alternative: None, within: None,
    });
    let erase = |hold: bool| AdapterMutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(), permit: [7; 32],
        hold: hold.then(|| Hold { id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Place(b"home".to_vec()), on: [(b"unit/subject".to_vec(), rtdb_typed::submit::HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    });
    let put = |table: TableRef| Effect::Put {
        table, valid: Interval::ALL, cells: StructFields::from([("_id".into(), Value::Utf8("a".into()))]),
    };
    let erased = Effect::EraseVersions {
        table: notes.table_ref(), id: EntityId::Binary(vec![1]), iid: rtdb_value::id::Iid::default(), versions: Vec::new(), ends_visible: true,
        kept_counts: Default::default(),
    };
    let copies = || vec![
        erased.clone(), put(Index::Changes.of(&notes)), put(held.table.table_ref()), put(Index::Units.of(&held.table)),
        put(Index::Changes.of(&held.table)),
    ];
    let beyond = |request: Option<&GuardedWrite>, effects: &[Effect]| {
        let recorded = request.map(|request| {
            RecordedRequest::of(request, Answered::Applied(rtdb_typed::submit::Branch::Primary)).unwrap().decode().unwrap()
        });
        crate::log_entry::effects_commit_beyond_erasure(recorded.as_ref().and_then(|recorded| recorded.submission()), effects)
    };
    let markers = [Effect::Put {
        table: crate::erased_units::marker_table(), valid: Interval::ALL,
        cells: StructFields::from([("_id".into(), crate::erased_units::marker_id(b"unit/subject").as_value())]),
    }];
    assert!(!beyond(Some(&typed(vec![erase(false)])), &markers), "a unit is closed even when no rows carried it");
    assert!(beyond(None, &markers), "a record without the erase request cannot derive the marker");
    assert!(!beyond(Some(&typed(vec![erase(false)])), &[erased.clone(), put(Index::Changes.of(&notes))]),
        "an erase's own change entry");
    assert!(!beyond(Some(&typed(vec![erase(true)])), &copies()), "an erase under a hold and its sys.held copies");
    assert!(beyond(Some(&typed(vec![erase(false)])), &copies()), "no hold, so no held copy is the erase's");
    assert!(beyond(Some(&typed(vec![erase(true)])), &[erased.clone(), put(notes.table_ref())]), "a put of the erased table");
    assert!(beyond(Some(&typed(vec![erase(true)])), &[erased.clone(), put(TableRef::new("public", "other$changes"))]),
        "the change entry of a table the record does not erase");
    let client = AdapterMutation::Put { table: held.table.clone(), row: rtdb_typed::submit::PutRow {
        bound_debits: Default::default(),
        id: b"a".to_vec(), place: b"home".to_vec(), units: Default::default(),
        valid_from: None, valid_to: None, expires: None, columns: Default::default(),
    } };
    assert!(beyond(Some(&typed(vec![erase(true), client])), &copies()), "a client's put beside an erase is never derived");
    assert!(beyond(None, &copies()), "a record without its request derives nothing");

    let resolves = Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[5; 32]], part: 0, more: false };
    let resolution = |written: Effect| [erased.clone(), written, resolves.clone()];
    let balance = || put(rtdb_typed::bound::bounds_table().table.table_ref());
    assert!(!beyond(None, &resolution(put(Index::Changes.of(&notes)))), "a resolution posts the change of the row it erases");
    assert!(beyond(None, &resolution(put(notes.table_ref()))), "a resolution puts no row");
    assert!(!beyond(None, &resolution(balance())), "a resolution gives back what the row took from its bound");
    assert!(!beyond(Some(&typed(vec![erase(false)])), &[erased.clone(), balance()]), "and so does an erase");
    assert!(beyond(None, &[balance()]), "a bound changed by nothing that erases");
}

#[test]
fn replay_requires_exact_arm_floors_even_when_the_predecessor_dominates() -> Result<()> {
    use rtdb_typed::{generation_floor::GenerationFloors, submit::{EraseUnits, Mutation}};
    use rtdb_value::unit_digest::GenerationUnit;

    let unit = |generation| GenerationUnit { protection: [8; 32], generation };
    let erase = |units| Mutation::Erase(EraseUnits { units, permit: [7; 32], hold: None, requested_at: None });
    let selected = [erase([unit(0).to_unit(), unit(4).to_unit(), b"ordinary".to_vec()].into())];
    let ordinary = [erase([b"ordinary".to_vec()].into())];
    let mut metadata = Metadata::default();
    metadata.check_generation_floors(&ordinary)?;
    assert!(metadata.check_generation_floors(&selected).is_err());
    metadata.set_generation_floors(GenerationFloors::of_arm(&selected));
    assert!(metadata.check_generation_floors(&ordinary).is_err());
    metadata.check_generation_floors(&selected)?;
    let raised = metadata.generation_floors().unwrap();
    assert_eq!(raised.purged().get(&[8; 32]), Some(4));
    let mut predecessor = GenerationFloors::default();
    predecessor.raise([8; 32], rtdb_typed::generation_floor::GenerationFloor::Exhausted);
    predecessor.join(raised);
    assert_eq!(predecessor.purged().get(&[8; 32]), Some(u64::MAX));
    metadata.set_generation_floors(predecessor);
    assert!(metadata.check_generation_floors(&selected).is_err());
    Ok(())
}

#[test]
fn only_erasure_effects_leave_a_suspension_unbroken() {
    let table = || TableRef::new("public", "notes");
    assert!(!Effect::commits_beyond_erasure(&Effect::Erase {
        table: table(),
        id: EntityId::Binary(vec![1]),
    }));
    assert!(!Effect::commits_beyond_erasure(&Effect::EraseVersions {
        table: table(),
        id: EntityId::Binary(vec![1]),
        iid: rtdb_value::id::Iid([1; 16]),
        versions: Vec::new(),
        ends_visible: false,
        kept_counts: Default::default(),
    }));
    assert!(Effect::commits_beyond_erasure(&Effect::Delete {
        table: table(),
        id: EntityId::Binary(vec![1]),
        valid: Interval::ALL, units: Default::default(),
    }));
    assert!(Effect::commits_beyond_erasure(&Effect::DeletePlaced {
        table: table(),
        id: EntityId::Binary(vec![1]),
        iid: rtdb_value::id::Iid::default(),
        valid: Interval::ALL, units: Default::default(),
    }));
}


/// A claim's basis past the last applied version is refused, though the batch-time lookup would answer one with the
/// head's time. A basis that an in-place restore undid is refused.
#[tokio::test]
async fn a_claim_basis_past_the_applied_version_or_undone_is_refused() -> Result<()> {
    use std::collections::BTreeSet;
    use rtdb_fold_persisted::{history::RestoreRecord, persisted::ReadKey};

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let database_id = head.cut().basis.database_id();
    let basis = |position| Basis::new(database_id, position);
    for (position, time) in [(5, 10), (9, 20)] {
        let cut = Cut { basis: basis(position), system_time: Timestamp(time) };
        let write = rtdb_fold_persisted::live::TransactionBuffer::new(head.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget))?
            .stage()?;
        let live = head.live().apply(&write)?;
        let meta = Arc::new(head.meta.advance(cut)?);
        head = HeadState::from_parts((**head.catalog()).clone(), meta, live, head.snapshot().lineage_keys().clone())?;
    }
    let cut = head.cut();
    let applied = head.clone().with_applied_version(rtdb_value::coord::Version(11));
    let reads = ReadSet::empty(cut);
    let prefix = db_writer::Reads::new(&reads, &applied);
    assert_eq!(state::claim_cut(&head.meta, &prefix, cut, basis(10))?, Cut { basis: basis(10), system_time: cut.system_time });
    assert_eq!(state::claim_cut(&head.meta, &prefix, cut, basis(12)).unwrap_err().code.name, "rtdb/unknown-basis");
    let future = [10, 12, u64::MAX];
    let keys: BTreeSet<ReadKey> = [5, 7].into_iter().chain(future).map(|pos| ReadKey::BatchTime { pos }).collect();
    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let mut admission = rtdb_catalog::Admission::read(&budget).unwrap();
    let prefetched = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, cut, &mut admission).await?;
    let reads = db_writer::Reads::new(&prefetched, &head);
    assert_eq!(reads.batch_time(u64::MAX)?, Some(Timestamp(20)));
    for position in future {
        assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(position)).unwrap_err().code.name, "rtdb/unknown-basis", "{position}");
        assert_eq!(state::exact(&reads, cut, basis(position)).unwrap_err().code.name, "rtdb/unknown-basis", "{position}");
    }
    assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(7))?.system_time, Timestamp(10));
    let mut other = database_id;
    other[0] ^= 0xff;
    assert_eq!(state::claim_cut(&head.meta, &reads, cut, Basis::new(other, 10)).unwrap_err().code.name, "rtdb/unknown-basis");

    let restored = head.meta.restored(RestoreRecord {
        position: 5, cap: Timestamp(10), marker_commit: Some(Timestamp(1_010)), at: 11, through: 10, root: [0; 32], kept: None, scope_change: None, previous_marker: None,
    })?;
    for position in [7, 10] {
        assert_eq!(state::claim_cut(&restored, &reads, cut, basis(position)).unwrap_err().code.name, rtdb_value::error::CUT_UNDONE, "{position}");
    }
    assert_eq!(state::claim_cut(&restored, &reads, cut, basis(5))?.basis, basis(5), "5 itself is not undone");
    Ok(())
}

/// One record's held copy of the row `r1` at `place`, keyed `key`, with its unit posting (its own source columns), its changes
/// and places entries (naming the copy by their `row` cell alone) and the payload-free address of each, authored at `cell`.
fn held_record(place: &[u8], key: &[u8], cell: rtdb_value::cell::Cell) -> Result<(ResolvedTransact, Vec<Effect>)> {
    use rtdb_fold_persisted::sections::{RowAddress, RowAddresses};
    use rtdb_typed::{model::legal_hold_definition, seek::{Index, ROW_CELL}};
    let held = legal_hold_definition().table;
    let source = StructFields::from([
        ("source_table".to_owned(), Value::Utf8("app.items".into())), ("source_place".to_owned(), Value::Binary(place.to_vec())),
        ("source_id".to_owned(), Value::Binary(b"r1".to_vec())),
    ]);
    let mut copy_cells = source.clone();
    copy_cells.insert("_id".to_owned(), Value::Binary(key.to_vec()));
    let copy = Effect::Put { table: held.table_ref(), valid: Interval::ALL, cells: copy_cells };
    let mut posting_cells = source;
    posting_cells.insert("_id".to_owned(), Value::Binary([b"unit-digest".as_slice(), key].concat()));
    posting_cells.insert(ROW_CELL.to_owned(), Value::Binary(key.to_vec()));
    let posting = Effect::Put { table: Index::Units.of(&held), valid: Interval::ALL, cells: posting_cells };
    let entry = |index: Index, id: &[u8]| Effect::Put {
        table: index.of(&held), valid: Interval::ALL,
        cells: StructFields::from([("_id".into(), Value::Binary(id.to_vec())), (ROW_CELL.into(), Value::Binary(key.to_vec()))]),
    };
    let effects = vec![copy, posting, entry(Index::Changes, b"change-entry"), entry(Index::Places, b"place-entry")];
    let address = |table: TableRef| RowAddress { table, cell, owner: 0, governed: false };
    let addresses = RowAddresses::from_writer([1; 16], rtdb_value::coord::Version(3), vec![
        (address(held.table_ref()), [1; 32]), (address(Index::Units.of(&held)), [2; 32]),
        (address(Index::Changes.of(&held)), [3; 32]), (address(Index::Places.of(&held)), [4; 32]),
    ])?;
    let mut appended = MetadataSections::default();
    appended.row_addresses = Some(addresses);
    let tx = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects: effects.clone(),
        receipt_namespace: None, admitted_at: Timestamp(30), census_moment: Timestamp(30), request: Some(request(b"key")),
        adapter_frame: None, write_admission: None, reaction_retirements: None, opened: Default::default(), appended: Some(appended),
    };
    Ok((tx, effects))
}




#[test]
fn a_record_declaring_or_writing_a_typed_table_reads_the_registry_and_each_written_row_s_history() -> Result<()> {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let state = TransactState::new(head.clone(), Arc::clone(&budget));
    let tx = |effects: Vec<Effect>| TransactionRecord::Tx(ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects, receipt_namespace: None, admitted_at: Timestamp(30),
        census_moment: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, write_admission: None, reaction_retirements: None, opened: Default::default(), appended: None,
    });
    let typed = TableRef::new("app", "parts");
    let least = |table: &TableRef| super::db_writer::least_read(table, Timestamp(30));
    assert_eq!(least(&TableRef::new("public", "docs")), Timestamp(30));
    assert_eq!(least(&rtdb_typed::bound::bounds_table().table.table_ref()), Timestamp(30), "each move of a bound holds from its commit on");
    assert_eq!(least(&typed), Timestamp::MIN, "a slice that the write leaves alone may expire");
    let registry = super::db_writer::whole_table(&crate::typed::cells::definitions());
    let TransactionRecord::Tx(mut declaration) = tx(vec![]);
    declaration.metadata.define(typed.clone(), BranchTable::default());
    assert_eq!(state.index_reads(&TransactionRecord::Tx(declaration)), BTreeSet::from([registry.clone()]));
    let placement = Effect::Place { table: typed.clone(), placement: rtdb_value::id::PlacementClass::Home };
    assert_eq!(state.index_reads(&tx(vec![placement])), BTreeSet::from([registry.clone()]));
    let id = EntityId::Binary(b"row".to_vec());
    let keys = state.index_reads(&tx(vec![Effect::Delete { table: typed.clone(), id: id.clone(), valid: Interval::ALL, units: Default::default() }]));
    let iid = head.snapshot().row_iid(&typed, &id, None)?;
    assert_eq!(keys, BTreeSet::from([ReadKey::Believed { table: typed.clone(), iid, from: Timestamp::MIN }, registry.clone()]));
    let gone = state.index_reads(&tx(vec![Effect::Erase { table: typed.clone(), id: id.clone() }]));
    assert_eq!(gone, keys, "an erase changes the entries of what stands, as a delete does");
    let erased = Effect::EraseVersions {
        table: typed, id: EntityId::Binary(rtdb_value::place::row_key(b"home", b"row")),
        iid, versions: Vec::new(), ends_visible: true, kept_counts: Default::default(),
    };
    assert_eq!(
        state.index_reads(&tx(vec![erased])),
        BTreeSet::from([registry]),
    );
    let plain = Effect::Erase { table: TableRef::new("public", "docs"), id: EntityId::String("a".into()) };
    assert!(state.index_reads(&tx(vec![plain])).is_empty(), "a table that is not typed derives no entry");
    Ok(())
}



#[tokio::test]
async fn catalog_replacement_invalidates_an_empty_boundary_publication() -> Result<()> {
    use crate::replay::{Committed, StagedBatch, StagedFrame};
    use logkeeper_contract::{Lsn, Replication};
    use rtdb_catalog::publish::RootPublish;
    use rtdb_fold_persisted::{catalog::roots, sections::{FlushCut, RootPublish as Publication}};
    use rtdb_format::log_record::ContinuingRecord;
    use rtdb_log::segment_log::{Entry, SegmentLog};
    use rtdb_value::coord::{Lsn as RootLsn, Version, WriterEpoch};

    let catalogs = crate::follower::tests::test_catalogs();
    let db = uuid::Uuid::from_bytes([7; 16]);
    let empty = roots::empty(db, &catalogs);
    let before = Cut { basis: Basis::new(db.into_bytes(), 1), system_time: Timestamp(10) };
    let meta = empty.meta.advance(before)?;
    let window = meta.readable_window();
    let image = catalogs.checkpoint(empty.catalog(), &meta)?;
    let through = RootLsn(1);
    let (root, sealed) = roots::write_root(&image, empty.catalog(), through, &catalogs.store).await?;
    let publish = RootPublish {
        through, frontier: Version(1), root: root.digest, fold: sealed.fold_digest(through)?,
        chain: [1; 32], t_through: before.system_time,
        reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
    };
    let beacon = |sections| Entry {
        epoch: WriterEpoch(1), witnessed: Vec::new(), fork: None, coordinates: Default::default(),
        record: ContinuingRecord::Beacon, sections,
    };
    let boundary = |end| rtdb_history::Entry::single(&FlushCut::Boundary { end: RootLsn(end), through_tx: None });
    let open = || Committed::from_root_object(db, &catalogs, window, publish.clone());
    let mut restored = open().await?;
    assert!(restored.names_newest_root());
    let original = restored.transactions.head().clone();
    restored.transactions.rebase(original.localize_fork_pages().await?)?;
    assert!(!restored.names_newest_root());
    assert!(restored.publication_at(Lsn(1)).is_none());
    restored.transactions.rebase(original)?;
    assert!(restored.names_newest_root());
    restored.apply(Lsn(2), beacon(boundary(1)?), 0).await?;
    assert_eq!(restored.publication_at(Lsn(1)), Some(&publish));
    restored.apply(Lsn(3), beacon(boundary(2)?), 0).await?;
    assert!(restored.publication_at(Lsn(1)).is_none());

    let mut staged = Committed::over(empty.with_meta(Arc::new(meta)), &catalogs, window, Lsn(2), None).await?;
    staged.chain = Some(crate::replay::published_chain(&publish));
    assert!(staged.publication_at(Lsn(1)).is_none());
    let publication = || rtdb_history::Entry::single(&Publication(publish.clone()));
    staged.apply(Lsn(2), beacon(publication()?), 0).await?;
    assert!(staged.names_newest_root());

    let table = TableRef::new("public", "docs");
    let mut erase = native_request(b"boundary-erase");
    erase.then = Effects::rows(vec![RowEffect::Erase {
        table: table.clone(), ids: vec![EntityId::Integer(1)], permit_digest: None,
    }]);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(
        Arc::clone(&catalogs.store), 4 << 20, Arc::clone(&catalogs.monotonic),
    ));
    let append = prepare_typed(&staged.transactions, &buffers, &erase, 3, None).await?;
    let cut = append.cut();
    let meta = Arc::clone(append.meta());
    let (batch, decision) = StagedBatch::from_decision(append)?;
    let sections = decision.materialize()?.body().unwrap().clone();
    let mut entry = beacon(sections.clone());
    let log = SegmentLog::aligned(db, Replication::Standard);
    let before = staged.transactions.cut();
    let previous = Arc::clone(&staged.transactions.head().meta);
    let stale = StagedFrame { at: Lsn(3), entry: &mut entry, charge: 0, batch: &batch, meta: &previous };
    assert!(staged.apply_staged_group(&log, &mut [stale])?.is_none());
    assert_eq!(staged.transactions.cut(), before);
    assert!(entry.sections == sections);

    // The acknowledged entry is not the one this decision emitted, so the decision's rows are not installed for it.
    let mut other = beacon(boundary(2)?);
    let foreign = StagedFrame { at: Lsn(3), entry: &mut other, charge: 0, batch: &batch, meta: &meta };
    assert!(staged.apply_staged_group(&log, &mut [foreign])?.is_none());
    assert_eq!(staged.transactions.cut(), before);

    let frame = StagedFrame { at: Lsn(3), entry: &mut entry, charge: 0, batch: &batch, meta: &meta };
    assert!(staged.apply_staged_group(&log, &mut [frame])?.is_some());
    assert_eq!(staged.transactions.cut(), cut);

    let mut replayed = open().await?;
    replayed.apply(Lsn(2), beacon(boundary(1)?), 0).await?;
    assert!(replayed.apply(Lsn(3), beacon(sections), 0).await?.is_some());
    for state in [&staged, &replayed] {
        assert_eq!(state.transactions.head().catalog().last_erase(&table), Some(Version(3)));
        assert!(state.publication_at(Lsn(1)).is_none());
    }
    let error = replayed.apply(Lsn(4), beacon(publication()?), 0).await.unwrap_err();
    assert_eq!(error.code, crate::errors::MULTI_REPLAY);
    assert_eq!(error.message.as_deref(), Some("The re-published root is not the applied catalog"));
    assert_eq!(replayed.head, Lsn(3));
    assert!(replayed.publication_at(Lsn(1)).is_none());
    Ok(())
}

/// The first frame defines a placed table, the second puts a row that only that placement keys, and the third adds a column to
/// the definition. The group is not promoted, and the ordinary replay takes each frame at the head that the one before it left.
#[tokio::test]
async fn a_group_that_holds_a_definition_is_left_whole_for_the_ordinary_replay() -> Result<()> {
    use crate::replay::{Committed, StagedBatch, StagedFrame};
    use logkeeper_contract::{Lsn, Replication};
    use rtdb_catalog::publish::RootPublish;
    use rtdb_fold_persisted::{catalog::roots, sections::FlushCut};
    use rtdb_format::log_record::ContinuingRecord;
    use rtdb_log::segment_log::{Entry, SegmentLog};
    use rtdb_typed::{
        model::{ColumnDef, ColumnType, PlaceBy, TableDef, TableName, Value},
        submit::{Mutation, PutRow, Term},
    };
    use rtdb_value::coord::{Lsn as RootLsn, Version, WriterEpoch};

    let catalogs = crate::follower::tests::test_catalogs();
    let db = BoundedSeats::DATABASE.uuid();
    let empty = roots::empty(db, &catalogs);
    let before = Cut { basis: Basis::new(db.into_bytes(), 1), system_time: Timestamp(10) };
    let meta = empty.meta.advance(before)?;
    let window = meta.readable_window();
    let image = catalogs.checkpoint(empty.catalog(), &meta)?;
    let (root, sealed) = roots::write_root(&image, empty.catalog(), RootLsn(1), &catalogs.store).await?;
    let publish = RootPublish {
        through: RootLsn(1), frontier: Version(1), root: root.digest, fold: sealed.fold_digest(RootLsn(1))?,
        chain: [1; 32], t_through: before.system_time,
        reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
    };
    let beacon = |sections| Entry {
        epoch: WriterEpoch(1), witnessed: Vec::new(), fork: None, coordinates: Default::default(),
        record: ContinuingRecord::Beacon, sections,
    };
    let boundary = || rtdb_history::Entry::single(&FlushCut::Boundary { end: RootLsn(1), through_tx: None });
    let mut grouped = Committed::from_root_object(db, &catalogs, window, publish.clone()).await?;
    grouped.apply(Lsn(2), beacon(boundary()?), 0).await?;
    let mut replayed = Committed::from_root_object(db, &catalogs, window, publish).await?;
    replayed.apply(Lsn(2), beacon(boundary()?), 0).await?;

    let table = TableName::new("app", "notes").unwrap();
    let column = |name: &str| ColumnDef { name: name.into(), ty: ColumnType::Int64, nullable: true, backfill: None };
    let define = |columns| Mutation::Define(TableDef {
        table: table.clone(), columns, indexes: Vec::new(), valid_mode: false.into(), expires: false,
        place_by: Some(PlaceBy::place()), domain: None,
    });
    let put = Mutation::Put { table: table.clone(), row: PutRow {
        bound_debits: Default::default(), id: b"n1".to_vec(), place: b"tenant".to_vec(), units: Default::default(),
        valid_from: None, valid_to: None, expires: None, columns: [("body".into(), Term::Value(Value::Int64(1)))].into(),
    } };
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(
        Arc::clone(&catalogs.store), 4 << 20, Arc::clone(&catalogs.monotonic),
    ));
    let mut author = grouped.transactions.clone();
    let mut decided = Vec::new();
    for (position, op) in (3..).zip([define(vec![column("body")]), put, define(vec![column("body"), column("extra")])]) {
        let request = BoundedSeats::request(position as u8, vec![op], DecisionVisibility::unrestricted());
        let append = prepare_typed(&author, &buffers, &request, position, None).await?;
        assert_eq!(author.adopt_prepared(&append)?.outcome, Outcome::Then);
        let meta = Arc::clone(append.meta());
        let (batch, decision) = StagedBatch::from_decision(append)?;
        let sections = decision.materialize()?.body().unwrap().clone();
        decided.push((Lsn(position), beacon(sections.clone()), batch, meta));
        replayed.apply(Lsn(position), beacon(sections), 0).await?.expect("a decision answers its receipt");
    }

    let log = SegmentLog::aligned(db, Replication::Standard);
    let mut frames: Vec<_> = decided.iter_mut()
        .map(|(at, entry, batch, meta)| StagedFrame { at: *at, entry, charge: 0, batch, meta }).collect();
    assert!(grouped.apply_staged_group(&log, &mut frames)?.is_none(), "the binding of a staged batch takes no definition");
    for (at, entry, ..) in decided {
        grouped.apply(at, entry, 0).await?.expect("a frame of the group keeps its sections");
    }
    let (left, right) = (grouped.transactions.head(), replayed.transactions.head());
    let stored = table.table_ref();
    assert_eq!(left.cut(), right.cut());
    assert!(!left.snapshot().placement(&stored).is_home());
    assert_eq!(left.snapshot().placement(&stored), right.snapshot().placement(&stored));
    let basis = left.cut().basis;
    assert!(left.meta.definition(&stored, basis).is_some());
    assert_eq!(left.meta.definition(&stored, basis), right.meta.definition(&stored, basis));
    Ok(())
}

#[test]
fn ordered_typed_erase_authors_and_replays_numeric_corrections_without_a_corpus_read() -> Result<()> {
    let place = b"here".to_vec();
    let id = EntityId::Binary(rtdb_value::place::row_key(&place, b"gone"));
    ordered_erase_replay(TableRef::new("app", "docs"), place, id, None)
}

#[test]
fn ordered_sql_erase_authors_and_replays_numeric_corrections_without_a_corpus_read() -> Result<()> {
    ordered_erase_replay(TableRef::new("public", "docs"), Vec::new(), EntityId::String("gone".into()), None)
}

#[test]
fn placed_sql_erase_replays_from_the_source_directory_without_a_masked_row_read() -> Result<()> {
    let table = TableRef::new("public", "docs");
    let id = EntityId::String("gone".into());
    let class = rtdb_value::id::PlacementClass::PlaceBy { column: "region".into() };
    let cells = StructFields::from([("region".into(), Value::Utf8("west".into()))]);
    let place = rtdb_fold_persisted::live::sql_place_key(&table, &class, &id, Some(&cells))?;
    ordered_erase_replay(table, place, id, Some((class, cells)))
}

fn ordered_erase_replay(
    table: TableRef, place: Vec<u8>, id: EntityId, locality: Option<(rtdb_value::id::PlacementClass, StructFields<Value>)>,
) -> Result<()> {
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
    use rtdb_fold_persisted::{persisted::ReadSet, sections::{TextEraseCorrections, TextWriteUpdates}};
    use rtdb_history::admission::SchemaAdmitted;
    use rtdb_index::{projection::VersionId, section::SectionKey};
    use rtdb_text_epochs::epochs::{CorpusDelta, PartitionDelta, PlaceEpochs};
    use rtdb_value::{coord::Version, schema::Schema};

    let idempotency_key = b"ordered-erase-replay";
    let receipt = receipt(idempotency_key);
    let erase = Cut { basis: receipt.basis, system_time: receipt.system_time };
    let before = Cut { basis: Basis::new(receipt.basis.database_id(), 2), system_time: Timestamp(20) };
    let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
    let mut meta = DbHead::genesis(receipt.basis.database_id()).advance(before)?
        .admit_schemas(SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID), &inventory)?
        .admit_schemas(SchemaAdmitted::from_single(TextWriteUpdates::NAME, TextWriteUpdates::ID), &inventory)?;
    if locality.is_some() {
        let declaration = rtdb_format::derived::IndexDeclaration {
            table: table.clone(), name: "by_body".into(), kind: rtdb_fold_persisted::index::sql::SEARCH_KIND,
            columns: vec!["body".into()], partition_columns: vec![], generation: 1,
            spec: b"\x01\x01\x06simple\x00".to_vec(),
        };
        meta = meta.define(table.clone(), rtdb_fold_persisted::meta::BranchTable {
            side_indexes: BTreeMap::from([(declaration.name.clone(), declaration)]), generation: 1,
            ..rtdb_fold_persisted::meta::BranchTable::default()
        }, Timestamp::MIN)?;
    }
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let class = locality.as_ref().map(|(class, _)| class.clone()).unwrap_or_default();
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), meta, &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    ).with_declared_placements(&BTreeMap::from([(table.clone(), class)]))?;
    let catalog = head.catalog().with_table_catalog(Arc::new(head.snapshot().table_catalog().clone())).unwrap();
    let head = head.with_catalog(Arc::new(catalog));
    let key = SectionKey { table: table.clone(), identity: [2; 32], generation: 1 };
    let iid = head.snapshot().row_iid(&table, &id, locality.as_ref().map(|(_, cells)| cells))?;
    let mark = EraseMark { time: Timestamp(19), version: 0, ordinal: 1 };
    let source = VersionId { iid: iid.0, system_from: mark.time.0, version: mark.version, ordinal: mark.ordinal };
    let kept = VersionId { iid: [9; 16], ..source };
    let sources = [source, kept].into_iter().map(|version| (version, (None, PartitionDelta {
        corpus: CorpusDelta { documents: 1, length: 3, frequencies: BTreeMap::new() },
        ..PartitionDelta::default()
    }))).collect();
    let mut meta = (**head.meta).clone();
    meta.install_text_epochs(key.clone(), place.clone(), PlaceEpochs::from_sources(before, None, sources)?);
    let head = head.with_meta(Arc::new(meta));
    let record = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt, metadata: Metadata::default(), receipt_namespace: None,
        effects: vec![Effect::EraseVersions {
            table: table.clone(), id, iid, versions: vec![mark], ends_visible: false, kept_counts: Default::default(),
        }],
        admitted_at: erase.system_time, census_moment: erase.system_time, request: Some(request(idempotency_key)), adapter_frame: None,
        write_admission: None, reaction_retirements: None, opened: Default::default(), appended: None,
    };
    struct Recorded(ResolvedTransact);
    impl super::state::Decide for Recorded {
        fn decide<'v>(self, view: &super::state::View<'v>) -> Result<super::decide::Decision<'v>> {
            let author = super::decide::author::ClearedArm::of(&Effects::default())?.author();
            let vacant = Vacant::assumed(&self.0);
            let time = GrantedTime::at_head(view.cut, self.0.receipt.system_time, None)?;
            Ok(super::decide::Decision::Append { tx: self.0, typed: None, author, time, vacant })
        }
    }
    let resolved = super::state::prepare(&head, &memory, &ReadSet::empty(before), None, Recorded(record))?;
    let Resolved::Decided(append) = resolved else { panic!("erase should need no row reads") };
    let encoded = append.entry()?;
    let evidence = encoded.decode_section::<TextEraseCorrections>()?.unwrap();
    assert_eq!(evidence.source_transitions()[&(key.clone(), place.clone())].retired, BTreeSet::from([source]));
    let Some(EntryBatch::Application(decoded)) = EntryBatch::read(&encoded)? else {
        panic!("expected an application batch");
    };
    let record = TransactionRecord::Tx(decoded);
    if locality.is_some() {
        let mut legacy = (**head.meta).clone();
        legacy.install_text_epochs(key.clone(), b"legacy".to_vec(), PlaceEpochs::from_corpus(Version(2),
            CorpusDelta { documents: 1, length: 1, frequencies: BTreeMap::new() })?);
        let legacy = TransactState::new(head.clone().with_meta(Arc::new(legacy)), Arc::clone(&memory));
        assert!(legacy.index_reads(&record).is_empty(),
            "A numeric history at another place does not require the erased row");
    }
    let mut masks = LineageErasures::default();
    masks.erase_version(&table, iid, mark, (erase.system_time, erase.basis.position()));
    let mut replay = TransactState::new(head.with_lineage_erasures(Arc::new(masks)), memory);
    assert!(replay.index_reads(&record).is_empty());
    replay.apply(erase.basis.position(), record)?;
    let totals = |head: &DbHead, at| {
        let (_, stats) = head.text_epochs(&key, &place).unwrap().statistics(at, &[]).unwrap();
        (stats.documents, stats.length)
    };
    assert_eq!(totals(append.meta(), Version(2)), (1, 3));
    assert_eq!(totals(&replay.head().meta, Version(2)), (1, 3));
    assert_eq!(totals(&replay.head().meta, Version(3)), (1, 3));
    assert!(replay.head().meta.text_locations_of(&table, iid).next().is_none());
    Ok(())
}

#[test]
fn an_ordered_erase_replays_text_corrections_without_the_masked_versions() -> Result<()> {
    use rtdb_fold_persisted::sections::TextEraseCorrections;
    use rtdb_history::admission::SchemaAdmitted;
    use rtdb_index::section::SectionKey;
    use rtdb_text_epochs::epochs::{CorpusDelta, ErasePartition, PartitionDelta, PlaceEpochs, SampleSubtraction, StatisticsAxis};
    use rtdb_value::{coord::Version, schema::Schema};

    let idempotency_key = b"erase-text-replay";
    let receipt = receipt(idempotency_key);
    let erase = Cut { basis: receipt.basis, system_time: receipt.system_time };
    let before = Cut { basis: Basis::new(receipt.basis.database_id(), 2), system_time: Timestamp(20) };
    let mut meta = DbHead::genesis(receipt.basis.database_id()).advance(before)?.admit_schemas(
        SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID),
        &rtdb_fold_persisted::catalog::roots::base_inventory(),
    )?;
    let table = TableRef::new("app", "docs");
    let key = SectionKey { table: table.clone(), identity: [2; 32], generation: 1 };
    let place = b"here".to_vec();
    meta.install_text_epochs(key.clone(), place.clone(), PlaceEpochs::from_partitions(
        before, None, BTreeMap::from([(None, PartitionDelta {
            corpus: CorpusDelta { documents: 10, length: 10, frequencies: BTreeMap::new() },
            expiries: BTreeMap::new(),
        })]),
    )?);
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), meta, &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    ).with_declared_placements(&BTreeMap::from([(table.clone(), rtdb_value::id::PlacementClass::Home)]))?;
    let catalog = head.catalog().with_table_catalog(Arc::new(head.snapshot().table_catalog().clone())).unwrap();
    let head = head.with_catalog(Arc::new(catalog));
    let mut replay = TransactState::new(head.clone(), budget);
    let id = EntityId::Binary(rtdb_value::place::row_key(&place, b"gone"));
    let iid = head.snapshot().row_iid(&table, &id, None)?;
    let effects = vec![Effect::EraseVersions {
        table, id, iid,
        versions: vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(19), version: 0, ordinal: 0 }],
        ends_visible: false, kept_counts: Default::default(),
    }];
    let metadata = Metadata::default();
    let mut sections = metadata.sections(Timestamp(0), &head.snapshot().addresses())?;
    sections.text_erase = Some(TextEraseCorrections::new(erase, BTreeMap::from([((key.clone(), place.clone()),
        BTreeMap::from([(None, ErasePartition {
            published: [StatisticsAxis::Documents, StatisticsAxis::Length].map(|axis| SampleSubtraction {
                axis, from: Version(2), through: Version(2), count: 1,
            }).to_vec(),
            live: PartitionDelta {
                corpus: CorpusDelta { documents: -1, length: -1, frequencies: BTreeMap::new() },
                expiries: BTreeMap::new(),
            },
        })]),
    )]))?);
    let record = TransactionRecord::Tx(ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt, metadata, effects, receipt_namespace: None, admitted_at: Timestamp(30),
        census_moment: Timestamp(30), request: Some(request(idempotency_key)), adapter_frame: None, write_admission: None, reaction_retirements: None,
        opened: Default::default(), appended: None,
    });
    let Some(EntryBatch::Application(decoded)) = EntryBatch::read(&record.entry(&sections)?)? else {
        panic!("expected an application batch");
    };
    let decoded = TransactionRecord::Tx(decoded);
    assert!(replay.index_reads(&decoded).is_empty());
    replay.apply(3, decoded)?;
    let corrected = replay.head().meta.text_epochs(&key, &place).unwrap();
    for version in [Version(2), Version(3)] {
        let (_, stats) = corrected.statistics(version, &[]).unwrap();
        assert_eq!((stats.documents, stats.length), (9, 9));
    }
    Ok(())
}

#[test]
fn a_hold_release_has_a_hold_edit_and_a_transaction_batch() -> Result<()> {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let entry_of = |metadata: Metadata| -> Result<rtdb_log::segment_log::Entry<rtdb_format::log_record::ContinuingRecord>> {
        let sections = metadata.sections(Timestamp(0), &head.snapshot().addresses())?;
        let tx = ResolvedTransact {
            receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
            fingerprint: [9; 32], receipt: receipt(b"key"), metadata, effects: Vec::new(), receipt_namespace: None, admitted_at: Timestamp(30),
            census_moment: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, write_admission: None, reaction_retirements: None, opened: Default::default(), appended: None,
        };
        Ok(rtdb_log::segment_log::Entry {
            epoch: rtdb_value::coord::WriterEpoch(1), record: rtdb_format::log_record::ContinuingRecord::Beacon, fork: None,
            sections: TransactionRecord::Tx(tx).entry(&sections)?, witnessed: Vec::new(),
            coordinates: rtdb_history::frame_header::FrameCoordinates::default(),
        })
    };

    use crate::family::proto;

    let release = Metadata::of_message(proto::TransactionMetadata {
        hold: Some(proto::HoldStep {
            observed_at: Some(30),
            floor: Some(Timestamp::MIN.0),
            command: Some(proto::hold_step::Command::Release(proto::HoldRelease {
                id: Some(vec![1; 16]),
                owner: Some(vec![2; 32]),
            })),
        }),
        ..Default::default()
    })?;
    let retention = entry_of(release)?;
    {
        use rtdb_fold_persisted::{history::ScopedHoldEdit, sections::TxBatch};
        use rtdb_value::schema::Schema;
        let [hold, batch] = retention.sections.sections() else { panic!("expected a hold edit and a batch") };
        assert_eq!((hold.family(), hold.schema()), (ScopedHoldEdit::NAME, ScopedHoldEdit::ID));
        assert_eq!((batch.family(), batch.schema()), (TxBatch::NAME, TxBatch::ID));
    }

    Ok(())
}

#[test]
fn every_removal_kind_of_a_typed_row_is_one_row_removal_and_nothing_else_is() -> Result<()> {
    use rtdb_history::row_deadline::RowAddress;
    use rtdb_fold_core::erasure::EraseMark;
    let typed = TableRef::new("app", "orders");
    let plain = TableRef::new("public", "orders");
    let id = |key: &[u8]| EntityId::Binary(key.to_vec());
    let now = Timestamp(100);
    let cut = Cut { basis: Basis::new([1; 16], 7), system_time: now };
    let open = Interval::new(now, Timestamp::MAX)?;
    let effects = vec![
        Effect::Delete { table: typed.clone(), id: id(b"sql"), valid: open, units: Default::default() },
        Effect::DeletePlaced { table: typed.clone(), id: id(b"placed"), iid: rtdb_value::id::Iid::default(), valid: Interval::new(Timestamp(50), Timestamp::MAX)?, units: Default::default() },
        Effect::Erase { table: typed.clone(), id: id(b"erased") },
        Effect::EraseIid { table: typed.clone(), id: id(b"erased-placed"), iid: rtdb_value::id::Iid::default() },
        Effect::EraseVersions { table: typed.clone(), id: id(b"visible"), iid: rtdb_value::id::Iid::default(), versions: Vec::<EraseMark>::new(), ends_visible: true, kept_counts: Default::default() },
        Effect::EraseVersions { table: typed.clone(), id: id(b"history"), iid: rtdb_value::id::Iid::default(), versions: Vec::new(), ends_visible: false, kept_counts: Default::default() },
        Effect::Delete { table: typed.clone(), id: id(b"bounded"), valid: Interval::new(now, Timestamp(200))?, units: Default::default() },
        Effect::Delete { table: typed.clone(), id: id(b"future"), valid: Interval::new(Timestamp(150), Timestamp::MAX)?, units: Default::default() },
        Effect::Delete { table: plain.clone(), id: id(b"sql"), valid: open, units: Default::default() },
    ];
    let ended = [b"history".as_slice(), b"sql"].map(|key| rtdb_typed::submit::RowDeadlineAddress {
        key: rtdb_typed::submit::Key { table: typed.clone(), bytes: key.to_vec().into() }, role: "expire".into(),
    });
    let removals = super::db_writer::row_removals(cut, &Metadata::default(), &effects, &ended);
    let row = |key: &[u8]| RowAddress { table: typed.clone(), row_key: key.to_vec() };
    assert_eq!(removals.slots, [(row(b"history"), "expire".to_owned())].into(), "a removed row's slots go with it");
    assert_eq!(removals.rows, [row(b"sql"), row(b"placed"), row(b"erased"), row(b"erased-placed"), row(b"visible"), row(b"bounded")].into());
    assert!(removals.tables.is_empty());

    let mut metadata = Metadata::default();
    metadata.define(typed.clone(), BranchTable { dropped: true, generation: 3, ..BranchTable::default() });
    metadata.define(TableRef::new("app", "recreated"), BranchTable { generation: 7, ..BranchTable::default() });
    metadata.define(TableRef::new("app", "evolved"), BranchTable { generation: 3, ..BranchTable::default() });
    metadata.define(plain.clone(), BranchTable { dropped: true, generation: 7, ..BranchTable::default() });
    let removals = super::db_writer::row_removals(cut, &metadata, &[], []);
    assert_eq!(removals.tables, [typed, TableRef::new("app", "recreated")].into(), "a drop, and a drop the record redefines after");
    Ok(())
}

/// SHARD-v2 R44: a kept event is authenticated against the sealed record that ends it and the applying head before anything
/// settles: one naming another cut, owner, row, place, version, generation or database, or whose expiry evidence shows the row
/// expired at the cut, is refused `rtdb.shard/kept-event-forged`. GUESSED fixture (unrun): an unplaced table lies at `Home`,
/// whose owner is home (shard 0).
#[test]
fn a_kept_event_naming_another_cut_owner_row_or_an_expired_row_is_refused_before_it_settles() {
    use super::db_writer::{ErasedRow, authenticate_kept_event};
    use crate::record_effect::KeptCount;
    use rtdb_index::{kept_total::KeptEvent, projection::VersionId};
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let table = TableRef::new("app", "items");
    let meta = head.meta.define(table.clone(), rtdb_fold_persisted::meta::BranchTable::default(), Timestamp::MIN).unwrap();
    let generation = meta.table(&table).unwrap().generation;
    let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 4), system_time: Timestamp(50) };
    let versions = vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(20), version: 0, ordinal: 1 }];
    let erased = ErasedRow { table: &table, place: b"eu", iid: rtdb_value::id::Iid([6; 16]), versions: &versions };
    let event = KeptEvent {
        database: [1; 16], ended_at: 4, owner: 0, table: table.clone(), generation, projection: [4; 32], place: b"eu".to_vec(),
        version: VersionId { iid: [6; 16], system_from: 20, version: 0, ordinal: 1 }, deadline: Some(90),
    };
    let count = KeptCount { index: "total".into(), projection: [4; 32], event: Some(event.clone()), group: None };
    authenticate_kept_event(&head, &meta, cut, &erased, &count, &event).unwrap();
    let forged = [
        KeptEvent { database: [2; 16], ..event.clone() },
        KeptEvent { ended_at: 5, ..event.clone() },
        KeptEvent { owner: 1, ..event.clone() },
        KeptEvent { table: TableRef::new("app", "other"), ..event.clone() },
        KeptEvent { generation: generation + 1, ..event.clone() },
        KeptEvent { projection: [5; 32], ..event.clone() },
        KeptEvent { place: b"us".to_vec(), ..event.clone() },
        KeptEvent { version: VersionId { iid: [7; 16], ..event.version }, ..event.clone() },
        KeptEvent { version: VersionId { ordinal: 2, ..event.version }, ..event.clone() },
        KeptEvent { deadline: Some(50), ..event.clone() },
    ];
    for forged in forged {
        let refused = authenticate_kept_event(&head, &meta, cut, &erased, &count, &forged).unwrap_err();
        assert_eq!(refused.code, crate::errors::KEPT_EVENT_FORGED, "{forged:?}");
    }
}

#[test]
fn a_reservation_turn_is_outside_the_canonical_request() {
    let request = request_value(vec![7; 16]);
    let turned = request.clone().with_turn(rtdb_typed::reservation::Turn { attempt: None });
    assert!(turned.turn().is_some());
    assert_eq!(turned.canonical_request().unwrap(), request.canonical_request().unwrap());
}

/// trust.allium `DecisionClearance`: a restricted condition may inspect only the rows the request puts, in either arm, with a
/// label of its own cells the caller may write; every other row it names is refused before any version is read. (Unrun.)
#[test]
fn a_restricted_condition_is_cleared_only_at_rows_put_with_a_writable_label() {
    use rtdb_fold_persisted::meta::BranchTable;
    use rtdb_value::labels::{LabelScope, ReaderScope, Visibility};
    let docs = TableRef::new("public", "docs");
    let cut = rtdb_value::coord::TimedCut { basis: Basis::new([7; 16], 1), system_time: Timestamp(1) };
    let definition = BranchTable { visibility: Some(Visibility { column: "label".into() }), ..BranchTable::default() };
    let meta = DbHead::genesis([7; 16]).advance(cut).unwrap().define(docs.clone(), definition, Timestamp::MIN).unwrap();
    let write_only = ReaderScope::scoped(LabelScope { read: [b"elsewhere".to_vec()].into(), write: [b"low".to_vec()].into() }).for_decision();
    let putting = |otherwise: bool, label: &[u8]| {
        let mut request = request_value(vec![7; 16]);
        let rows = vec![RowEffect::Put { table: docs.clone(), rows: vec![Row {
            id: EntityId::String("a".into()), valid: None,
            cells: StructFields::from([("label".to_owned(), Cell::Value(Value::Binary(label.to_vec())))]),
        }], if_absent: false }];
        request.then.rows = if otherwise { Vec::new() } else { rows.clone() };
        request.otherwise.rows = if otherwise { rows } else { Vec::new() };
        request
    };
    let a = EntityId::String("a".into());
    for otherwise in [false, true] {
        let written = super::decide::WrittenRows::of(&putting(otherwise, b"low"), &meta, &write_only);
        assert!(written.names(&docs, &a));
        assert!(!written.names(&docs, &EntityId::String("b".into())));
    }
    assert!(!super::decide::WrittenRows::of(&putting(false, b"high"), &meta, &write_only).names(&docs, &a));
    assert!(!super::decide::WrittenRows::of(&putting(false, b""), &meta, &write_only).names(&docs, &a));
}

#[test]
fn a_disabled_reservation_authority_refuses_with_a_definite_typed_kind() {
    use rtdb_typed::reservation::Refusal;
    use rtdb_value::error::{Kind, OutcomeEffect, Retry, UnsupportedKind};

    let refused = reservation_refused(Refusal::Disabled);
    assert_eq!(refused.code, crate::errors::RESERVATION_DISABLED);
    assert_eq!(refused.kind, Kind::Unsupported(UnsupportedKind::ReservationDisabled));
    assert_eq!(refused.effect(), OutcomeEffect::NotApplied);
    assert_eq!(refused.kind.retry(), Retry::Never);
}

/// SHARD-v2 R60 §3: a restore's and a succession's reservation refusals are of the `CutUndone` kind under their own codes, and
/// carry the context the adapter's typed `Undone` refusal names: the restore's marker and cut, or the successor and its cut.
/// (Unrun.)
#[test]
fn a_restored_or_succeeded_reservation_refusal_names_its_marker_or_successor() {
    use rtdb_typed::reservation::{Refusal, RestoreFence, Succession};
    use rtdb_value::error::{ConflictKind, Kind};

    let fence = RestoreFence { through: 9, marker: 40, cap: 30, cap_time: Some(300) };
    let restored = reservation_refused(Refusal::Restored { database: [1; 16], fence });
    assert_eq!(restored.code, crate::errors::RESERVATION_RESTORED);
    assert!(restored.is(&Kind::Conflict(ConflictKind::CutUndone)));
    assert_eq!(restored.context.get("restored-marker").and_then(|marker| marker.as_u64()), Some(40));
    assert_eq!(restored.context.get("cap-position").and_then(|cap| cap.as_u64()), Some(30));
    assert_eq!(restored.context.get("cap-time").and_then(|time| time.as_i64()), Some(300));

    let succeeded = reservation_refused(Refusal::Succeeded(Succession { predecessor: [1; 16], successor: [2; 16], cut: 7, cut_time: Some(70) }));
    assert_eq!(succeeded.code, crate::errors::RESERVATION_SUCCEEDED);
    assert!(succeeded.is(&Kind::Conflict(ConflictKind::CutUndone)));
    assert_eq!(succeeded.context.get("database").and_then(|database| database.as_str()), Some("02".repeat(16).as_str()), "it names the successor");
    assert_eq!(succeeded.context.get("cap-position").and_then(|cut| cut.as_u64()), Some(7), "and the cut");
    assert_eq!(succeeded.context.get("predecessor").and_then(|database| database.as_str()), Some("01".repeat(16).as_str()));
}

#[test]
fn fence_premises_round_trip_and_bind_the_retry_and_the_publication_part() {
    use std::num::NonZeroU64;
    use rtdb_typed::fence::{FenceClaim, FenceId, FenceIncarnation, FenceKey, FenceLineage, FenceNamespace};
    use rtdb_value::coord::{DatabaseId, Version};
    use crate::publication::{Part, publish_intent};

    let claim = FenceClaim {
        fence: FenceId { namespace: FenceNamespace([5; 32]),
            key: FenceKey { lineage: FenceLineage::first(DatabaseId([6; 16])), slot: 9 } },
        value: NonZeroU64::new(4).unwrap(),
    };
    let empty = Part::new(Vec::new(), Vec::new(), None).unwrap();
    let claimed = empty.clone().with_fence_claims(vec![claim]);
    assert_ne!(publish_intent([1; 32], Some(&empty), None), publish_intent([1; 32], Some(&claimed), None));
    let part = Part::decode(&claimed.encode()).unwrap();
    let fences = FencePremises { claims: part.fence_claims().to_vec(), expected_incarnation: Some(FenceIncarnation {
        database: DatabaseId([6; 16]), marker: Version(10),
    }) };
    let request = request_value(vec![4; 16]).with_fence_premises(fences.clone()).unwrap();
    let decoded = request.canonical_request().unwrap().decode().unwrap();
    assert_eq!(decoded.fence_premises(), Some(&fences));
    let retry = |fences: &FencePremises| crate::adapter::bind_fence_fingerprint([7; 32], fences);
    assert_eq!(retry(&FencePremises::default()), [7; 32]);
    assert_ne!(retry(&fences), retry(&FencePremises { expected_incarnation: None, ..fences.clone() }));
    let other = FencePremises { claims: vec![FenceClaim { value: NonZeroU64::new(5).unwrap(), ..claim }], ..fences.clone() };
    assert_ne!(retry(&fences), retry(&other));

    let head = rtdb_fold_persisted::history::DbHead::genesis([6; 16]);
    let gate = FenceGate::for_predecessor(&head, None);
    assert_eq!(gate.require_incarnation(fences.expected_incarnation), Err(rtdb_typed::submit::Refusal::IncarnationChanged));
    assert_eq!(gate.require_incarnation(Some(head.fence_incarnation())), Ok(()));
}

#[test]
fn r123_xact_cover_folds_at_the_logical_cut_on_coordinator_and_terminal_replay() -> Result<()> {
    use crate::family::{proto, typed};
    use rtdb_typed::{model::TableName, submit::{Branch, DeleteValidTime, Mutation, Submit, Write}};
    use rtdb_fold_persisted::history::custody_edep::{CustodyEdep};
    use rtdb_value::{coord::{Cut, DatabaseId, LogId, TimedCut, Version}, place::row_key, schema::Schema};

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(budget), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let first = 0;
    let next = 7;
    let log = LogId::of(DatabaseId([1; 16]));
    let table = TableName::new("app", "notes").unwrap();
    let principal = [6; 32];
    let retry_key = test_key(&[5; 16]);
    let request = GuardedWrite::adapter(principal, Submit {
        fence_lineage: None, blinding: None,
        database_id: log.bytes(), retry_key: retry_key.clone(), guards: Vec::new(),
        ops: vec![Mutation::Delete { table: table.clone(), place: b"home".to_vec(), id: b"a".to_vec(), units: Default::default() }],
        alternative: None, within: None,
    }).with_custody_edep(Some(next.clone()))?;
    let submission = request.adapter.as_ref().unwrap();
    let fingerprint = crate::adapter::ordered_fingerprint(submission, &submission.submit, None).unwrap();
    let write = Write::Delete { table, key: row_key(b"home", b"a"), valid: DeleteValidTime::All, units: Default::default() };
    let frame = proto::SubmitFrame {
        database_id: Some(log.bytes().to_vec()), predecessor_position: Some(2), predecessor_time: Some(20),
        position: Some(3), time: Some(30), observed: Some(30), principal: Some(principal.to_vec()),
        retry_key: Some(retry_key.into_bytes()), fingerprint: Some(fingerprint.to_vec()),
        outcome: Some(proto::submit_frame::Outcome::Writes(proto::submit_frame::Writes {
            branch: Some(typed::branch(Branch::Primary)), writes: vec![typed::write(&write)], ..Default::default()
        })),
        ..Default::default()
    }.encode_to_vec();
    let effects = vec![Effect::Delete { table: TableRef::new("app", "notes"), id: EntityId::String("a".into()), valid: Interval::ALL, units: Default::default() }];
    let mut metadata = Metadata::default();
    metadata.set_custody_edep(Some(next), &effects);
    let tx = TransactionRecord::Tx(ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint, receipt: Receipt { basis: Basis::new([1; 16], 3), ..receipt(request.key.as_bytes()) },
        metadata, receipt_namespace: Some(principal), effects,
        admitted_at: Timestamp(30), census_moment: Timestamp(30), request: Some(RecordedRequest::of(&request, Answered::Applied(Branch::Primary))?),
        adapter_frame: Some(frame), write_admission: None, reaction_retirements: None, opened: Default::default(), appended: None,
    });
    let payload = tx.carried_payload()?;
    assert_eq!(TransactionRecord::from_carried(payload.as_ref())?.carried_payload()?, payload);

    let at = |version| TimedCut { basis: Cut::new([1; 16], version), system_time: Timestamp(10 * version as i64) };
    let base = head.meta.advance(at(1))?.with_custody_edep(&CustodyEdep(first.clone()))?;
    let expected = first.max(next);
    let version = 3;
    let share = payload.as_ref();
    assert!(share.sections.iter().any(|entry| entry.family() == CustodyEdep::NAME));
    let TransactionRecord::Tx(resolved) = TransactionRecord::from_carried(share)?;
    let installed = resolved.metadata().fold(&base.advance(at(version))?, Timestamp::MIN, &head.snapshot().addresses())?;
    assert_eq!(installed.index().edep_at(Version(2)), Some(first));
    assert_eq!(installed.index().edep_at(Version(version)), Some(expected));
    Ok(())
}

#[tokio::test]
async fn an_ordered_fence_end_has_no_row_writes_and_replays_its_receipt() -> Result<()> {
    use std::num::NonZeroU64;
    use rtdb_fold_persisted::{head::HeadState, history::DbHead, persisted::{ReadSet, prefetch, read_admission}};
    use rtdb_typed::fence::{FenceId, FenceIssuer, FenceKey, FenceLineage, FenceLineageName, FenceNamespace, FenceRegister, FenceValue, FenceWrite};
    use rtdb_value::coord::{DatabaseId, LogId, TimedCut};

    let database = DatabaseId([7; 16]);
    let principal = [8; 32];
    let actor = rtdb_typed::fence::FenceActor::new([5; 32]);
    let lineage_name = FenceLineageName::new("installation-a").unwrap();
    let namespace = FenceNamespace::of_lineage(actor, &lineage_name);
    let lineage = FenceLineage::first(database);
    let key = FenceKey { lineage, slot: 1 };
    let fence = FenceId { namespace, key };
    let issuer = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
    let mut floors = FenceRegister::default();
    floors.mark_enrolled(namespace, database, issuer).unwrap();
    floors.raise(fence, FenceValue::At(NonZeroU64::MIN), rtdb_value::coord::Version(0));
    floors.clear_claim_enrollments();
    let meta = DbHead::genesis(database.0).with_fence_floors(floors);
    let incarnation = meta.fence_incarnation();
    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), meta, &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, memory);
    let submit = rtdb_typed::submit::Submit {
        fence_lineage: Some(lineage_name), blinding: None,
        database_id: LogId::of(database).bytes(), retry_key: test_key(&[9; 16]), guards: Vec::new(),
        ops: vec![rtdb_typed::submit::Mutation::Fence(FenceWrite::Raise { key, value: FenceValue::Sealed, issued_under: None })],
        alternative: None, within: None,
    };
    let request = GuardedWrite::adapter(principal, submit.clone()).with_fence_actor(Some(actor));
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    let predecessor = state.cut();
    let mut reads = ReadSet::empty(predecessor);
    let mut budget = read_admission(4 << 20)?;
    let append = loop {
        match state.resolve(&request, &reads, 1, Timestamp(20), &[], &claims)? {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), &buffers, &keys, predecessor, &mut budget).await?)?,
            Resolved::Decided(append) => break append,
            _ => panic!("the fence end orders a new floor"),
        }
    };
    let record = append.into_record();
    let TransactionRecord::Tx(tx) = &record;
    let frame = crate::adapter::SubmitFrame::decode(tx.adapter_frame().unwrap())?;
    let rtdb_typed::judge::BatchOutcome::Writes { writes, .. } = frame.outcome() else { panic!("the frame carries fence evidence") };
    assert!(writes.is_empty());
    let receipt = state.apply_prefetched(&buffers, 1, record).await?.unwrap();
    let cut = TimedCut { basis: receipt.basis, system_time: receipt.system_time };
    assert_eq!(state.head().meta.fence_floors().get(fence).unwrap().value, FenceValue::Sealed);
    let retry_reads = prefetch(state.head(), &buffers, &state.read_keys(&request, None), cut, &mut budget).await?;
    let Resolved::Answered(replayed) = state.resolve(&request, &retry_reads, 2, Timestamp(30), &[], &claims)?
        else { panic!("a retained fence end answers before a fresh decision") };
    assert!(replayed.replayed);
    assert_eq!(replayed.basis, receipt.basis);

    Ok(())
}

pub(super) async fn prepare_typed(
    state: &TransactState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, request: &GuardedWrite, position: u64,
    authority: Option<WriteAuthority<'_>>,
) -> Result<PreparedAppend> {
    match resolve_typed(state, buffers, request, position, authority).await? {
        Resolved::Decided(append) => Ok(append),
        Resolved::Answered(receipt) => panic!("expected an append, got {receipt:?}"),
        Resolved::NeedReads(_) | Resolved::NotYet { .. } => panic!("the request has its reads and no lower time bound"),
    }
}

/// Decides `request` with every read that it needs.
async fn resolve_typed(
    state: &TransactState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, request: &GuardedWrite, position: u64,
    authority: Option<WriteAuthority<'_>>,
) -> Result<Resolved> {
    use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};

    let predecessor = state.cut();
    let mut reads = ReadSet::empty(predecessor);
    let mut budget = read_admission(4 << 20)?;
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    loop {
        let now = Timestamp(20 * position as i64);
        let resolved = match authority {
            Some(authority) => state.resolve_scoped(request, &reads, position, now, &[], &claims, authority),
            None => state.resolve(request, &reads, position, now, &[], &claims),
        }?;
        match resolved {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), buffers, &keys, predecessor, &mut budget).await?)?,
            resolved => return Ok(resolved),
        }
    }
}

/// Two stagings of one record over one predecessor wrote the same rows in every table they name, the receipt ledger and the
/// erased rows included.
fn assert_same_rows(
    author: &rtdb_fold_persisted::live::StagedWrite, replay: &rtdb_fold_persisted::live::StagedWrite,
) -> Result<()> {
    assert_eq!((author.predecessor(), author.tx_key()), (replay.predecessor(), replay.tx_key()));
    assert_eq!(author.tables().keys().collect::<Vec<_>>(), replay.tables().keys().collect::<Vec<_>>());
    assert!(author.tables().contains_key(&receipts_table()), "every record writes its receipt row");
    for (table, left) in author.tables() {
        let right = &replay.tables()[table];
        assert_eq!(left.row_count(), right.row_count(), "{table:?}");
        assert_eq!(left.column_types(), right.column_types(), "{table:?}");
        assert_eq!(left.declared_columns(), right.declared_columns(), "{table:?}");
        assert_eq!(left.placement(), right.placement(), "{table:?}");
        let (Some(left), Some(right)) = (left.batch(), right.batch()) else { continue };
        assert_eq!(left.headers(), right.headers(), "{table:?}");
        for row in 0..left.len() {
            assert_eq!(left.view().read_event(row)?, right.view().read_event(row)?, "{table:?} row {row}");
        }
    }
    assert_eq!(author.erases()?, replay.erases()?);
    Ok(())
}

/// The reads of a build that takes every version of each written row.
struct WholeHistories<'a>(&'a ReadSet);

impl RowHistories for WholeHistories<'_> {
    fn believed(&self, table: &TableRef, iid: rtdb_value::id::Iid, _: Timestamp) -> Result<&[rtdb_format::event::StoredEvent]> { self.0.point(table, iid) }

    fn history(&self, table: &TableRef, iid: rtdb_value::id::Iid) -> Result<&[rtdb_format::event::StoredEvent]> { self.0.point(table, iid) }

    fn shown(&self, read: &rtdb_fold_persisted::persisted::ShownRead) -> Result<&rtdb_fold_persisted::persisted::Shown> { self.0.shown(read) }

    fn place_rows(&self, table: &TableRef, place: &[u8]) -> Result<Vec<&[rtdb_format::event::StoredEvent]>> { RowHistories::place_rows(self.0, table, place) }

    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<&[rtdb_format::event::StoredEvent]>> { RowHistories::catalog_rows(self.0, table) }
}

/// `record` stages the same rows, index entries, deadlines and sections at `state` from the versions that stand as from every
/// version. So a record that a build with the whole histories ordered replays to what that build derived.
async fn assert_whole_histories_derive_the_same(
    state: &TransactState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, record: &ResolvedTransact,
) -> Result<()> {
    use rtdb_fold_persisted::persisted::{prefetch, replay_admission};

    let ordered = TransactionRecord::Tx(record.clone());
    let Some((standing, _funded)) = state.derivation_reads(buffers, &ordered).await? else { return Ok(()) };
    let rows: BTreeSet<ReadKey> = state.index_reads(&ordered).into_iter().filter_map(|key| match key {
        ReadKey::Believed { table, iid, .. } => Some(ReadKey::Point { table, iid }),
        _ => None,
    }).collect();
    let whole = prefetch(state.head(), buffers, &rows, standing.clone(), &mut replay_admission()?).await?;
    let new = state::stage_record(state.head(), record, state::Route::Replay, state.memory(), &standing)?;
    let old = state::stage_record(state.head(), record, state::Route::Replay, state.memory(), &WholeHistories(&whole))?;
    assert_same_rows(&old.write, &new.write)?;
    assert_eq!(old.write.index(), new.write.index());
    assert_eq!(old.write.automatic_expiries(), new.write.automatic_expiries());
    assert_eq!(old.sections, new.sections);
    assert_eq!(old.meta.snapshots()?, new.meta.snapshots()?);
    Ok(())
}

/// A typed database whose `app.seats` total `charges` bounds `amount` at 5, its define adopted at position 1, and a follower
/// holding the same head.
struct BoundedSeats {
    author: TransactState,
    follower: TransactState,
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
}

impl BoundedSeats {
    const DATABASE: rtdb_value::coord::DatabaseId = rtdb_value::coord::DatabaseId([7; 16]);

    fn table() -> rtdb_typed::model::TableName { rtdb_typed::model::TableName::new("app", "seats").unwrap() }

    async fn new() -> Result<Self> { Self::over(false).await }

    /// Seats whose rows hold over valid time where `period` is set.
    async fn over(period: bool) -> Result<Self> { Self::opened(DbHead::genesis(Self::DATABASE.0), period).await }

    /// Seats whose first submission follows `meta`.
    async fn opened(meta: DbHead, period: bool) -> Result<Self> {
        use rtdb_typed::model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TotalBound};
        use rtdb_typed::submit::Mutation;

        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
        let head = HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), meta, &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
        let mut author = TransactState::new(head, Arc::clone(&memory));
        let column = |name: &str| ColumnDef { name: name.into(), ty: ColumnType::Int64, nullable: true, backfill: None };
        let define = Mutation::Define(TableDef {
            table: Self::table(),
            columns: vec![column("amount"), column("note")],
            indexes: vec![IndexDef {
                name: "charges".into(),
                kind: IndexKind::Total {
                    group_by: Vec::new(), sums: vec!["amount".into()], keeps_erased: false,
                    overflow: Default::default(), on_expire: Default::default(),
                    bound: Some(TotalBound::new("amount".into(), 5, Vec::new())),
                },
            }],
            valid_mode: period.into(), expires: false, place_by: None,
            domain: None,
        });
        let append = prepare_typed(&author, &buffers, &Self::request(1, vec![define], DecisionVisibility::unrestricted()), 1, None).await?;
        assert_eq!(author.adopt_prepared(&append)?.outcome, Outcome::Then);
        let follower = TransactState::new(author.head().clone(), memory);
        Ok(Self { author, follower, buffers })
    }

    /// A put of seat `id`, debiting `amount` against the bound where it is present and refusing a crossing.
    fn put(id: u8, amount: Option<i64>, note: i64) -> rtdb_typed::submit::Mutation {
        use rtdb_typed::{model::Value, submit::{BoundDebit, BoundDebits, BoundDisposition, BoundGroup, Mutation, PutRow, Term}};

        let debits = amount.map(|_| BoundDebit {
            group: BoundGroup { table: Self::table(), index: "charges".into(), scope: Vec::new() },
            disposition: BoundDisposition::Refuse,
        });
        let cell = |value: Option<i64>| Term::Value(value.map_or(Value::Null, Value::Int64));
        Mutation::Put {
            table: Self::table(),
            row: PutRow {
                bound_debits: BoundDebits::new(debits.into_iter().collect()).unwrap(),
                id: vec![id], place: b"home".to_vec(), units: Default::default(),
                valid_from: None, valid_to: None, expires: None,
                columns: [("amount".into(), cell(amount)), ("note".into(), cell(Some(note)))].into(),
            },
        }
    }

    /// A put of `amount` that holds over `valid`, with the units it carries.
    fn put_over(id: u8, amount: i64, valid: std::ops::Range<i64>, units: &[&[u8]]) -> rtdb_typed::submit::Mutation {
        use rtdb_typed::submit::{Instant, Mutation};
        let Mutation::Put { table, mut row } = Self::put(id, Some(amount), 0) else { unreachable!("a put") };
        row.units = units.iter().map(|unit| unit.to_vec()).collect();
        (row.valid_from, row.valid_to) = (Some(Instant::At(valid.start)), Some(Instant::At(valid.end)));
        Mutation::Put { table, row }
    }

    fn request(key: u8, ops: Vec<rtdb_typed::submit::Mutation>, visibility: DecisionVisibility) -> GuardedWrite {
        GuardedWrite::adapter_admitted([8; 32], rtdb_typed::submit::Submit {
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(Self::DATABASE).bytes(), retry_key: test_key(&[key.max(1); 16]), guards: Vec::new(),
            ops, alternative: None, within: None,
        }, visibility)
    }

    /// `owner` once its ledger retired every erase through `through`.
    fn retired(owner: &TransactState, through: u64) -> TransactState {
        let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
        masks.retire_through(Self::DATABASE.0, through);
        TransactState::new(owner.head().with_lineage_erasures(Arc::new(masks)), Arc::clone(owner.memory()))
    }

    /// Decides `request` at `position` and has the author adopt it and the follower replay the entry it appends.
    async fn adopt_and_replay(&mut self, request: &GuardedWrite, position: u64) -> Result<Receipt> {
        let append = prepare_typed(&self.author, &self.buffers, request, position, None).await?;
        self.adopt_and_replay_prepared(append, position).await
    }

    /// The author installs the rows its decision staged, and the follower those it stages from the decoded entry.
    async fn adopt_and_replay_prepared(&mut self, append: PreparedAppend, position: u64) -> Result<Receipt> {
        let Some(EntryBatch::Application(record)) = EntryBatch::read(&append.entry()?)?
            else { panic!("expected an application entry at {position}") };
        assert_whole_histories_derive_the_same(&self.follower, &self.buffers, &record).await?;
        let adopted = self.author.adopt_prepared(&append)?;
        let replayed = self.follower.apply_prefetched_staged(&self.buffers, position, TransactionRecord::Tx(record)).await?;
        assert_eq!(replayed.receipt.as_ref(), Some(&adopted));
        assert_same_rows(append.write(), &replayed.staged.unwrap())?;
        assert_eq!(self.follower.cut(), self.author.cut());
        assert_eq!(self.follower.head().meta.snapshots()?, self.author.head().meta.snapshots()?, "a replay reaches the author's head");
        Ok(adopted)
    }

    /// Dispatches a family erase resolution at `position`, under a witness whose ceiling is the time it asks for.
    async fn resolve(&self, erase: &rtdb_fold_core::erasure::FamilyErase, position: u64) -> Result<crate::decide::Dispatched> {
        self.resolve_after(self.author.cut().predecessor_time(), erase, position).await
    }

    /// The same under a grant whose predecessor is `granted_after`.
    async fn resolve_after(
        &self, granted_after: Option<Timestamp>, erase: &rtdb_fold_core::erasure::FamilyErase, position: u64,
    ) -> Result<crate::decide::Dispatched> {
        let member = self.author.cut().basis.database_id();
        self.resolve_part(granted_after, crate::request::FamilyResolution::new(member, erase.clone(), 0), position).await
    }

    /// Decides one part of a resolution.
    async fn resolve_part(
        &self, granted_after: Option<Timestamp>, resolution: crate::request::FamilyResolution, position: u64,
    ) -> Result<crate::decide::Dispatched> {
        self.dispatch(granted_after, crate::request::Request::Resolve(resolution), position).await
    }

    /// Decides a request of the writer's own.
    async fn dispatch(
        &self, granted_after: Option<Timestamp>, request: crate::request::Request, position: u64,
    ) -> Result<crate::decide::Dispatched> {
        use crate::{decide::{DecisionContext, Dispatched, dispatch_request}, model::Frame};
        use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};

        let head = self.author.head();
        let now = Timestamp(20 * position as i64);
        let time = GrantedTime { predecessor: granted_after, request: crate::system_time::TimeReq::Observed(now.0), lead: None };
        let frame = Frame::at(rtdb_value::coord::Version(position)).granted(time).with_census_moment(now).with_witnessed_upper(now);
        let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
        let mut reads = ReadSet::empty(head.cut());
        let mut budget = read_admission(4 << 20)?;
        loop {
            let context = DecisionContext::for_kernel(frame, now, Timestamp::MIN, &claims);
            match dispatch_request(head, self.author.memory(), &reads, &request, context)? {
                Dispatched::NeedReads(keys) => reads.merge(prefetch(head, &self.buffers, &keys, head.cut(), &mut budget).await?)?,
                decided => return Ok(decided),
            }
        }
    }
}

/// A counter that every commit writes again has one version that stands. Neither the decision of the next add nor its replay
/// asks for the versions behind it.
#[tokio::test]
async fn an_add_to_a_counter_reads_the_version_that_stands_and_not_its_history() -> Result<()> {
    use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};
    use rtdb_typed::submit::{BoundedAdd, Mutation};

    let mut seats = BoundedSeats::new().await?;
    let unrestricted = DecisionVisibility::unrestricted;
    let add = |key| BoundedSeats::request(key, vec![Mutation::Add(BoundedAdd {
        table: BoundedSeats::table(), place: b"home".to_vec(), id: vec![1], column: "note".into(), delta: 1, min: 0, max: i64::MAX,
        overflow: rtdb_index::total::Overflow::Refuse, expires: None, units_on_create: Default::default(), bindings: Vec::new(),
        bound_debits: Default::default(),
    })], unrestricted());
    seats.adopt_and_replay(&BoundedSeats::request(2, vec![BoundedSeats::put(1, None, 0)], unrestricted()), 2).await?;
    for key in 3..=60 {
        assert_eq!(seats.adopt_and_replay(&add(key), u64::from(key)).await?.outcome, Outcome::Then);
    }

    let table = BoundedSeats::table().table_ref();
    let iid = seats.author.head().snapshot().row_iid(&table, &EntityId::Binary(rtdb_value::place::row_key(b"home", &[1])), None)?;
    let whole = ReadKey::Point { table: table.clone(), iid };
    let request = add(61);
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    let mut budget = read_admission(4 << 20)?;
    let mut keys = seats.author.read_keys(&request, None);
    let mut reads = ReadSet::empty(seats.author.cut());
    let append = loop {
        assert!(!keys.contains(&whole), "the decision asks for the whole history");
        reads.merge(prefetch(seats.author.head(), &seats.buffers, &keys, seats.author.cut(), &mut budget).await?)?;
        match seats.author.resolve(&request, &reads, 61, Timestamp(1_220), &[], &claims)? {
            Resolved::NeedReads(more) => keys = more,
            Resolved::Decided(append) => break append,
            _ => panic!("a new request is decided"),
        }
    };
    assert_eq!(reads.believed(&table, iid, Timestamp::MIN)?.len(), 1);
    let replay = seats.follower.index_reads(append.record());
    assert!(replay.contains(&ReadKey::Believed { table, iid, from: Timestamp::MIN }) && !replay.contains(&whole));
    Ok(())
}

/// A node without a free byte refuses no ordered record. The replay waits until the turn beyond the node's memory is free.
#[tokio::test]
async fn a_replay_waits_for_its_turn_beyond_the_memory_of_the_node_and_gives_it_back() -> Result<()> {
    use std::{future::Future, task::{Context, Poll, Waker}};

    let seats = BoundedSeats::new().await?;
    let put = BoundedSeats::request(2, vec![BoundedSeats::put(1, Some(1), 0)], DecisionVisibility::unrestricted());
    let append = prepare_typed(&seats.author, &seats.buffers, &put, 2, None).await?;
    let node = rtdb_budget::memory::MemoryBudget::new(0);
    let replay = TransactState::new(seats.follower.head().clone(), Arc::clone(&node));

    let erase = node.overdraft();
    let held = erase.reserve(1)?;
    let mut reads = Box::pin(replay.derivation_reads(&seats.buffers, append.record()));
    for _ in 0..1_000 {
        assert!(matches!(reads.as_mut().poll(&mut Context::from_waker(Waker::noop())), Poll::Pending));
        tokio::task::yield_now().await;
    }
    drop(held);
    let read = reads.await?;
    assert!(read.is_some() && node.overdraft().reserve(1).is_err(), "the turn lasts until the record is applied");
    drop(read);
    assert!(node.overdraft().reserve(1).is_ok());
    Ok(())
}

/// The ledger names no row of a retired erase, so a guard from before it reads again, whatever rows it asks for. The decision is
/// in the record: a follower that knows of the retirement replays a write that the author accepted without it.
#[tokio::test]
async fn a_guard_from_before_a_retired_erase_reads_again_and_no_replay_asks() -> Result<()> {
    use rtdb_typed::{filter::{Predicate, ValidSelect}, submit::{Evidence, Guard, Refusal}};

    let guarded = |key: u8, since| {
        let mut request = BoundedSeats::request(key, vec![BoundedSeats::put(key, None, 0)], DecisionVisibility::unrestricted());
        request.adapter.as_mut().unwrap().submit.guards = vec![Guard::Unchanged { since, predicate: Predicate {
            table: BoundedSeats::table(), places: [b"elsewhere".to_vec()].into(), families: Default::default(),
            valid: ValidSelect::All, filter: None,
        } }];
        request
    };
    let mut seats = BoundedSeats::new().await?;
    for key in 2..=3 {
        let put = BoundedSeats::request(key, vec![BoundedSeats::put(key, None, 0)], DecisionVisibility::unrestricted());
        seats.adopt_and_replay(&put, u64::from(key)).await?;
    }
    seats.follower = BoundedSeats::retired(&seats.follower, 3);
    let first = seats.adopt_and_replay(&guarded(4, 2), 4).await?;
    assert_eq!(first.outcome, Outcome::Then);

    seats.author = BoundedSeats::retired(&seats.author, 3);
    let Resolved::Answered(retry) = resolve_typed(&seats.author, &seats.buffers, &guarded(4, 2), 5, None).await? else {
        panic!("a retry decides nothing")
    };
    assert_eq!(retry, Receipt { replayed: true, ..first });
    let Resolved::Answered(refused) = resolve_typed(&seats.author, &seats.buffers, &guarded(5, 2), 5, None).await? else {
        panic!("a retired basis records nothing")
    };
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::BasisRetired { guard: 0, floor: rtdb_value::coord::Version(4) })));
    assert_eq!(seats.adopt_and_replay(&guarded(5, 3), 5).await?.outcome, Outcome::Then);
    Ok(())
}

/// A recorded answer from before a retired erase is no witness any more, also where nothing changed at its places. One recorded
/// since the erase stands.
#[tokio::test]
async fn an_answer_from_before_a_retired_erase_is_an_invalid_witness() -> Result<()> {
    use rtdb_typed::{
        filter::{Predicate, ValidSelect}, model::TableDef, query::{Answer, Query, Shape}, read::TypedAnswer,
        recorded_answer::{RecordedAnswer, recipe_digest}, submit::{Evidence, Guard, Refusal},
    };

    let count = Query {
        predicate: Predicate {
            table: BoundedSeats::table(), places: [b"elsewhere".to_vec()].into(), families: Default::default(),
            valid: ValidSelect::All, filter: None,
        },
        shape: Shape::Count, staged: Default::default(), section_after: None,
    };
    let none = TypedAnswer {
        def: Arc::new(TableDef {
            table: BoundedSeats::table(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: false,
            place_by: None, domain: None,
        }),
        visibility_column: None, uncovered_fields: Default::default(), answer: Answer::Count(0), section_footprint: None,
        series_digest: None, row_erasure: None, count_contributors: None, row_system_from: None,
    };
    let recorded = |owner: &TransactState| {
        let cut = owner.cut();
        RecordedAnswer::observed(
            cut, owner.head().meta.incarnation_at(cut.basis.position()), &rtdb_value::labels::ReaderScope::Unrestricted, &count, &none,
        ).unwrap().expect("a count is recorded")
    };
    let guarded = |key: u8, answer: &RecordedAnswer| {
        let (sealed, recipe) = (vec![7; 24], vec![2; 48]);
        let mut request = BoundedSeats::request(key, vec![BoundedSeats::put(key, None, 0)], DecisionVisibility::unrestricted());
        let adapter = request.adapter.as_mut().unwrap();
        adapter.answers.insert((sealed.clone(), recipe_digest(&recipe)), Ok(answer.clone()));
        adapter.submit.guards = vec![Guard::Answer { sealed, recipe }];
        request
    };
    let put = |key: u8| BoundedSeats::request(key, vec![BoundedSeats::put(key, None, 0)], DecisionVisibility::unrestricted());

    let mut seats = BoundedSeats::new().await?;
    seats.adopt_and_replay(&put(2), 2).await?;
    let before = recorded(&seats.author);
    seats.adopt_and_replay(&put(3), 3).await?;
    let since = recorded(&seats.author);
    assert_eq!(seats.adopt_and_replay(&guarded(4, &before), 4).await?.outcome, Outcome::Then, "nothing changed at its places");

    seats.author = BoundedSeats::retired(&seats.author, 3);
    let Resolved::Answered(refused) = resolve_typed(&seats.author, &seats.buffers, &guarded(5, &before), 5, None).await? else {
        panic!("an invalid witness records nothing")
    };
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::InvalidReadWitness { guard: 0, answer_floor: None })));
    assert_eq!(seats.adopt_and_replay(&guarded(5, &since), 5).await?.outcome, Outcome::Then);
    Ok(())
}

#[tokio::test]
async fn a_family_erase_resolution_refuses_a_grant_from_before_its_head() -> Result<()> {
    let mut seats = BoundedSeats::new().await?;
    let put = BoundedSeats::request(2, vec![BoundedSeats::put(1, Some(1), 0)], DecisionVisibility::unrestricted());
    seats.adopt_and_replay(&put, 2).await?;
    let erase = rtdb_fold_core::erasure::FamilyErase {
        issuer: [1; 16], position: 9, units: [rtdb_value::unit_digest::UnitDigest::of(b"unit/subject").0].into(),
    };
    let last = seats.author.cut().predecessor_time().unwrap();

    assert_eq!(seats.resolve_after(Some(Timestamp(last.0 - 1)), &erase, 3).await.err(), Some(crate::errors::invalid_record()));
    assert!(seats.resolve_after(Some(last), &erase, 3).await.is_ok());
    Ok(())
}

/// The writer's own record of held copies carries no frame, and its copies are typed rows. The writer stages them under their
/// byte ids, and so does a follower.
#[tokio::test]
async fn a_record_of_held_copies_puts_them_under_their_byte_ids() -> Result<()> {
    use crate::{decide::Dispatched, request::{HeldCopies, HeldCopiesWork, Request}};
    use rtdb_typed::{model::{Row, ValidTime, Value, legal_hold_definition}, submit::{HeldUnit, Hold, HoldAt, UnitVersion, VersionAt}};
    use rtdb_value::unit_digest::{UnitDigest, held_preparation};

    let mut seats = BoundedSeats::new().await?;
    let closed = b"unit/subject".to_vec();
    let image = Row {
        id: vec![1], place: b"home".to_vec(), units: [closed.clone()].into(), valid: ValidTime::ALWAYS, expires: None,
        columns: [("amount".into(), Value::Int64(1)), ("note".into(), Value::Int64(0))].into(),
    };
    let source = UnitVersion {
        table: BoundedSeats::table(), key: image.key(), version: VersionAt { system_from: Timestamp(1), version: 1, ordinal: 0 },
        units: image.units.clone(), row: None, origin: 1,
    };
    let hold = Hold { id: b"hold".to_vec(), at: HoldAt::Source, on: [(closed.clone(), HeldUnit::MayBeGone)].into(), rows: [].into() };
    let mark = held_preparation(&[3; 32]);
    let unit = UnitDigest::of(&mark).0;
    let mut copy = rtdb_typed::judge::held_copy(&hold, &source, &image, &[closed].into(), Some(BoundedSeats::DATABASE));
    copy.units.insert(mark);
    let key = copy.key();
    let request = Request::HeldCopies(HeldCopies {
        member: BoundedSeats::DATABASE.0, unit, part: 0, work: HeldCopiesWork::Write { copies: vec![copy], custody_edep: None },
    });

    let granted_after = seats.author.cut().predecessor_time();
    let Dispatched::Decided(append) = seats.dispatch(granted_after, request, 2).await? else { panic!("the first part appends") };
    let TransactionRecord::Tx(tx) = append.record();
    let held = legal_hold_definition().table.table_ref();
    let ids: Vec<_> = tx.effects().iter().filter_map(|effect| match effect {
        Effect::Put { table, cells, .. } if *table == held => cells.get("_id").cloned(),
        _ => None,
    }).collect();
    assert_eq!(ids, [rtdb_value::value::Value::Binary(key)]);
    seats.adopt_and_replay_prepared(append, 2).await?;
    assert_eq!(seats.follower.head().meta.open_held_copies().map(|open| open.unit), Some(unit));
    Ok(())
}

/// A member's resolution ends the rows its own history holds, so the bound that charged them has their room again. A retry of
/// the same family erase answers the first receipt and refunds nothing more.
#[tokio::test]
async fn a_family_erase_resolution_refunds_the_bound_of_each_row_it_ends_once() -> Result<()> {
    use crate::decide::Dispatched;
    use rtdb_typed::submit::Mutation;

    let mut seats = BoundedSeats::new().await?;
    let unit = b"unit/subject".to_vec();
    let Mutation::Put { table, mut row } = BoundedSeats::put(1, Some(3), 0) else { unreachable!("a put") };
    row.units = [unit.clone()].into();
    let held = vec![Mutation::Put { table, row }, BoundedSeats::put(2, Some(2), 0)];
    let unrestricted = DecisionVisibility::unrestricted;
    assert_eq!(seats.adopt_and_replay(&BoundedSeats::request(2, held, unrestricted()), 2).await?.outcome, Outcome::Then);

    let erase = rtdb_fold_core::erasure::FamilyErase {
        issuer: [1; 16], position: 9, units: [rtdb_value::unit_digest::UnitDigest::of(&unit).0].into(),
    };
    let Dispatched::Decided(append) = seats.resolve(&erase, 3).await? else { panic!("a first resolution appends") };
    seats.adopt_and_replay_prepared(append, 3).await?;
    let Dispatched::Answered(retry) = seats.resolve(&erase, 4).await? else { panic!("a resolution decides once") };
    assert!(retry.replayed && retry.basis.position() == 3);

    let fill = BoundedSeats::request(4, vec![BoundedSeats::put(3, Some(3), 0)], unrestricted());
    assert_eq!(seats.adopt_and_replay(&fill, 4).await?.outcome, Outcome::Then, "2 stay charged and 3 came back");
    let over = BoundedSeats::request(5, vec![BoundedSeats::put(4, Some(1), 0)], unrestricted());
    assert!(matches!(seats.adopt_and_replay(&over, 5).await?.outcome, Outcome::Refused { .. }), "exactly 3 came back");
    Ok(())
}

/// Once a member has resolved an erase, none of its later frames carries content of the closed unit: neither the request a
/// window refuses, nor the arm a condition did not select. A native write names no unit. Each keeps its position and
/// its answer, at the writer and at a follower that replayed the frame. This is the premise of
/// `RTDB.Erase.FrameBound.reflecting_root_bounds`.
#[tokio::test]
async fn a_frame_after_an_erase_carries_no_content_of_the_closed_unit() -> Result<()> {
    use rtdb_fold_persisted::{persisted::{prefetch, read_admission}, sections::TxBatch};
    use rtdb_typed::filter::{Predicate, ValidSelect};
    use rtdb_typed::submit::{
        Alternative, AssertionGroup, Branch, Condition, EraseUnits, Evidence, Guard, HistoryWindow, Mutation, Refusal,
    };

    const UNIT: &[u8] = b"unit/subject-of-the-erase";
    fn holds(append: &PreparedAppend, content: &[u8]) -> bool {
        let batch = append.entry().unwrap().decode_section::<TxBatch>().unwrap().unwrap();
        batch.payload.windows(content.len()).any(|window| window == content)
    }
    let unrestricted = DecisionVisibility::unrestricted;
    let mut seats = BoundedSeats::new().await?;
    let named = |id| {
        let Mutation::Put { table, mut row } = BoundedSeats::put(id, Some(1), 0) else { unreachable!("a put") };
        row.units = [UNIT.to_vec()].into();
        Mutation::Put { table, row }
    };
    let plain = |id| BoundedSeats::put(id, None, 0);
    // Fails while the table has a row, so it selects the alternative. The erase leaves the row without the unit.
    let absent = || Guard::Absent { predicate: Predicate {
        table: BoundedSeats::table(), places: [b"home".to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
    } };
    let mut chosen = BoundedSeats::request(6, vec![named(6)], unrestricted());
    chosen.adapter.as_mut().unwrap().submit.alternative = Some(Alternative {
        condition: Condition::Guards(AssertionGroup::new(vec![absent()]).unwrap()), on_false: vec![plain(7)],
    });

    // Before the erase the writer cannot know the unit closes, so a frame may carry it. The bound covers that frame.
    let first = prepare_typed(&seats.author, &seats.buffers, &BoundedSeats::request(2, vec![named(1), plain(2)], unrestricted()), 2, None).await?;
    assert!(holds(&first, UNIT));
    seats.adopt_and_replay_prepared(first, 2).await?;
    let erase = Mutation::Erase(EraseUnits { units: [UNIT.to_vec()].into(), permit: [7; 32], hold: None, requested_at: None });
    let erased = prepare_typed(&seats.author, &seats.buffers, &BoundedSeats::request(3, vec![erase], unrestricted()), 3, None).await?;
    // An erase by unit stages no event for the versions it ends: the ledger entry it owes hides them. Each head takes the
    // mask of that entry here, as the writer's head does before it decides again.
    let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
    let TransactionRecord::Tx(tx) = erased.record();
    let at = tx.receipt.system_time;
    masks.close_units(crate::record_effect::closed_by(tx.effects()).into_iter().map(|unit| unit.0), at);
    for effect in tx.effects() {
        let Effect::EraseVersions { table, iid, versions, .. } = effect else { continue };
        for version in versions { masks.erase_version(table, *iid, *version, (at, 3)); }
    }
    assert!(masks.closes_in_memory(&rtdb_value::unit_digest::UnitDigest::of(UNIT).0));
    assert_eq!(seats.adopt_and_replay_prepared(erased, 3).await?.outcome, Outcome::Then);
    let masks = Arc::new(masks);
    for owner in [&mut seats.author, &mut seats.follower] {
        *owner = TransactState::new(owner.head().with_lineage_erasures(Arc::clone(&masks)), Arc::clone(owner.memory()));
    }

    let mut late = BoundedSeats::request(4, vec![named(3)], unrestricted());
    late.adapter.as_mut().unwrap().submit.within = Some(HistoryWindow::Before(Timestamp(1)));

    let mut answers = Vec::new();
    for (position, request) in [(4, &late), (5, &chosen)] {
        let canonical = request.canonical_request()?;
        assert!(canonical.as_bytes().windows(UNIT.len()).any(|window| window == UNIT), "the request itself has the content");
        let append = prepare_typed(&seats.author, &seats.buffers, request, position, None).await?;
        let TransactionRecord::Tx(tx) = append.record();
        let adapter = &tx.receipt.adapter;
        assert!(match position {
            4 => matches!(adapter, Some(Evidence::Refused(Refusal::OutsideWindow(_)))),
            _ => matches!(adapter, Some(Evidence::Applied { branch: Branch::Alternative, .. })),
        }, "position {position} answers {adapter:?}");
        assert!(!tx.receipt_units().contains(UNIT), "the receipt at {position} depends on the closed unit");
        assert!(!holds(&append, UNIT), "the frame at {position} carries content of the closed unit");
        answers.push((request, seats.adopt_and_replay_prepared(append, position).await?));
    }

    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    for owner in [&seats.author, &seats.follower] {
        for (request, receipt) in &answers {
            let mut budget = read_admission(4 << 20)?;
            let reads = prefetch(owner.head(), &seats.buffers, &owner.read_keys(request, None), owner.cut(), &mut budget).await?;
            let Resolved::Answered(retry) = owner.resolve(request, &reads, 7, Timestamp(140), &[], &claims)?
                else { panic!("a retry decides nothing") };
            assert_eq!(retry, Receipt { replayed: true, ..receipt.clone() });
            // The withheld part still tells one request from another.
            let mut rival = (*request).clone();
            let Some(adapter) = rival.adapter.as_mut() else { continue };
            adapter.submit.ops = vec![named(9)];
            let Resolved::Answered(conflict) = owner.resolve(&rival, &reads, 7, Timestamp(140), &[], &claims)?
                else { panic!("a changed request must not append") };
            assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
        }
    }
    Ok(())
}

/// A bound's refusal keeps the arm it had no room for, which a follower checks the bound against. The judge read that arm's
/// closed units first, so the frame carries a unit only while it is open: a unit erased later lies above the frame, and a
/// unit erased before refuses the arm before any bound is asked, and records nothing.
#[tokio::test]
async fn a_capacity_refusal_keeps_only_an_arm_whose_units_were_open() -> Result<()> {
    use rtdb_typed::submit::{EraseUnits, Evidence, Mutation, Refusal};

    let mut seats = BoundedSeats::new().await?;
    let over = |key| {
        let Mutation::Put { table, mut row } = BoundedSeats::put(1, Some(6), 0) else { unreachable!("a put") };
        row.units = [b"unit/over".to_vec()].into();
        BoundedSeats::request(key, vec![Mutation::Put { table, row }], DecisionVisibility::unrestricted())
    };
    let append = prepare_typed(&seats.author, &seats.buffers, &over(2), 2, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    let recorded = tx.recorded_request().unwrap().decode()?;
    let submission = recorded.submission().unwrap();
    assert!(matches!(submission.answered, Answered::Full(rtdb_typed::submit::Branch::Primary)));
    assert_eq!(submission.kept_ops().len(), 1);
    assert!(submission.applied_ops(rtdb_typed::submit::Branch::Primary).is_none() && submission.sole().is_none());
    seats.adopt_and_replay_prepared(append, 2).await?;

    let erase = Mutation::Erase(EraseUnits { units: [b"unit/over".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None });
    seats.adopt_and_replay(&BoundedSeats::request(3, vec![erase], DecisionVisibility::unrestricted()), 3).await?;
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    let mut budget = rtdb_fold_persisted::persisted::read_admission(4 << 20)?;
    let mut reads = rtdb_fold_persisted::persisted::ReadSet::empty(seats.author.cut());
    let refused = loop {
        match seats.author.resolve(&over(4), &reads, 4, Timestamp(80), &[], &claims)? {
            Resolved::NeedReads(keys) => reads.merge(rtdb_fold_persisted::persisted::prefetch(
                seats.author.head(), &seats.buffers, &keys, seats.author.cut(), &mut budget).await?)?,
            Resolved::Answered(answer) => break answer,
            _ => panic!("a closed unit is refused before the bound, and records nothing"),
        }
    };
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::Erased { .. }))));
    Ok(())
}

/// The answer to an arm a bound denied names the scope of that arm, whose rows no effect carries. Its receipt depends on the
/// arm's units all the same, for the refusal and for the alternative a fit selects, so an erase of a unit that only the denied
/// arm named redacts it, at the author and at a follower that replayed the frame.
#[tokio::test]
async fn an_erase_redacts_the_receipt_of_an_arm_a_bound_denied() -> Result<()> {
    use rtdb_fold_persisted::persisted::{prefetch, read_admission};
    use rtdb_typed::submit::{
        AdmittedBoundFit, Alternative, BoundGroup, Branch, Condition, EraseUnits, Evidence, Mutation, Refusal,
    };

    const UNIT: &[u8] = b"unit/of-the-denied-arm";
    let over = || {
        let Mutation::Put { table, mut row } = BoundedSeats::put(1, Some(6), 0) else { unreachable!("a put") };
        row.units = [UNIT.to_vec()].into();
        BoundedSeats::request(2, vec![Mutation::Put { table, row }], DecisionVisibility::unrestricted())
    };
    let mut fit = over();
    fit.adapter.as_mut().unwrap().submit.alternative = Some(Alternative {
        condition: Condition::AdmittedBoundFit(AdmittedBoundFit::new(vec![
            BoundGroup { table: BoundedSeats::table(), index: "charges".into(), scope: Vec::new() },
        ]).unwrap()),
        on_false: vec![BoundedSeats::put(2, None, 0)],
    });
    for request in [over(), fit] {
        let mut seats = BoundedSeats::new().await?;
        let append = prepare_typed(&seats.author, &seats.buffers, &request, 2, None).await?;
        let TransactionRecord::Tx(tx) = append.record();
        assert!(tx.receipt_units().contains(UNIT));
        let first = seats.adopt_and_replay_prepared(append, 2).await?;
        assert!(match &first.adapter {
            Some(Evidence::Refused(refusal)) => matches!(refusal.site_and_cause().1, Refusal::CapacityExceeded(_)),
            Some(Evidence::Applied { branch, .. }) => *branch == Branch::Alternative,
            _ => false,
        });

        let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
        let retry = async |seats: &BoundedSeats, owner: &TransactState, position| -> Result<Receipt> {
            let mut budget = read_admission(4 << 20)?;
            let reads = prefetch(owner.head(), &seats.buffers, &owner.read_keys(&request, None), owner.cut(), &mut budget).await?;
            match owner.resolve(&request, &reads, position, Timestamp(80), &[], &claims)? {
                Resolved::Answered(answer) => Ok(answer),
                _ => panic!("a retry decides nothing"),
            }
        };
        assert_eq!(retry(&seats, &seats.author, 3).await?, Receipt { replayed: true, ..first });

        let erase = Mutation::Erase(EraseUnits { units: [UNIT.to_vec()].into(), permit: [7; 32], hold: None, requested_at: None });
        let erased = prepare_typed(&seats.author, &seats.buffers,
            &BoundedSeats::request(3, vec![erase], DecisionVisibility::unrestricted()), 3, None).await?;
        // The ledger entry of the erase hides the body, so each head takes its mask, as a writer does before it answers again.
        let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
        let TransactionRecord::Tx(tx) = erased.record();
        masks.close_units(crate::record_effect::closed_by(tx.effects()).into_iter().map(|unit| unit.0), tx.receipt.system_time);
        assert!(masks.closes_in_memory(&rtdb_value::unit_digest::UnitDigest::of(UNIT).0));
        seats.adopt_and_replay_prepared(erased, 3).await?;
        let masks = Arc::new(masks);
        for owner in [&mut seats.author, &mut seats.follower] {
            *owner = TransactState::new(owner.head().with_lineage_erasures(Arc::clone(&masks)), Arc::clone(owner.memory()));
        }
        for owner in [&seats.author, &seats.follower] {
            assert!(matches!(retry(&seats, owner, 4).await?.adapter,
                Some(Evidence::Unrecorded(Refusal::RetryUnverifiable { position: rtdb_value::coord::Version(2) }))));
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_bound_is_charged_any_number_of_times() -> Result<()> {
    for period in [false, true] {
        let mut seats = BoundedSeats::over(period).await?;
        let put = |id| if period { BoundedSeats::put_over(id, 1, 1_000..2_000, &[]) } else { BoundedSeats::put(id, Some(1), 0) };
        for key in 2..=6 {
            let charge = BoundedSeats::request(key, vec![put(key)], DecisionVisibility::unrestricted());
            assert_eq!(seats.adopt_and_replay(&charge, u64::from(key)).await?.outcome, Outcome::Then, "charge {key}");
        }
        let over = BoundedSeats::request(7, vec![put(7)], DecisionVisibility::unrestricted());
        assert!(matches!(seats.adopt_and_replay(&over, 7).await?.outcome, Outcome::Refused { .. }));
    }
    Ok(())
}

/// A resolution refunds a `Period` bound for every slice of the rows it erases, whatever instant the slice holds at: one already
/// past, and the parts of a future one that a later write left standing. It refunds the write between those parts nothing.
#[tokio::test]
async fn a_family_erase_resolution_refunds_a_period_bound_over_each_erased_slice_once() -> Result<()> {
    use crate::decide::Dispatched;

    let mut seats = BoundedSeats::over(true).await?;
    let unit = b"unit/subject".to_vec();
    let unrestricted = DecisionVisibility::unrestricted;
    let put = |id, amount, valid| BoundedSeats::put_over(id, amount, valid, &[]);
    let held = vec![
        BoundedSeats::put_over(1, 3, 1..5, &[&unit]), BoundedSeats::put_over(1, 3, 1_000..2_000, &[&unit]), put(2, 2, 1..9_000),
    ];
    assert_eq!(seats.adopt_and_replay(&BoundedSeats::request(2, held, unrestricted()), 2).await?.outcome, Outcome::Then);
    let cut = BoundedSeats::request(3, vec![put(1, 1, 1_200..1_400)], unrestricted());
    assert_eq!(seats.adopt_and_replay(&cut, 3).await?.outcome, Outcome::Then);

    let erase = rtdb_fold_core::erasure::FamilyErase {
        issuer: [1; 16], position: 9, units: [rtdb_value::unit_digest::UnitDigest::of(&unit).0].into(),
    };
    let Dispatched::Decided(append) = seats.resolve(&erase, 4).await? else { panic!("a first resolution appends") };
    seats.adopt_and_replay_prepared(append, 4).await?;
    let Dispatched::Answered(retry) = seats.resolve(&erase, 5).await? else { panic!("a resolution decides once") };
    assert!(retry.replayed && retry.basis.position() == 4);

    // 2 stay charged everywhere, and 1 more over [1200, 1400).
    let fill = vec![put(3, 3, 1..1_200), put(4, 2, 1_200..1_400), put(5, 3, 1_400..2_000)];
    assert_eq!(seats.adopt_and_replay(&BoundedSeats::request(5, fill, unrestricted()), 5).await?.outcome, Outcome::Then);
    for (key, at) in [(6, 1), (7, 1_199), (8, 1_200), (9, 1_399), (10, 1_400), (11, 1_999)] {
        let over = BoundedSeats::request(key, vec![put(6, 1, at..at + 1)], unrestricted());
        assert!(matches!(seats.adopt_and_replay(&over, u64::from(key)).await?.outcome, Outcome::Refused { .. }), "exactly what was erased came back at {at}");
    }
    Ok(())
}

#[tokio::test]
async fn adoption_rejects_a_time_or_metadata_from_a_competing_grant() -> Result<()> {
    use crate::replay::StagedBatch;

    let mut seats = BoundedSeats::new().await?;
    let request = BoundedSeats::request(2, vec![BoundedSeats::put(1, Some(1), 7)], DecisionVisibility::unrestricted());
    let predecessor = seats.author.cut();
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 2, None).await?;
    let rival = prepare_typed(&seats.author, &seats.buffers, &request, 3, None).await?;
    let (cut, meta) = (append.cut(), Arc::clone(append.meta()));
    let TransactionRecord::Tx(tx) = append.record();
    let record = TransactionRecord::Tx(tx.clone());
    let wrong_time = Cut { system_time: Timestamp(cut.system_time.0 + 1), ..cut };
    let (batch, _) = StagedBatch::from_decision(append)?;
    assert!(seats.author.adopt_staged(&batch, Arc::clone(&meta), wrong_time).is_err());
    assert!(seats.author.adopt_staged(&batch, Arc::clone(rival.meta()), rival.cut()).is_err());
    assert!(seats.author.adopt_staged(&batch, Arc::clone(rival.meta()), cut).is_err());
    assert_eq!(seats.author.cut(), predecessor);
    let adopted = seats.author.adopt_staged(&batch, meta, cut)?;
    assert_eq!(adopted, seats.follower.apply_prefetched(&seats.buffers, 2, record).await?.unwrap());
    assert_eq!(seats.author.cut(), seats.follower.cut());
    Ok(())
}

#[tokio::test]
async fn entry_and_share_rebuild_generation_raises_from_the_same_ordered_erase() -> Result<()> {
    use rtdb_fold_persisted::history::GenerationFloorSection;
    use rtdb_typed::{generation_floor::GenerationFloor, submit::{EraseUnits, Mutation}};
    use rtdb_value::{schema::{Framed, Schema}, unit_digest::GenerationUnit};

    let mut seats = BoundedSeats::new().await?;
    let unit = |p, generation| GenerationUnit { protection: [p; 32], generation }.to_unit();
    let erase = Mutation::Erase(EraseUnits {
        units: [unit(7, 0), unit(7, 4), unit(8, u64::MAX)].into(), permit: [7; 32], hold: None,
        requested_at: None,
    });
    let request = BoundedSeats::request(2, vec![erase], DecisionVisibility::unrestricted());
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 2, None).await?;
    let entry = append.entry()?;
    assert!(entry.section(GenerationFloorSection::NAME).is_none());
    assert!(entry.section(rtdb_fold_persisted::history::InstantSeriesDelta::NAME).is_none());
    let Some(EntryBatch::Application(decoded)) = EntryBatch::read(&entry)?
        else { panic!("expected an application batch") };
    let share = append.record().carried_payload()?;
    let TransactionRecord::Tx(shared) = TransactionRecord::from_carried(share.as_ref())?;
    let floors = decoded.metadata().generation_floors().unwrap();
    assert_eq!(shared.metadata().generation_floors(), Some(floors));
    assert_eq!(floors.get(&[7; 32]), GenerationFloor::AtLeast(5));
    assert_eq!(floors.get(&[8; 32]), GenerationFloor::Exhausted);
    let mut mixed = entry.sections().to_vec();
    mixed.push(Framed::encode(&GenerationFloorSection(floors.clone()))?);
    assert!(EntryBatch::read(&rtdb_history::Entry::new(mixed)?).is_err());
    seats.follower.apply_prefetched(&seats.buffers, 2, TransactionRecord::Tx(shared)).await?;
    assert_eq!(seats.follower.head().meta.generation_floors(), floors);
    Ok(())
}

#[tokio::test]
async fn one_selected_write_at_five_survives_replay_and_a_rival_at_seven() -> Result<()> {
    use rtdb_fold_persisted::persisted::{prefetch, read_admission};
    use rtdb_typed::submit::{Evidence, Refusal};

    let mut seats = BoundedSeats::new().await?;
    let put = |key, note| BoundedSeats::request(key, vec![BoundedSeats::put(key, None, note)], DecisionVisibility::unrestricted());
    for key in 2..=4 {
        seats.adopt_and_replay(&put(key, 0), u64::from(key)).await?;
    }
    let request = put(5, 42);
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 5, None).await?;
    let entry = append.entry()?;
    let Some(EntryBatch::Application(record)) = EntryBatch::read(&entry)?
        else { panic!("expected application at five") };
    let TransactionRecord::Tx(tx) = append.record();
    assert_eq!(record.admission(), tx.admission());
    let table = BoundedSeats::table().table_ref();
    let writes = append.write().tables()[&table].batch().unwrap();
    assert_eq!(writes.len(), 1);
    let expected = writes.view().read_event(0)?;
    let receipt = seats.author.adopt_prepared(&append)?;
    let replayed = seats.follower.apply_prefetched_staged(&seats.buffers, 5, TransactionRecord::Tx(record.clone())).await?;
    assert_eq!(replayed.receipt.as_ref(), Some(&receipt));
    let follower = replayed.staged.unwrap();
    let writes = follower.tables()[&table].batch().unwrap();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes.view().read_event(0)?, expected);
    assert_eq!(seats.follower.apply(5, TransactionRecord::Tx(record)).unwrap_err().code, invalid_record().code);

    seats.adopt_and_replay(&put(6, 0), 6).await?;
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    let rival = put(5, 43);
    for owner in [&seats.author, &seats.follower] {
        let mut budget = read_admission(4 << 20)?;
        let keys = owner.read_keys(&request, None);
        let reads = prefetch(owner.head(), &seats.buffers, &keys, owner.cut(), &mut budget).await?;
        let Resolved::Answered(original) = owner.resolve(&request, &reads, 7, Timestamp(140), &[], &claims)?
            else { panic!("a lost reply must recover the original decision") };
        assert_eq!(original, Receipt { replayed: true, ..receipt.clone() });
        let Resolved::Answered(conflict) = owner.resolve(&rival, &reads, 7, Timestamp(140), &[], &claims)?
            else { panic!("a changed body must not append") };
        assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
        assert_eq!(owner.cut().basis.position(), 6);
    }
    Ok(())
}

#[tokio::test]
async fn lost_debit_and_refund_replies_cannot_move_the_replayed_balance_again() -> Result<()> {
    use rtdb_fold_persisted::persisted::{prefetch, read_admission};
    use rtdb_typed::submit::{Evidence, Refusal};

    let mut seats = BoundedSeats::new().await?;
    let put = |key, id, amount| BoundedSeats::request(key, vec![BoundedSeats::put(id, Some(amount), 0)], DecisionVisibility::unrestricted());
    let debit = put(2, 1, 5);
    let refund = put(3, 1, 0);
    let paid = seats.adopt_and_replay(&debit, 2).await?;
    let returned = seats.adopt_and_replay(&refund, 3).await?;
    assert_eq!(paid.outcome, Outcome::Then);
    assert_eq!(returned.outcome, Outcome::Then);
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    for owner in [&seats.author, &seats.follower] {
        for (request, receipt) in [(&refund, &returned), (&debit, &paid), (&refund, &returned)] {
            let mut budget = read_admission(4 << 20)?;
            let keys = owner.read_keys(request, None);
            let reads = prefetch(owner.head(), &seats.buffers, &keys, owner.cut(), &mut budget).await?;
            let Resolved::Answered(replayed) = owner.resolve(request, &reads, 4, Timestamp(80), &[], &claims)?
                else { panic!("retry must recover its own receipt") };
            assert_eq!(replayed, Receipt { replayed: true, ..receipt.clone() });
            assert_eq!(owner.cut().basis.position(), 3);
        }
        let rival = put(3, 1, -5);
        let mut budget = read_admission(4 << 20)?;
        let reads = prefetch(owner.head(), &seats.buffers, &owner.read_keys(&rival, None), owner.cut(), &mut budget).await?;
        let Resolved::Answered(conflict) = owner.resolve(&rival, &reads, 4, Timestamp(80), &[], &claims)?
            else { panic!("a different refund must not append") };
        assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
    }
    assert_eq!(seats.adopt_and_replay(&put(4, 2, 5), 4).await?.outcome, Outcome::Then);
    Ok(())
}

/// The erase empties the account and deletes its rows. A replay follows it, and the next charge has the whole maximum.
#[tokio::test]
async fn an_account_that_an_erase_emptied_is_charged_afresh_by_author_and_replay() -> Result<()> {
    use rtdb_typed::submit::{EraseUnits, Mutation};

    let mut seats = BoundedSeats::new().await?;
    let unrestricted = DecisionVisibility::unrestricted;
    let Mutation::Put { table, mut row } = BoundedSeats::put(1, Some(3), 0) else { unreachable!("a put") };
    row.units = [b"unit/subject".to_vec()].into();
    let named = BoundedSeats::request(2, vec![Mutation::Put { table, row }], unrestricted());
    assert_eq!(seats.adopt_and_replay(&named, 2).await?.outcome, Outcome::Then);
    let erase = Mutation::Erase(EraseUnits { units: [b"unit/subject".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None });
    assert_eq!(seats.adopt_and_replay(&BoundedSeats::request(3, vec![erase], unrestricted()), 3).await?.outcome, Outcome::Then);
    let full = BoundedSeats::request(4, vec![BoundedSeats::put(2, Some(5), 0)], unrestricted());
    assert_eq!(seats.adopt_and_replay(&full, 4).await?.outcome, Outcome::Then);
    let over = BoundedSeats::request(5, vec![BoundedSeats::put(3, Some(1), 0)], unrestricted());
    assert!(matches!(seats.adopt_and_replay(&over, 5).await?.outcome, Outcome::Refused { .. }));
    Ok(())
}

#[tokio::test]
async fn refusal_time_exact_transition_is_adopted_and_replayed() -> Result<()> {
    use rtdb_format::event::EventAdmission;
    use rtdb_typed::{bound::{self, ledger::Mode}, submit::Write};
    use rtdb_value::{admission::{ClientAdmissionTag}, schema::Schema};
    use rtdb_domain::admission::{AuthorityPosition, PermitOrigin, PermitProvenance, WriteAdmission};
    use rtdb_domain::{
        names::CellName, tenant::TenantSelector,
    };

    let mut seats = BoundedSeats::new().await?;
    let initial = BoundedSeats::request(2, vec![BoundedSeats::put(1, Some(2), 0)], DecisionVisibility::unrestricted());
    assert_eq!(seats.adopt_and_replay(&initial, 2).await?.outcome, Outcome::Then);

    let tag = ClientAdmissionTag::from_versioned(1, &[7])?;
    let realm = CellName::try_from("cell".to_owned())?;
    let provenance = PermitProvenance::recorded(&realm, PermitProvenance::VERSION,
        AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 12)?,
        PermitOrigin::Configured { actor: TenantSelector::Local { realm: realm.clone(), subject: "writer".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, grant: [3; 32] },
    )?;
    let admission = EventAdmission::from_encoded(&rtdb_wire::admission::encode_write_admission(&WriteAdmission {
        provenance: provenance.clone(), client_tag: Some(tag.clone()),
    }))?;
    let authority = WriteAuthority { receipt_namespace: [9; 32], labels: None };
    let denied = BoundedSeats::request(3, vec![BoundedSeats::put(2, Some(4), 0)], DecisionVisibility::unrestricted())
        .with_client_admission_tag(Some(tag)).with_permit_provenance(Some(provenance))?;
    assert_eq!(denied.write_admission.as_ref(), Some(&admission));
    let append = prepare_typed(&seats.author, &seats.buffers, &denied, 3, Some(authority)).await?;
    let TransactionRecord::Tx(tx) = append.record();
    let frame = crate::adapter::SubmitFrame::decode(tx.adapter_frame().unwrap())?;
    let exact = frame.reclaimed_bounds().iter().find_map(|write| match write {
        Write::Put { table, row } if *table == bound::bounds_table().table => bound::read_parent(row),
        _ => None,
    }).expect("the refused spend reclaims the lending bound");
    assert_eq!((exact.mode, exact.free, exact.granted(0)), (Mode::Exact, 3, 2));
    assert!(matches!(tx.receipt.outcome, Outcome::Refused { .. }));
    assert!(!tx.effects().is_empty());
    let mut unframed = tx.clone();
    unframed.adapter_frame = None;
    unframed.receipt.adapter = None;
    assert_eq!(seats.follower.clone().apply(3, TransactionRecord::Tx(unframed)).unwrap_err().code, invalid_record().code);
    let mut widened = tx.clone();
    widened.effects.extend(tx.effects.iter().cloned());
    assert_eq!(seats.follower.clone().apply(3, TransactionRecord::Tx(widened)).unwrap_err().code, invalid_record().code);

    let entry = append.entry()?;
    assert!(entry.section(EventAdmission::NAME).is_none());
    let adopted = seats.author.adopt_prepared(&append)?;
    let Some(EntryBatch::Application(record)) = EntryBatch::read(&entry)?
        else { panic!("a capacity refusal is an application receipt") };
    let replayed = seats.follower.apply_prefetched(&seats.buffers, 3, TransactionRecord::Tx(record)).await?.unwrap();
    assert_eq!(replayed, adopted);
    assert_eq!(seats.follower.cut(), seats.author.cut());
    Ok(())
}

#[tokio::test]
async fn a_scoped_typed_submit_replays_without_its_request_local_visibility() -> Result<()> {
    use rtdb_value::labels::{LabelScope, ReaderScope};

    let mut seats = BoundedSeats::new().await?;
    let scoped = ReaderScope::scoped(LabelScope { read: [b"low".to_vec()].into(), write: [b"low".to_vec()].into() }).for_decision();
    let request = BoundedSeats::request(2, vec![BoundedSeats::put(1, Some(2), 0)], scoped);
    assert_eq!(seats.adopt_and_replay(&request, 2).await?.outcome, Outcome::Then);
    Ok(())
}

/// No unit index holds the unit of a row in an untyped table, so an erase would hide the row and name it nowhere. No new record
/// has one. The log can hold one from an earlier build, and that record still replays.
#[tokio::test]
async fn a_unit_that_no_index_holds_is_refused_before_the_append_and_replays_from_the_log() -> Result<()> {
    let seats = BoundedSeats::new().await?;
    let mut native = BoundedSeats::request(2, vec![], DecisionVisibility::unrestricted());
    native.adapter = None;
    native.then = Effects::rows(vec![RowEffect::Put { table: TableRef::new("public", "docs"), if_absent: false, rows: vec![Row {
        id: EntityId::Integer(1), valid: None,
        cells: StructFields::from([("text".to_owned(), Cell::Value(Value::Utf8("words".into())))]),
    }] }]);
    let append = prepare_typed(&seats.author, &seats.buffers, &native, 2, None).await?;
    let TransactionRecord::Tx(plain) = append.record();
    super::checked::Appendable::after(seats.follower.head(), plain)?;

    let mut attached = plain.clone();
    let [Effect::Put { cells, .. }] = attached.effects.as_mut_slice() else { panic!("one put") };
    cells.insert(rtdb_typed::model::UNITS.into(), Value::list(vec![Value::Binary(b"unit/subject".to_vec())]));
    super::checked::Checked::after(seats.follower.head(), 2, &attached)?;
    let refused = super::checked::Appendable::after(seats.follower.head(), &attached).err().unwrap();
    assert_eq!(refused.code, crate::errors::UNRECORDABLE_DECISION);
    assert_eq!(refused.fate(), rtdb_value::outcome::Fate::Refused);
    Ok(())
}

#[tokio::test]
async fn a_stored_contradiction_names_its_table_and_no_retry_helps() -> Result<()> {
    let seats = BoundedSeats::new().await?;
    let table = rtdb_typed::bound::bounds_table().table;
    let refused = super::checked::stored_contradiction(seats.author.cut().basis, &table);
    assert_eq!(refused.code, crate::errors::STORED_CONTRADICTION);
    assert_eq!(refused.fate(), rtdb_value::outcome::Fate::Refused);
    let message = refused.message.unwrap();
    assert!(message.contains("sys.bounds") && message.contains("does not help"));
    Ok(())
}

#[tokio::test]
async fn evidence_that_was_not_read_names_its_kind_and_a_table_of_the_request_alone() -> Result<()> {
    use super::adapter_resolve::Piece;

    let seats = BoundedSeats::new().await?;
    let named = rtdb_typed::model::TableName::new("app", "orders").unwrap();
    let request = BTreeSet::from([named.clone()]);
    let answer = |table: &rtdb_typed::model::TableName| super::checked::evidence_not_read(seats.author.cut().basis, Piece::Deadlines, table, &request);
    let told = answer(&named);
    assert_eq!((told.code.clone(), told.table(), told.missing_evidence()),
        (crate::errors::EVIDENCE_NOT_READ, Some("app.orders"), Some("row deadlines")));
    let other = answer(&rtdb_typed::bound::bounds_table().table);
    assert_eq!((other.table(), other.missing_evidence()), (None, Some("row deadlines")));
    assert!(!other.message.unwrap().contains("sys."));
    Ok(())
}

/// A log can hold a batch that the judge refuses since: a row with an empty label, and a row put before the drop of its table.
/// It can also hold a change that no operation names, from a build that did not ask. Every path that opens, follows, restores
/// or forks a log checks a record by `Checked::after`, which does not judge. `Appendable::after` checks a new one.
#[tokio::test]
async fn a_recorded_batch_that_the_judge_refuses_since_still_replays() -> Result<()> {
    use rtdb_typed::judge::BatchOutcome;
    use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, TableName, Value as Cell};
    use rtdb_typed::submit::{Evidence, Mutation, Refusal, Term, Write, batch_digest};
    use rtdb_value::labels::Visibility;

    fn recorded(tx: &ResolvedTransact, writes: &[Write], effects: Vec<Effect>) -> ResolvedTransact {
        use crate::family::{proto, typed};

        let mut frame = proto::SubmitFrame::decode(tx.adapter_frame().unwrap()).unwrap();
        let Some(proto::submit_frame::Outcome::Writes(applied)) = &mut frame.outcome else { panic!("an applied batch") };
        applied.writes = writes.iter().map(typed::write).collect();
        let bytes = frame.encode_to_vec();
        let mut tx = tx.clone();
        let Some(Evidence::Applied { batch_digest: digest, .. }) = &mut tx.receipt.adapter else { panic!("an applied batch") };
        *digest = batch_digest(&bytes);
        (tx.adapter_frame, tx.effects, tx.opened) = (Some(bytes), effects, Default::default());
        tx
    }
    fn writes(tx: &ResolvedTransact) -> Vec<Write> {
        let frame = crate::adapter::SubmitFrame::decode(tx.adapter_frame().unwrap()).unwrap();
        let BatchOutcome::Writes { writes, .. } = frame.outcome() else { panic!("an applied batch") };
        writes.clone()
    }

    let mut seats = BoundedSeats::new().await?;
    let table = TableName::new("app", "notes").unwrap();
    let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: true, backfill: None };
    let governed = Mutation::DefineGoverned {
        def: TableDef {
            table: table.clone(),
            columns: vec![column("label", ColumnType::Binary), column("note", ColumnType::Int64), column("amount", ColumnType::Int64)],
            indexes: vec![], valid_mode: false.into(), expires: false, place_by: None, domain: None,
        },
        visibility: Visibility { column: "label".into() },
    };
    let typed = |key, ops| BoundedSeats::request(key, ops, DecisionVisibility::unrestricted());
    assert_eq!(seats.adopt_and_replay(&typed(2, vec![governed]), 2).await?.outcome, Outcome::Then);
    let put = |label: &[u8]| {
        let Mutation::Put { mut row, .. } = BoundedSeats::put(1, None, 1) else { unreachable!() };
        row.columns.insert("label".into(), Term::Value(Cell::Binary(label.to_vec())));
        Mutation::Put { table: table.clone(), row }
    };
    let dropped = || Mutation::DropTable { table: table.clone(), permit: [7; 32] };
    let put_record = prepare_typed(&seats.author, &seats.buffers, &typed(3, vec![put(b"team")]), 3, None).await?;
    let drop_record = prepare_typed(&seats.author, &seats.buffers, &typed(3, vec![dropped()]), 3, None).await?;
    let (TransactionRecord::Tx(put_tx), TransactionRecord::Tx(drop_tx)) = (put_record.record(), drop_record.record());

    let (mut emptied, mut effects) = (writes(put_tx), put_tx.effects.clone());
    let [Write::Put { row, .. }] = emptied.as_mut_slice() else { panic!("one put") };
    row.columns.insert("label".into(), Cell::Binary(Vec::new()));
    let mut labels = 0;
    for effect in &mut effects {
        if let Effect::Put { table: target, cells, .. } = effect && *target == table.table_ref() {
            cells.insert("label".into(), Value::Binary(Vec::new()));
            labels += 1;
        }
    }
    assert_eq!(labels, 1);
    let unlabelled = recorded(put_tx, &emptied, effects);

    let both = [writes(put_tx), writes(drop_tx)].concat();
    let rows = put_tx.effects.iter().filter(|effect| effect.written_table().is_some()).cloned();
    let put_then_dropped = recorded(drop_tx, &both, rows.chain(drop_tx.effects.iter().cloned()).collect());

    // The rows and index entries of two puts, under a request that names the first alone.
    let Mutation::Put { row: mut other, .. } = put(b"team") else { unreachable!("a put") };
    other.id = vec![9];
    let two_puts = typed(3, vec![put(b"team"), Mutation::Put { table: table.clone(), row: other }]);
    let two_record = prepare_typed(&seats.author, &seats.buffers, &two_puts, 3, None).await?;
    let TransactionRecord::Tx(two_tx) = two_record.record();
    let unnamed = recorded(put_tx, &writes(two_tx), two_tx.effects.clone());

    for tx in [put_tx, drop_tx, &unlabelled, &put_then_dropped, &unnamed] {
        super::checked::Checked::after(seats.follower.head(), 3, tx)?;
    }
    super::checked::Appendable::after(seats.follower.head(), put_tx)?;
    assert!(super::checked::Appendable::after(seats.follower.head(), &unnamed).is_err(), "a new record holds only what its batch names");
    let forged = recorded(put_tx, &emptied, put_tx.effects.clone());
    assert!(super::checked::Checked::after(seats.follower.head(), 3, &forged).is_err(), "the check compares the rows with the batch");

    assert!(!super::checked::is_early(put_tx), "a grant starts at the census moment");
    let mut early = put_tx.clone();
    early.census_moment = Timestamp(early.receipt.system_time.0 + 1);
    assert!(super::checked::is_early(&early));
    super::checked::Checked::after(seats.follower.head(), 3, &early)?;

    for (ops, mutation) in [(vec![put(b"")], 0), (vec![put(b"team"), dropped()], 1)] {
        let Resolved::Answered(refused) = resolve_typed(&seats.author, &seats.buffers, &typed(3, ops), 3, None).await?
            else { panic!("the judge refuses it now") };
        assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::InvalidMutation { mutation })));
    }
    Ok(())
}

#[tokio::test]
async fn whole_typed_replay_consumes_the_inherited_ttl_tail_even_without_a_live_put() -> Result<()> {
    use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, TableName};
    use rtdb_typed::submit::{Instant, Mutation};

    let table = TableName::new("app", "periods").unwrap();
    let inherited = BranchTable { ttl_micros: Some(5), ..BranchTable::default() };
    let meta = DbHead::genesis(BoundedSeats::DATABASE.0).define(table.table_ref(), inherited, Timestamp::MIN)?;
    let mut seats = BoundedSeats::opened(meta, false).await?;
    let define = Mutation::Define(TableDef {
        table: table.clone(),
        columns: ["amount", "note"].into_iter().map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Int64, nullable: true, backfill: None,
        }).collect(),
        indexes: vec![], valid_mode: true.into(), expires: false, place_by: None, domain: None,
    });
    let typed = |key, ops| BoundedSeats::request(key, ops, DecisionVisibility::unrestricted());
    assert_eq!(seats.adopt_and_replay(&typed(2, vec![define]), 2).await?.outcome, Outcome::Then);
    let put = |id, start| {
        let Mutation::Put { mut row, .. } = BoundedSeats::put(id, None, 1) else { unreachable!() };
        row.valid_from = Some(Instant::CommitTime { plus_micros: start });
        row.valid_to = Some(Instant::CommitTime { plus_micros: 20 });
        Mutation::Put { table: table.clone(), row }
    };
    let request = typed(3, vec![put(1, 1), put(2, 10)]);
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 3, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    let at = append.cut().system_time.0;
    let spans = tx.effects.iter().enumerate().filter_map(|(i, effect)| match effect {
        Effect::Put { table: target, valid, .. } if *target == table.table_ref() => Some((i, true, *valid)),
        Effect::Delete { table: target, valid, .. } if *target == table.table_ref() => Some((i, false, *valid)),
        _ => None,
    }).collect::<Vec<_>>();
    let &[(live, true, first), (tail, false, second), (only, false, third)] = spans.as_slice() else {
        panic!("one clipped put and two deletions")
    };
    assert_eq!(first, Interval::from_micros(at + 1, at + 5)?);
    assert_eq!(second, Interval::from_micros(at + 5, at + 20)?);
    assert_eq!(third, Interval::from_micros(at + 10, at + 20)?);
    for index in [live, tail, only] {
        let mut changed = tx.clone();
        changed.effects.remove(index);
        assert_eq!(seats.follower.clone().apply(3, TransactionRecord::Tx(changed)).unwrap_err().code, invalid_record().code);
    }
    let mut changed = tx.clone();
    changed.effects.swap(live, tail);
    assert_eq!(seats.follower.clone().apply(3, TransactionRecord::Tx(changed)).unwrap_err().code, invalid_record().code);
    let mut changed = tx.clone();
    let Effect::Delete { table, id, valid, units } = tx.effects[tail].clone() else { unreachable!() };
    let Effect::Delete { id: sibling, .. } = &tx.effects[only] else { unreachable!() };
    let iid = seats.follower.head().snapshot().row_iid(&table, sibling, None)?;
    changed.effects[tail] = Effect::DeletePlaced { table, id, iid, valid, units };
    assert_eq!(seats.follower.clone().apply(3, TransactionRecord::Tx(changed)).unwrap_err().code, invalid_record().code);
    assert_eq!(seats.adopt_and_replay(&request, 3).await?.outcome, Outcome::Then);
    Ok(())
}

#[tokio::test]
async fn whole_typed_replay_requires_each_lowered_put_in_order_with_its_payload() -> Result<()> {
    let mut seats = BoundedSeats::new().await?;
    let request = BoundedSeats::request(2, vec![
        BoundedSeats::put(1, None, 1), BoundedSeats::put(2, None, 2),
    ], DecisionVisibility::unrestricted());
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 2, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    let rows = tx.effects.iter().enumerate().filter_map(|(i, effect)| match effect {
        Effect::Put { table, .. } if *table == BoundedSeats::table().table_ref() => Some(i),
        _ => None,
    }).collect::<Vec<_>>();
    let &[first, second] = rows.as_slice() else { panic!("two seat puts") };
    let reject = |record| {
        assert_eq!(seats.follower.clone().apply(2, TransactionRecord::Tx(record)).unwrap_err().code, invalid_record().code);
    };
    let mut changed = tx.clone();
    changed.effects.swap(first, second);
    reject(changed);
    let mut changed = tx.clone();
    changed.effects.insert(second, tx.effects[second].clone());
    reject(changed);
    let mut changed = tx.clone();
    changed.effects.remove(first);
    reject(changed);
    let mut changed = tx.clone();
    let Effect::Put { cells, .. } = &mut changed.effects[first] else { unreachable!() };
    cells.remove("note");
    reject(changed);
    let mut changed = tx.clone();
    let Effect::Put { cells, .. } = &mut changed.effects[first] else { unreachable!() };
    cells.remove(SystemColumn::WrittenBasis.name());
    reject(changed);
    assert_eq!(seats.adopt_and_replay(&request, 2).await?.outcome, Outcome::Then);
    Ok(())
}

#[tokio::test]
async fn an_ordinary_typed_record_whose_request_does_not_match_its_fingerprint_is_refused() -> Result<()> {
    let mut seats = BoundedSeats::new().await?;
    let request = BoundedSeats::request(2, vec![BoundedSeats::put(1, None, 1)], DecisionVisibility::unrestricted());
    let changed = BoundedSeats::request(2, vec![BoundedSeats::put(1, None, 2)], DecisionVisibility::unrestricted());
    assert_eq!(request.key, changed.key);
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 2, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    tx.check_opens()?;
    let mut unstated = tx.clone();
    unstated.receipt.adapter = None;
    assert_eq!(unstated.check_opens().unwrap_err().code, invalid_record().code);
    let mut nested = tx.clone();
    nested.effects.push(Effect::Put {
        table: TableRef::new("public", "items"), valid: Interval::ALL,
        cells: StructFields::from([("a".into(), (0..48).fold(Value::Null, |inner, _| Value::Set(vec![inner])))]),
    });
    assert_eq!(nested.check_opens().unwrap_err().code, invalid_record().code);
    let mut tampered = tx.clone();
    tampered.request = tx.recorded_form(&changed);
    tampered.opened = Default::default();
    assert_eq!(seats.follower.clone().apply(2, TransactionRecord::Tx(tampered)).unwrap_err().code, invalid_record().code);

    assert_eq!(seats.adopt_and_replay(&request, 2).await?.outcome, Outcome::Then);
    Ok(())
}

#[test]
fn a_reaction_retirement_rides_only_the_frameless_sources_retired_refusal() -> Result<()> {
    use rtdb_fold_persisted::history::{KeyedRetirement, ReactionRetirements, RetirementObservation};
    use rtdb_typed::{changes::{WriterChangeCursor, lanes::{LaneGuard, LaneRetirement}}, submit::reaction::ReactionAddress};
    use rtdb_domain::{admission::AuthorityPosition, names::CellName};
    use rtdb_value::{coord::Version, error::{Anomaly, Kind}};

    let retirements = ReactionRetirements {
        retirements: vec![KeyedRetirement {
            address: ReactionAddress::new(TableRef::new("app", "orders"), b"place", uuid::Uuid::from_u128(3)).unwrap(),
            retirement: LaneRetirement {
                lane: LaneGuard { start: 0, layout_generation: Version(1), revised_at: Version(1) },
                firing: uuid::Uuid::from_u128(4),
                sources: [(WriterChangeCursor::event(Version(2), [5; 32]), 6)].into(),
            },
        }],
        observation: RetirementObservation {
            realm: CellName::try_from("cell".to_owned())?,
            current: AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 9)?,
            policy: None,
        },
    };
    let retired = Anomaly::from_code(Kind::Conflict(rtdb_value::error::ConflictKind::ReactionSourcesRetired).code(), "retired");
    let record = |outcome: Outcome, frame: Option<Vec<u8>>| ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt: Receipt { outcome, erasure: None, ..receipt(b"key") }, metadata: Metadata::default(),
        effects: Vec::new(), receipt_namespace: Some([1; 32]), admitted_at: Timestamp(30), census_moment: Timestamp(30),
        request: Some(request(b"key")), adapter_frame: frame, write_admission: None,
        reaction_retirements: Some(retirements.clone()), opened: Default::default(), appended: None,
    };
    let refused = TransactionRecord::Tx(record(Outcome::Refused { error: retired.clone() }, None));
    let entry = refused.entry(&MetadataSections::default())?;
    let Some(EntryBatch::Application(read)) = EntryBatch::read(&entry)? else { panic!("a refused application record") };
    assert_eq!(read.reaction_retirements(), Some(&retirements));
    let other = Anomaly::from_code(Kind::Conflict(rtdb_value::error::ConflictKind::Conflict).code(), "other");
    for invalid in [
        record(Outcome::Then, None),
        record(Outcome::Refused { error: other }, None),
        record(Outcome::Refused { error: retired }, Some(Vec::new())),
    ] {
        assert!(TransactionRecord::Tx(invalid).entry(&MetadataSections::default()).is_err());
    }
    let unattached = rtdb_history::Entry::single(&retirements)?;
    assert!(EntryBatch::read(&unattached).is_err(), "a retirement requires its refused batch");
    Ok(())
}

#[test]
fn only_a_frameless_sources_retired_refusal_projects_its_re_evaluate_evidence() {
    use rtdb_typed::submit::{Evidence, Refusal};
    use rtdb_value::error::{Anomaly, ConflictKind, Kind};

    let retired = Anomaly::from_code(Kind::Conflict(ConflictKind::ReactionSourcesRetired).code(), "retired");
    let refused = |error: Anomaly| Receipt { outcome: Outcome::Refused { error }, erasure: None, ..receipt(b"key") };
    let original = refused(retired.clone());
    assert!(original.sources_retired());
    let projected = original.clone().into_answer();
    assert_eq!(projected, Receipt {
        adapter: Some(Evidence::Refused(Refusal::Reaction(Box::new(retired.clone())))),
        ..original.clone()
    });
    assert_eq!(projected.clone().into_answer(), projected);
    assert_eq!(original.into_replay().into_answer(), projected.into_replay());
    let other = Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), "other");
    let other = refused(other);
    assert_eq!(other.clone().into_answer(), other);
    assert_eq!(receipt(b"key").into_answer(), receipt(b"key"));
    let framed = Receipt { adapter: Some(Evidence::Refused(Refusal::EvidenceUnavailable)), ..refused(retired) };
    assert_eq!(framed.clone().into_answer(), framed, "recorded adapter evidence is answered as stored");
}

#[tokio::test]
async fn empty_selected_arm_records_a_receipt_while_guard_only_validation_does_not() -> Result<()> {
    use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, memory);
    let table = TableRef::new("public", "docs");
    let id = EntityId::Integer(1);
    let mut write = native_request(&[7; 16]);
    write.guards.push(Guard::Version {
        table: table.clone(), id: id.clone(), valid_at: None, expect: super::Version::Present,
    });
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    let predecessor = state.cut();
    let mut reads = ReadSet::empty(predecessor);
    let mut budget = read_admission(4 << 20)?;
    loop {
        match state.resolve(&write, &reads, 1, Timestamp(20), &[LINEARIZABLE], &claims)? {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), &buffers, &keys, predecessor, &mut budget).await?)?,
            Resolved::Answered(receipt) => {
                assert_eq!(receipt.basis, predecessor.basis);
                assert!(matches!(receipt.outcome, Outcome::Otherwise { failed } if failed == [0]));
                break;
            }
            _ => panic!("a guard-only request must answer at the predecessor"),
        }
    }
    write.then = Effects::rows(vec![RowEffect::Delete { table: table.clone(), ids: vec![id], valid: None }]);
    let append = loop {
        match state.resolve(&write, &reads, 1, Timestamp(20), &[LINEARIZABLE], &claims)? {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), &buffers, &keys, predecessor, &mut budget).await?)?,
            Resolved::Decided(append) => break append,
            _ => panic!("the selected empty fallback must decide the ticket"),
        }
    };
    let Some(EntryBatch::Application(record)) = EntryBatch::read(&append.entry()?)? else {
        panic!("missing keyed fallback record");
    };
    assert!(record.effects().is_empty());
    assert_eq!(append.position(), record.receipt.basis.position());
    assert_eq!(append.cut().basis, record.receipt.basis);
    assert_eq!(append.cut().system_time, record.receipt.system_time);
    assert_eq!(append.meta().head(), append.cut());
    let mut rival = record.clone();
    rival.receipt.basis = Basis::new(predecessor.basis.database_id(), 2);
    assert!(state.apply_staged(1, TransactionRecord::Tx(rival)).is_err());
    assert_eq!(state.cut(), predecessor);
    let applied = state.apply_staged(1, TransactionRecord::Tx(record.clone()))?;
    let installed = state.cut();
    assert!(state.apply_staged(1, TransactionRecord::Tx(record)).is_err());
    assert_eq!(state.cut(), installed);
    assert!(applied.effects.is_empty());
    let receipt = applied.receipt.unwrap();
    assert_eq!(receipt.basis.position(), 1);
    assert_eq!(receipt.timed_cut(), installed);
    assert_eq!(receipt.key, write.key);
    assert!(matches!(receipt.outcome, Outcome::Otherwise { failed } if failed == [0]));
    let staged = applied.staged.unwrap();
    assert!(staged.tables().contains_key(&receipts_table()));
    assert!(!staged.tables().contains_key(&table));
    Ok(())
}

#[tokio::test]
async fn an_unknown_session_claim_basis_misses_without_deciding_the_retry_key() -> Result<()> {
    use rtdb_fold_persisted::persisted::{ReadSet, prefetch, read_admission};

    struct Verified(Basis);
    impl ClaimVerifier for Verified {
        fn verify(&self, _: &Claim) -> Result<ClaimEvidence> {
            Ok(ClaimEvidence { basis: self.0, footprint: Default::default(), binding: Default::default(), live_at: None, valid_at: None })
        }
    }

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let state = TransactState::new(head, memory);
    let mut write = native_request(&[7; 16]);
    write.guards.push(Guard::Unchanged(Claim::from_bytes(vec![1])));
    write.then = Effects::rows(vec![RowEffect::Delete {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(1)], valid: None,
    }]);
    write.request_digest = Some([9; 32]);
    let predecessor = state.cut();
    let mut reads = ReadSet::empty(predecessor);
    let mut budget = read_admission(4 << 20)?;
    let unknown = Verified(Basis::new([1; 16], 2));
    loop {
        match state.resolve(&write, &reads, 1, Timestamp(20), &[], &unknown)? {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), &buffers, &keys, predecessor, &mut budget).await?)?,
            Resolved::Answered(receipt) => {
                assert_eq!(receipt.basis, predecessor.basis);
                assert!(matches!(receipt.outcome, Outcome::Otherwise { failed } if failed == [0]));
                break;
            }
            _ => panic!("a missed resolution must answer at the predecessor"),
        }
    }
    let foreign = Verified(Basis::new([2; 16], 0));
    assert!(matches!(state.resolve(&write, &reads, 1, Timestamp(20), &[], &foreign),
        Err(error) if error.code == rtdb_fold_persisted::errors::UNKNOWN_BASIS));
    write.request_digest = None;
    assert!(matches!(state.resolve(&write, &reads, 1, Timestamp(20), &[], &unknown),
        Err(error) if error.code == rtdb_fold_persisted::errors::UNKNOWN_BASIS));
    Ok(())
}

#[tokio::test]
async fn anchored_tx_status_distinguishes_expired_adapter_receipts_from_absence() -> Result<()> {
    use rtdb_fold_persisted::{history::RestoreRecord, persisted::{ReadSet, prefetch, read_admission}};
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let database = [4; 16];
    let mut head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis(database), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), Default::default(), rtdb_keys::memory::lineage_keys(),
    );
    let live_key = test_key(&[11; 16]);
    let undone_key = test_key(&[12; 16]);
    let absent_key = test_key(&[13; 16]);
    let fingerprint = [9; 32];
    for (position, key) in [(1u64, &live_key), (2u64, &undone_key)] {
        let cut = Cut { basis: Basis::new(database, position), system_time: Timestamp(30) };
        let stored = StoredReceipt {
            receipt: Receipt {
                key: key.clone(),
                basis: cut.basis,
                system_time: cut.system_time,
                outcome: Outcome::Refused { error: firing_sources_retired() },
                replayed: false,
                erasure: None,
                adapter: None,
                reservation_guard: None,
                admission: None, decision: None,
                cancelled_deadlines: Vec::new(),
            },
            fingerprint,
            receipt_namespace: None,
            publication_intent: None,
            anchor: Place::Home,
        };
        let row = stored.row(&BTreeSet::new())?;
        let mut buffer = rtdb_fold_persisted::live::TransactionBuffer::new(
            head.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget),
        )?;
        row.append(cut, &mut buffer)?;
        let write = buffer.stage()?;
        let live = head.live().apply(&write)?;
        let meta = Arc::new(head.meta.advance(cut)?);
        head = HeadState::from_parts((**head.catalog()).clone(), meta, live, head.snapshot().lineage_keys().clone())?;
    }
    let original = TransactState::new(head.clone(), Arc::clone(&budget));
    let stale = ReadSet::empty(Cut { basis: Basis::new(database, 1), system_time: Timestamp(30) });
    let stale_error = original.tx_status(&stale, &live_key, None).err().unwrap();
    assert_eq!(stale_error.code, rtdb_fold_persisted::errors::READ_SET_CUT);
    assert!(stale_error.prior_use_unknown());
    let mut admission = read_admission(4 << 20)?;
    // Both claimed origins are inside this head. Neither answers for
    // the event that actually carries the row.
    for (claimed, time) in [(1, Timestamp(30)), (3, Timestamp(29))] {
        let cut = Cut { basis: Basis::new(database, 3), system_time: Timestamp(30) };
        let mut buffer = rtdb_fold_persisted::live::TransactionBuffer::new(
            head.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget),
        )?;
        let forged = StoredReceipt {
            receipt: Receipt {
                key: absent_key.clone(), basis: Basis::new(database, claimed), system_time: time,
                outcome: Outcome::Refused { error: firing_sources_retired() }, erasure: None,
                ..receipt(absent_key.as_bytes())
            },
            fingerprint, receipt_namespace: None, publication_intent: None, anchor: Place::Home,
        };
        forged.row(&BTreeSet::new())?.append(cut, &mut buffer)?;
        let live = head.live().apply(&buffer.stage()?)?;
        let wrong = HeadState::from_parts((**head.catalog()).clone(), Arc::new(head.meta.advance(cut)?),
            live, head.snapshot().lineage_keys().clone())?;
        let state = TransactState::new(wrong, Arc::clone(&budget));
        let keys = BTreeSet::from([TransactState::receipt_read_key(&absent_key, None)]);
        let reads = prefetch(state.head(), &buffers, &keys, state.cut(), &mut admission).await?;
        let error = state.anchored_tx_status(&reads, &absent_key, None, Place::Home,
            ReceiptMatch::AdapterFingerprint(fingerprint)).err().unwrap();
        assert_eq!(error.code, crate::errors::INVALID_RESOLVED_TRANSACTION);
        assert!(error.prior_use_unknown());
    }
    let first = BTreeSet::from([TransactState::receipt_read_key(&live_key, None)]);
    let reads = prefetch(&head, &buffers, &first, original.cut(), &mut admission).await?;
    let status = |digest| original.anchored_tx_status(&reads, &live_key, None, Place::Home, ReceiptMatch::AdapterFingerprint(digest));
    let Lookup::Found(answer) = status(fingerprint)? else { panic!("prefetched receipt") };
    assert_eq!(answer.basis, Basis::new(database, 1));
    let Lookup::Found(repeated) = status(fingerprint)? else { panic!("second retry lost the receipt") };
    assert_eq!(repeated, answer);
    assert!(answer.replayed && answer.sources_retired());
    assert_eq!(status([8; 32]).err().unwrap().code, crate::errors::IDEMPOTENCY_KEY);

    // Restore to cap 1 so position 2 reads as redacted/undone, then witness time past adapter retention.
    let restored_meta = head.meta.restored(RestoreRecord {
        position: 1, cap: Timestamp(30), marker_commit: Some(Timestamp(50)), at: 3, through: 2,
        root: [0; 32], kept: None, scope_change: None, previous_marker: None,
    })?;
    let rollback = HeadState::from_parts(
        (**head.catalog()).clone(), Arc::new(restored_meta.clone()), head.live().clone(), head.snapshot().lineage_keys().clone(),
    )?;
    let rollback = TransactState::new(rollback, Arc::clone(&budget))
        .with_adapter_receipt_retention(std::time::Duration::from_micros(100));
    let absent = TransactState::receipt_read_key(&absent_key, None);
    let vacant = prefetch(rollback.head(), &buffers, &BTreeSet::from([absent.clone()]), rollback.cut(), &mut admission).await?;
    let held = vacant.bytes();
    assert!(held > absent_key.as_bytes().len(), "an empty slot retains its map entry and the key");
    let before_lapse = BTreeSet::from([TransactState::receipt_read_key(&undone_key, None)]);
    let reads = prefetch(rollback.head(), &buffers, &before_lapse, vacant, &mut admission).await?;
    assert_eq!(reads.cut(), rollback.cut());
    assert!(reads.contains(&absent) && reads.bytes() > held);
    let retry = |key| rollback.anchored_tx_status(&reads, key, None, Place::Home, ReceiptMatch::AdapterFingerprint(fingerprint));
    assert_eq!(retry(&undone_key).err().unwrap().code, crate::ledger::retry_unverifiable(2).code);
    assert_eq!(retry(&absent_key).err().unwrap().code, crate::errors::UNKNOWN_TRANSACTION);

    let meta = Arc::new(restored_meta.witnessed(Timestamp(1_000_000)));
    head = HeadState::from_parts((**head.catalog()).clone(), meta, head.live().clone(), head.snapshot().lineage_keys().clone())?;

    let state = TransactState::new(head, budget)
        .with_adapter_receipt_retention(std::time::Duration::from_micros(100));
    let keys = BTreeSet::from([
        TransactState::anchored_receipt_read_key(&live_key, None, Place::Home),
        TransactState::anchored_receipt_read_key(&undone_key, None, Place::Home),
        TransactState::anchored_receipt_read_key(&absent_key, None, Place::Home),
    ]);
    let mut admission = read_admission(4 << 20)?;
    let reads: ReadSet = prefetch(state.head(), &buffers, &keys, state.cut(), &mut admission).await?;
    let wanted = ReceiptMatch::AdapterFingerprint(fingerprint);

    assert!(matches!(state.tx_status(&reads, &live_key, None)?, Lookup::Found(r) if r.basis.position() == 1));
    assert_eq!(state.tx_status(&reads, &undone_key, None).err().unwrap().code, crate::ledger::retry_unverifiable(2).code);
    for expired_key in [&live_key, &undone_key] {
        let error = state.anchored_tx_status(&reads, expired_key, None, Place::Home, wanted).err().unwrap();
        assert_eq!(error.code, crate::errors::KEY_EXPIRED, "expired receipt must never masquerade as absence");
        assert!(error.prior_use_unknown(), "expired receipt must preserve prior_use_unknown");
    }
    let missing = state.anchored_tx_status(&reads, &absent_key, None, Place::Home, wanted).err().unwrap();
    assert_eq!(missing.code, crate::errors::UNKNOWN_TRANSACTION, "non-expired absent key stays UNKNOWN_TRANSACTION");

    // The horizon needs only the head. A perpetual key's lapse needs its row, which a foreign cut cannot supply.
    assert_ne!(stale.cut(), state.cut());
    let reached = RetryIdentity::bounded(Timestamp(1_000_000), [14; 16]).unwrap();
    let ahead = RetryIdentity::bounded(Timestamp(1_000_001), [14; 16]).unwrap();
    for query in [ReceiptMatch::Key, wanted] {
        for (key, code) in [
            (&reached, crate::errors::KEY_EXPIRED),
            (&ahead, rtdb_fold_persisted::errors::READ_SET_CUT),
            (&live_key, rtdb_fold_persisted::errors::READ_SET_CUT),
            (&absent_key, rtdb_fold_persisted::errors::READ_SET_CUT),
        ] {
            let error = state.anchored_tx_status(&stale, key, None, Place::Home, query).err().unwrap();
            assert_eq!(error.code, code);
            assert!(error.prior_use_unknown());
        }
    }
    Ok(())
}

/// F15-P8-4 negative control: `anchored_tx_status` and `admit_key` share the one
/// already-widened `meta.effective_retry_floor()` and agree for raw readings
/// inside `[horizon, horizon + max_ahead_us)`.
#[tokio::test]
async fn anchored_tx_status_and_admit_key_agree_across_x7_ahead_margin() -> Result<()> {
    use rtdb_fold_persisted::persisted::read_admission;
    let store = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let base = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([42; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), Default::default(), rtdb_keys::memory::lineage_keys(),
    );
    let bounds = rtdb_value::lapse::ClockBounds::DEFAULT; // max_ahead_us = 1.5s
    let horizon = Timestamp(10_000_000);
    let key = RetryIdentity::bounded(horizon, b"adapter-f15-p8-4-key").unwrap();
    let fingerprint = [0x55; 32];

    let cut = Cut { basis: Basis::new([42; 16], 1), system_time: Timestamp(5_000_000) };
    let stored = StoredReceipt {
        receipt: Receipt {
            basis: cut.basis, system_time: cut.system_time,
            outcome: Outcome::Refused { error: firing_sources_retired() }, erasure: None,
            ..receipt(key.as_bytes())
        },
        fingerprint, receipt_namespace: None, publication_intent: None, anchor: Place::Home,
    };
    let row = stored.row(&BTreeSet::new())?;
    let mut buffer = rtdb_fold_persisted::live::TransactionBuffer::new(
        base.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget),
    )?;
    row.append(cut, &mut buffer)?;
    let write = buffer.stage()?;
    let live = base.live().apply(&write)?;
    let meta = Arc::new(base.meta.advance(cut)?);

    // Case 1: raw keeper reading equals `horizon`, which widens ONCE to `horizon - 1.5s < horizon`.
    // Both `admit_key` and `anchored_tx_status` must agree the key is still live.
    let safe_before = rtdb_value::lapse::RawSignedLower::from_raw(horizon)
        .widen_once(bounds)
        .unwrap();
    let live_meta = Arc::new(meta.witnessed(safe_before.as_timestamp()));
    assert_eq!(live_meta.effective_retry_floor(), Some(safe_before.as_timestamp()));
    let request = GuardedWrite { key: key.clone(), ..request_value(vec![4; 16]) };
    assert_eq!(live_meta.history_window(), std::time::Duration::ZERO, "the head never folded a window");
    assert_eq!(request.admit_key(safe_before.as_timestamp(), &live_meta), Ok(()));
    let live_head = HeadState::from_parts((**base.catalog()).clone(), live_meta, live.clone(), base.snapshot().lineage_keys().clone())?;
    let live_state = TransactState::new(live_head, Arc::clone(&budget))
        .with_adapter_receipt_retention(std::time::Duration::from_secs(60));
    let point = TransactState::anchored_receipt_read_key(&key, None, Place::Home);
    let mut admission = read_admission(4 << 20)?;
    let wanted = ReceiptMatch::AdapterFingerprint(fingerprint);
    let mut rounds = 0;
    let (answer, reads) = read_until(live_state.head(), &buffers, &mut admission, BTreeSet::new(), |set| {
        rounds += 1;
        live_state.anchored_tx_status(set, &key, None, Place::Home, wanted)
    }).await?;
    assert_eq!(rounds, 2);
    assert!(reads.contains(&point));
    assert_eq!(answer.basis, cut.basis);

    // Case 2: raw keeper reading reaches `horizon + max_ahead_us`, widening ONCE to `horizon`.
    // Both `admit_key` and `anchored_tx_status` now agree on KeyExpired.
    let safe_at = rtdb_value::lapse::RawSignedLower::from_raw(Timestamp(horizon.0 + rtdb_value::lapse::DEFAULT_MAX_AHEAD_US as i64))
        .widen_once(bounds)
        .unwrap();
    let expired_meta = Arc::new(meta.witnessed(safe_at.as_timestamp()));
    assert_eq!(expired_meta.effective_retry_floor(), Some(horizon));
    assert_eq!(request.admit_key(safe_at.as_timestamp(), &expired_meta), Err(crate::ledger::SubmitRefusal::KeyExpired { not_after: horizon }));
    let expired_head = HeadState::from_parts((**base.catalog()).clone(), expired_meta, live, base.snapshot().lineage_keys().clone())?;
    let expired_state = TransactState::new(expired_head, budget)
        .with_adapter_receipt_retention(std::time::Duration::from_secs(60));
    let mut admission2 = read_admission(4 << 20)?;
    for query in [wanted, ReceiptMatch::Key] {
        let mut rounds = 0;
        let err = read_until(expired_state.head(), &buffers, &mut admission2, BTreeSet::new(), |set| {
            rounds += 1;
            assert!(!set.contains(&point));
            expired_state.anchored_tx_status(set, &key, None, Place::Home, query)
        }).await.err().unwrap();
        assert_eq!(rounds, 1);
        assert_eq!(err.code, crate::errors::KEY_EXPIRED);
        assert!(err.prior_use_unknown());
    }
    Ok(())
}

#[test]
fn ordered_comparison_uses_current_submit_and_session_tag() -> Result<()> {
    let mut write = BoundedSeats::request(5, vec![BoundedSeats::put(1, None, 1)], DecisionVisibility::unrestricted());
    let adapter = write.adapter.as_mut().unwrap();
    let before = crate::adapter::ordered_fingerprint(adapter, &adapter.submit, None).unwrap();
    adapter.submit.ops = vec![BoundedSeats::put(1, None, 2)];
    let after = crate::adapter::ordered_fingerprint(adapter, &adapter.submit, None).unwrap();
    assert_ne!(before, after);
    assert_eq!(after, crate::adapter::submit_fingerprint(&adapter.submit, &adapter.fences, None, None).unwrap());

    let mut session = native_request(&[5; 16]);
    session.request_digest = Some([7; 32]);
    assert_eq!(session.retry_fingerprint(&session.canonical_request()?), [7; 32]);
    let tagged = session.with_client_admission_tag(Some(ClientAdmissionTag::from_versioned(1, b"intent").unwrap()));
    assert_ne!(tagged.retry_fingerprint(&tagged.canonical_request()?), [7; 32]);
    Ok(())
}

#[tokio::test]
async fn frameless_refusal_replays_only_with_the_ordered_request() -> Result<()> {
    let seats = BoundedSeats::new().await?;
    let request = BoundedSeats::request(5, vec![BoundedSeats::put(1, None, 1)], DecisionVisibility::unrestricted());
    let append = prepare_typed(&seats.author, &seats.buffers, &request, 2, None).await?;
    let TransactionRecord::Tx(applied) = append.record();
    let mut refused = applied.clone();
    // The record of a refusal keeps no arm of its request, and it has no owner section of the rows it did not write.
    refused.request = Some(RecordedRequest::refused(&request)?);
    (refused.opened, refused.appended, refused.receipt_units) = (Default::default(), None, Default::default());
    refused.adapter_frame = None;
    refused.metadata = Metadata::default();
    refused.effects.clear();
    refused.receipt.adapter = None;
    refused.receipt.outcome = Outcome::Refused { error: firing_sources_retired() };
    let mut forged = refused.clone();
    forged.fingerprint[0] ^= 1;
    assert_eq!(seats.follower.clone().apply(2, TransactionRecord::Tx(forged)).unwrap_err().code, invalid_record().code);
    let recovered = seats.follower.clone().apply(2, TransactionRecord::Tx(refused))?.unwrap();
    assert!(recovered.sources_retired());
    Ok(())
}

#[tokio::test]
async fn series_and_rows_replay_one_decision_and_refuse_together() -> Result<()> {
    use rtdb_fold_persisted::persisted::timeseries_store::{InstantSeriesKey, InstantSeriesManifest};
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::{ColumnDef, ColumnType, TableDef, TableName}, submit::Mutation};
    use rtdb_value::coord::Version as Position;

    let mut seats = BoundedSeats::new().await?;
    let table = TableName::new("app", "samples").unwrap();
    let key = InstantSeriesKey::new(table.table_ref(), b"home".to_vec(), b"x".to_vec());
    let define = Mutation::Define(TableDef {
        table: table.clone(), valid_mode: rtdb_typed::model::ValidMode::Instant, expires: true,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(), indexes: vec![], domain: None, place_by: None,
    });
    let edit = |op| Mutation::InstantSeries(Edit {
        table: table.clone(), place: key.place.clone(), series_id: key.series_id.clone(),
        key_payload: vec![], label: key.place.clone(), op,
    });
    let put = |at_micros, byte| edit(Op::Put(Sample {
        at_micros, value: vec![byte], label: key.place.clone(), units: [vec![byte; 8]].into(),
        expires_micros: None, expires_after_micros: None, accepted_micros: None,
    }));
    let request = |tag, ops| BoundedSeats::request(tag, ops, DecisionVisibility::unrestricted());
    let first = request(2, vec![define, BoundedSeats::put(2, None, 10), put(4, 1), put(5, 2)]);
    let receipt = seats.adopt_and_replay(&first, 2).await?;
    assert_eq!(receipt.outcome, Outcome::Then);
    let next = request(3, vec![
        put(4, 3), edit(Op::Span { from: 4, to: Some(5) }), put(4, 4), put(4, 5), BoundedSeats::put(3, None, 20),
    ]);
    let append = prepare_typed(&seats.author, &seats.buffers, &next, 3, None).await?;
    assert_eq!(append.write().tables()[&BoundedSeats::table().table_ref()].batch().unwrap().len(), 1);
    let Some(EntryBatch::Application(record)) = EntryBatch::read(&append.entry()?)?
        else { panic!("missing mixed decision") };
    let receipt = seats.author.adopt_prepared(&append)?;
    let replayed = seats.follower.apply_prefetched(&seats.buffers, 3, TransactionRecord::Tx(record)).await?;
    assert_eq!(replayed, Some(receipt.clone()));
    let manifest = seats.author.head().meta.instant_series().clone();
    assert_eq!(&manifest, seats.follower.head().meta.instant_series());
    assert_eq!(InstantSeriesManifest::decode_standalone(&manifest.encode_standalone()?)?, manifest);
    let blocks = manifest.series_store(&key).unwrap().blocks();
    assert_eq!(blocks.len(), 2);
    let hides = |slot, cut| blocks[0].retractions.at(manifest.check_retained_version(Position(cut)).unwrap()).hides(slot);
    assert_eq!((hides(0, 2), hides(0, 3), hides(1, 3)), (false, true, false));
    assert_eq!(blocks[1].created_at, receipt.basis.version());
    let rows = blocks[1].samples(|_| Ok(()))?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].value, [5]);
    assert_eq!(rows[0].accepted_micros, Some(receipt.system_time.0));

    let refused = request(4, vec![put(4, 6), BoundedSeats::put(4, Some(6), 30)]);
    let append = prepare_typed(&seats.author, &seats.buffers, &refused, 4, None).await?;
    let TransactionRecord::Tx(tx) = append.record();
    assert!(matches!(tx.receipt.outcome, Outcome::Refused { .. }));
    assert!(tx.metadata().instant_edits().is_empty());
    assert!(!append.write().tables().contains_key(&BoundedSeats::table().table_ref()));
    assert_eq!(append.meta().instant_series(), &manifest);

    let erase = Mutation::Erase(rtdb_typed::submit::EraseUnits {
        units: [vec![5; 8]].into(), permit: [7; 32], hold: None,
        requested_at: None,
    });
    let applied = seats.adopt_and_replay(&request(5, vec![erase]), 4).await?;
    assert_eq!(applied.outcome, Outcome::Then);
    let cleaned = seats.author.head().meta.instant_series();
    assert_eq!(cleaned, seats.follower.head().meta.instant_series());
    let remaining = cleaned.series_store(&key).unwrap().blocks();
    assert_eq!(remaining.len(), 1);
    assert!(remaining[0].retractions.at(cleaned.check_retained_version(Position(4))?).hides(0));
    assert_eq!(remaining[0].samples(|_| Ok(()))?[1].value, [2]);
    Ok(())
}

#[tokio::test]
async fn registered_add_reselects_after_an_intervening_commit() -> Result<()> {
    use rtdb_typed::{
        procedure::{ExecProcedure, Limits, Registry, Refusal as Rejected},
        submit::{BoundedAdd, Branch, Evidence},
    };

    let mut seats = BoundedSeats::new().await?;
    let put = |tag, id| BoundedSeats::request(tag, vec![BoundedSeats::put(id, None, 2)], DecisionVisibility::unrestricted());
    seats.adopt_and_replay(&put(2, 1), 2).await?;
    let mut registry = Registry::default();
    let digest = registry.register(vec![BoundedAdd {
        table: BoundedSeats::table(), place: b"home".to_vec(), id: vec![1], column: "note".into(),
        delta: -1, min: 1, max: i64::MAX, overflow: rtdb_index::total::Overflow::Refuse,
        expires: None, units_on_create: Default::default(), bindings: vec![], bound_debits: Default::default(),
    }], Limits { fuel: 4, memory_bytes: 4096, reads: 1, writes: 1 }, None).unwrap();
    let bind = |tag, amount: i64| registry.bind(ExecProcedure {
        digest, canonical_args: amount.to_be_bytes(), database_id: rtdb_value::coord::LogId::of(BoundedSeats::DATABASE).bytes(),
        retry_key: test_key(&[tag; 16]), epoch: 1, within: None,
    });
    assert!(matches!(bind(5, 0), Err(Rejected::InvalidArgs)));
    let reserve = |tag| GuardedWrite::adapter_admitted([8; 32], bind(tag, 1).unwrap(), DecisionVisibility::unrestricted());
    let pending = reserve(5);
    for position in [3, 4] {
        let candidate = prepare_typed(&seats.author, &seats.buffers, &pending, position, None).await?;
        let TransactionRecord::Tx(tx) = candidate.record();
        assert!(matches!(&tx.receipt.adapter, Some(Evidence::Applied { branch: Branch::Primary, condition_adds, .. })
            if condition_adds.len() == 1 && condition_adds[0].effective_delta == -1));
        drop(candidate);
        if position == 3 {
            seats.adopt_and_replay(&put(3, 2), 3).await?;
        }
    }
    let winner = seats.adopt_and_replay(&reserve(4), 4).await?;
    assert!(matches!(winner.adapter, Some(Evidence::Applied { branch: Branch::Primary, .. })));
    let loser = seats.adopt_and_replay(&pending, 5).await?;
    assert!(matches!(loser.adapter, Some(Evidence::Applied { branch: Branch::Alternative, condition_adds, .. })
        if condition_adds.is_empty()));
    Ok(())
}

#[tokio::test]
async fn registered_denial_survives_restock_and_follower_replay() -> Result<()> {
    use rtdb_fold_persisted::persisted::{prefetch, read_admission};
    use rtdb_typed::{
        procedure::{ExecProcedure, Limits, Registry},
        submit::{BoundedAdd, Branch, Evidence, Refusal},
    };

    let mut seats = BoundedSeats::new().await?;
    let put = |key, stock| BoundedSeats::request(key, vec![BoundedSeats::put(1, None, stock)], DecisionVisibility::unrestricted());
    seats.adopt_and_replay(&put(2, 1), 2).await?;
    let mut registry = Registry::default();
    let mut install = |reserve| {
        registry.register_inventory(BoundedAdd {
            table: BoundedSeats::table(), place: b"home".to_vec(), id: vec![1], column: "note".into(),
            delta: -1, min: 0, max: 2, overflow: rtdb_index::total::Overflow::Refuse,
            expires: None, units_on_create: Default::default(), bindings: vec![], bound_debits: Default::default(),
        }, Limits { fuel: 5, memory_bytes: 4096, reads: 1, writes: 1 },
            [7; 32], [7; 32], "sell", |stock| Ok(stock > reserve)).unwrap()
    };
    let reserve = install(1);
    let changed = install(0);
    let call = |digest, tag| GuardedWrite::adapter_admitted([8; 32], registry.bind(ExecProcedure {
        digest, canonical_args: 1_i64.to_be_bytes(), database_id: rtdb_value::coord::LogId::of(BoundedSeats::DATABASE).bytes(),
        retry_key: test_key(&[tag; 16]), epoch: 1, within: None,
    }).unwrap(), DecisionVisibility::unrestricted());
    let request = call(reserve, 3);
    let receipt = seats.adopt_and_replay(&request, 3).await?;
    assert!(matches!(&receipt.adapter, Some(Evidence::Applied { branch: Branch::Alternative, condition_adds, .. })
        if condition_adds.is_empty()));
    seats.adopt_and_replay(&put(4, 2), 4).await?;
    let rival = call(changed, 3);
    let reopened = request.canonical_request()?.decode()?;
    let fresh = call(reserve, 5);
    let changed_sale = call(changed, 5);
    let reopened_sale = fresh.canonical_request()?.decode()?;
    drop(registry);

    async fn compare_on_both(seats: &BoundedSeats, exact: GuardedWrite, collision: GuardedWrite, committed: Receipt) -> Result<()> {
        let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
        for owner in [&seats.author, &seats.follower] {
            let cut = owner.cut();
            let next = cut.basis.position() + 1;
            let mut budget = read_admission(4 << 20)?;
            let keys = owner.read_keys(&exact, None);
            let reads = prefetch(owner.head(), &seats.buffers, &keys, cut, &mut budget).await?;
            let work = rtdb_typed::submit::SubmitWork::default();
            let retry = exact.clone().with_submit_work(Some(work.clone()));
            let rival = collision.clone().with_submit_work(Some(work.clone()));
            let Resolved::Answered(original) = owner.resolve(&retry, &reads, next, Timestamp(100), &[], &claims)?
                else { panic!("expected original branch") };
            assert_eq!(original, Receipt { replayed: true, ..committed.clone() });
            let Resolved::Answered(conflict) = owner.resolve(&rival, &reads, next, Timestamp(100), &[], &claims)?
                else { panic!("changed procedure cannot append") };
            assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
            let Resolved::Answered(again) = owner.resolve(&retry, &reads, next, Timestamp(101), &[], &claims)?
                else { panic!("conflict must leave the recorded arm intact") };
            assert_eq!(again, original);
            assert_eq!(work.report(), rtdb_typed::submit::SubmitWorkReport { receipt_checks: 3, ..Default::default() });
            assert_eq!(owner.cut(), cut);
        }
        Ok(())
    }

    compare_on_both(&seats, reopened, rival, receipt).await?;
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    for owner in [&seats.author, &seats.follower] {
        let mut budget = read_admission(4 << 20)?;
        let keys = owner.read_keys(&reopened_sale, None);
        let reads = prefetch(owner.head(), &seats.buffers, &keys, owner.cut(), &mut budget).await?;
        let Resolved::Answered(missing) = owner.resolve(&reopened_sale, &reads, 5, Timestamp(100), &[], &claims)?
            else { panic!("a decoded identity cannot execute a missing sale") };
        assert!(matches!(missing.adapter, Some(Evidence::Unrecorded(Refusal::EvidenceUnavailable))));
    }
    let sold = seats.adopt_and_replay(&fresh, 5).await?;
    assert!(matches!(&sold.adapter, Some(Evidence::Applied { branch: Branch::Primary, condition_adds, .. })
        if condition_adds.len() == 1 && condition_adds[0].effective_delta == -1));
    compare_on_both(&seats, reopened_sale, changed_sale, sold).await
}
