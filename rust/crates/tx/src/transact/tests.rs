use rtdb_format::log_record::shard::ShardId;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_fold_core::temporal::time_map::{RECEIPT_BODY, RECEIPT_KEY, RECEIPT_NAMESPACE, receipt_id, receipts_columns};

use prost::Message as _;

use super::db_writer::{ReceiptRow, Version, visible};
use super::*;

fn receipt(key: &[u8]) -> Receipt {
    Receipt {
        key: key.to_vec(), basis: Basis::new([7; 16], 3), system_time: Timestamp(30), outcome: Outcome::Then,
        replayed: false, erasure: Some(rtdb_history::erasure_time::legal_erase_by(Timestamp(30))),
        adapter: None, reservation_guard: None, extension: None, cancelled_deadlines: Vec::new(), not_after: None,
    }
}

fn stored(key: &[u8]) -> StoredReceipt {
    StoredReceipt {
        receipt: receipt(key), fingerprint: [9; 32].into(), receipt_namespace: Some([1; 32]), publication_intent: None,
        anchor: Default::default(),
    }
}

#[test]
fn a_stored_receipt_survives_its_row_encoding() {
    let original = stored(&[4; 16]);
    let decoded = StoredReceipt::decode(&original.encode().unwrap()).unwrap();
    assert_eq!(decoded.receipt, original.receipt);
    assert!(decoded.fingerprint == [9; 32]);
    assert_eq!(decoded.receipt_namespace, Some([1; 32]));
}

#[test]
fn a_receipt_row_fills_every_declared_receipts_column_under_its_lookup_id() {
    let row = stored(&[4; 16]).row(Some([1; 32])).unwrap();
    let id = row.id();
    assert_eq!(id, receipt_id(Some([1; 32]), &[4; 16]));
    let cells = row.cells();
    assert_eq!(cells.get("_id"), Some(&id.as_value()));
    for column in receipts_columns().keys() {
        assert!(cells.contains_key(column), "missing {column}");
    }
    assert_eq!(cells.get(RECEIPT_NAMESPACE), Some(&Value::FixedSizeBinary(vec![1; 32])));
    assert_eq!(cells.get(RECEIPT_KEY), Some(&Value::Binary(vec![4; 16])));
    assert!(matches!(cells.get(RECEIPT_BODY), Some(Value::Binary(_))));
}

#[test]
fn an_unscoped_receipt_row_has_a_null_namespace() {
    let row = ReceiptRow { namespace: None, key: vec![4; 16], encoded: vec![1], anchor: rtdb_value::id::Place::Home };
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
    let row = |anchor| ReceiptRow { namespace: Some([1; 32]), key: b"attempt".to_vec(), encoded: vec![1], anchor };
    let table = keys.table(&rtdb_fold_core::temporal::time_map::receipts_table());

    let home = row(Place::Home);
    assert_eq!(home.id(), receipt_id(Some([1; 32]), b"attempt"), "a home receipt keeps today's id");
    assert_eq!(home.id(), EntityId::Binary(hex_bytes("74e028198f06e88021d28ad647cbaec8")));
    assert_eq!(hex(&table.at(Place::Home, &home.id()).0), "efe9e50224e952ffd7133032632018de");
    assert_eq!(table.at(Place::Home, &home.id()), table.of(&home.id()));

    let anchored = row(anchor);
    assert_eq!(anchored.id(), EntityId::Binary(hex_bytes("15b7459a74e028198f06e88021d28ad6")));
    assert_eq!(hex(&table.at(anchor, &anchored.id()).0), "15b7459ae8705bab445cb756a4612b4d");

    for row in [home, anchored] {
        let anchor = row.anchor;
        let cells = row.cells();
        let Some(Value::Binary(id)) = cells.get("_id") else { panic!("a binary _id") };
        assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(&EntityId::Binary(id.clone()), Some([1; 32]), b"attempt"),
            Some(anchor), "staging reads the anchor back from the row's _id");
    }
    assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(&EntityId::Binary(vec![0; 16]), Some([1; 32]), b"attempt"), None);
}

/// The canonical request of an ordinary transaction under `key`, which an admitted record must carry.
fn request(key: &[u8]) -> CanonicalRequest {
    GuardedWrite {
        key: key.to_vec(), require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(),
        otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None,
        anchor: Place::Home,
    }.canonical_request().unwrap()
}

fn hex_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap()).collect()
}

#[test]
fn transaction_entries_use_one_schema_and_refuse_a_retired_descriptor() -> Result<()> {
    use rtdb_fold_persisted::{history::AnchorChange, sections::TxBatch};
    use rtdb_history::Entry;
    use rtdb_value::{schema::{Framed, Schema, SchemaId}, unit_digest::UnitAnchorKey};

    // The TxBatch descriptor immediately preceding the joint P9 and P11 cutover.
    let retired = SchemaId(hex_bytes("cbaad68599c979eca83d87810b36a3e6d9212cba88d06d5bc51e111a42cb7264").try_into().unwrap());
    let unit = UnitAnchorKey::of(&[1; 8]).unwrap();
    let anchor = Effect::Anchor { unit, change: AnchorChange::Register { place: Place::Home } };
    for effects in [vec![], vec![anchor]] {
        let tx = ResolvedTransact {
            fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), receipt_namespace: None,
            effects: effects.clone(), admitted_at: Timestamp(30), commit_ts: Timestamp(30),
            request: Some(request(b"key")), adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false,
            foreign_deadlines: Default::default(), kept_owner: None, appended: None,
        };
        let record = TransactionRecord::Tx(tx);
        let plain = Entry::single(&TxBatch { payload: record.encode()?.to_vec(), objects: Vec::new() })?;
        let entry = record.entry(&MetadataSections::default())?;
        assert_eq!(entry.encode()?, plain.encode()?);
        let [batch] = entry.sections() else { panic!("expected exactly one batch") };
        assert_eq!((batch.family(), batch.schema()), (TxBatch::NAME, TxBatch::ID));
        let TransactionRecord::Tx(decoded) = TransactionRecord::from_entry(&entry)?.unwrap();
        assert_eq!(decoded.effects(), effects.as_slice());

        let old_entry = Entry::new(vec![Framed::from_parts(batch.family().into(), retired, batch.bytes().to_vec())])?;
        assert_eq!(TransactionRecord::from_entry(&old_entry).err().unwrap().code, rtdb_value::errors::BEHIND_SCHEMA);
    }
    Ok(())
}

#[test]
fn a_transaction_and_its_dedicated_turn_end_share_one_continuing_entry() -> Result<()> {
    use rtdb_fold_persisted::sections::TxBatch;
    use rtdb_format::log_record::{ContinuingRecord as Record, reservation::{ReservationEvent, ReservationRecord}};
    use rtdb_history::Entry;

    let tx = ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), receipt_namespace: None,
        effects: Vec::new(), admitted_at: Timestamp(30), commit_ts: Timestamp(30),
        request: Some(request(b"key")), adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false,
        foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    let payload = TransactionRecord::Tx(tx).encode()?.to_vec();
    let sections = Entry::single(&TxBatch { payload, objects: Vec::new() })?;
    let record = Record::Reservation(ReservationRecord { sequence: 12, event: ReservationEvent::Ended });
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
        key: vec![4; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(), otherwise: Effects::default(),
        requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, anchor: Place::Home,
    };
    let bytes = home.canonical_request().unwrap();
    assert_eq!(bytes.as_bytes(), crate::family::request::guarded_write(&home).encode_to_vec().as_slice(),
        "a home request's canonical bytes are its message");
    assert_eq!(bytes.anchor(), Place::Home);

    let anchored = GuardedWrite { anchor: Place::At([0x15, 0xb7, 0x45, 0x9a]), ..home.clone() };
    let canonical = anchored.canonical_request().unwrap();
    assert!(canonical.as_bytes().ends_with(bytes.as_bytes()));
    assert_ne!(canonical, bytes, "the anchor is part of what the request's digest covers");
    assert_ne!(anchored.logical_sha256().unwrap(), home.logical_sha256().unwrap());
    assert_eq!(canonical.anchor(), anchored.anchor);
    let decoded = canonical.decode().unwrap();
    assert_eq!(decoded.anchor, anchored.anchor);
    assert_eq!(decoded.key, anchored.key);
    assert_eq!(bytes.decode().unwrap().anchor, Place::Home);

    let truncated = &canonical.as_bytes()[..canonical.as_bytes().len() - bytes.as_bytes().len() - 1];
    assert!(GuardedWrite::decode_canonical_request(truncated).is_err());
}

#[test]
fn no_canonical_message_begins_with_the_anchor_tag_s_first_byte() {
    let message = crate::family::request::guarded_write(&request_value(vec![4; 16]));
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
        key,
        require: vec![LINEARIZABLE.into(), RELATIVE_VALID_TIME.into(), LINEARIZABLE.into()],
        window: Window { not_before: Some(Timestamp(1)), before: None, not_after: Some(Timestamp(9)) },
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
        adapter: Some(AdapterSubmission { principal: [6; 32], span: None, custody_edep: None, visibility: rtdb_value::labels::DecisionVisibility::unrestricted(),
            fences: FencePremises::default(), fence_gate: None, fence_admission: None, fence_read_count: None, escrow_issuer: None, observed_revocations: None,
            work: None,
            publication_manifest: None, publication_intent: None, publication_settlement: None, publication_live_until: None,
            owner_settlements: None, staged_unchanged: Default::default(),
            staged_absent: Default::default(),
            guard_opening: None, witnesses: Default::default(), answers: Default::default(), owner_judgments: Default::default(), owner_indexed_guards: Default::default(), owner_kept: None, turn: Default::default(), unique_claims: None, closed_ancestors: false, binding_retirement: None, binding_adoption: None, hold_family: None, submit: Submit {
            database_id: [3; 32], retry_key: vec![5; 16], guards: Vec::new(),
            ops: vec![Mutation::Delete { table: TableName::new("app", "notes").unwrap(), place: b"p".to_vec(), id: b"a".to_vec() }],
            alternative: None, within: None,
        } }),
        request_digest: None, request_memory: None, anchor: Place::Home,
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
fn owner_custody_edep_is_canonical_and_required_on_the_matching_record() -> Result<()> {
    let request = request_value(vec![4; 16]);
    let encoded = request.canonical_request()?;
    let stamp = 0;
    let wrong = 1;
    let stamped = request.clone().with_custody_edep(Some(stamp.clone()))?.canonical_request()?;
    let decoded = stamped.decode()?;
    assert_eq!(decoded.canonical_request()?, stamped);
    assert_eq!(stamped.custody_edep()?, Some(stamp.clone()));
    assert_eq!(stamped.payload()?, encoded.payload()?);
    assert_eq!(stamped.as_bytes(), [b"\xffrtdb.custody-edep.v1\0".as_slice(), &0u64.to_be_bytes(), encoded.as_bytes()].concat());
    assert!(GuardedWrite::decode_canonical_request(b"\xffrtdb.edep-cover.v1\0").is_err());
    assert_eq!(crate::adapter::bind_custody_edep_fingerprint([9; 32], Some(0)), [0xa9, 0x06, 0xec, 0x12, 0xaa, 0xcf, 0x8c, 0x1c, 0xc9, 0xbf, 0x91, 0x0e, 0x69, 0x94, 0x68, 0x2d, 0x59, 0xea, 0x39, 0x12, 0x0a, 0x6f, 0xc1, 0x94, 0x31, 0x53, 0x0a, 0xf0, 0xc3, 0xa5, 0xde, 0x6e]);
    assert_eq!(crate::adapter::bind_custody_edep_fingerprint([9; 32], None), [9; 32]);
    let ordinary = request.adapter.as_ref().unwrap();
    let stamped_submission = decoded.adapter.as_ref().unwrap();
    assert_ne!(
        crate::adapter::ordered_fingerprint(ordinary, &ordinary.submit).unwrap(),
        crate::adapter::ordered_fingerprint(stamped_submission, &stamped_submission.submit).unwrap(),
    );

    let mut tx = ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(&decoded.key), metadata: Metadata::default(), receipt_namespace: None,
        effects: vec![Effect::Delete { table: TableRef::new("app", "notes"), id: EntityId::String("a".into()), valid: Interval::ALL }],
        admitted_at: Timestamp(30), commit_ts: Timestamp(30), request: Some(stamped),
        adapter_frame: Some(Vec::new()), escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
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
fn publication_receipts_share_a_key_across_manifests_but_bind_the_exact_manifest() {
    let adapter = request_value(vec![4; 16]).adapter.unwrap();
    let ordinary = GuardedWrite::adapter(adapter.principal, adapter.submit.clone());
    let make = |manifest| GuardedWrite::publication_admitted(
        adapter.principal, adapter.submit.clone(), manifest, None, DecisionVisibility::unrestricted(),
    );
    let first = make([1; 32]);
    let changed = make([2; 32]);
    assert_ne!(ordinary.key, first.key);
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
    use rtdb_value::labels::ReaderScopeToken;

    let adapter = request_value(vec![4; 16]).adapter.unwrap();
    let token = ReaderScopeToken([11; 32]);
    let part = crate::publication::Part::new(Vec::new(), Vec::new(), None).unwrap();
    let mut retired = part.encode();
    prost::encoding::bytes::encode(4, &token.0.to_vec(), &mut retired);
    assert_eq!(crate::publication::Part::decode(&retired), Err(crate::publication::PartError::InvalidEncoding));

    let request = |asserted| GuardedWrite::publication_admitted(
        adapter.principal, adapter.submit.clone(), [4; 32], Some(&part),
        DecisionVisibility::unrestricted().with_reader_scope_token(asserted),
    );
    let admitted = request(Some(token));
    let unscoped = request(None);
    assert_eq!(admitted.reader_scope_token(), Some(token));
    assert_eq!(unscoped.reader_scope_token(), None);
    let canonical = admitted.canonical_request().unwrap();
    assert_eq!(canonical.as_bytes(), unscoped.canonical_request().unwrap().as_bytes());
    let reopened = canonical.decode().unwrap();
    assert_eq!(reopened.reader_scope_token(), None);
    assert_eq!(reopened.adapter.unwrap().publication_intent, admitted.adapter.unwrap().publication_intent);
}

#[test]
fn bytes_that_do_not_re_encode_to_themselves_are_not_a_canonical_request() {
    let mut message = crate::family::request::guarded_write(&request_value(vec![4; 16]));
    message.require.reverse();
    let unsorted = message.encode_to_vec();
    assert_eq!(GuardedWrite::decode_canonical_request(&unsorted).unwrap_err().code.name, "rtdb/transaction-encoding");
    let mut message = crate::family::request::guarded_write(&request_value(vec![4; 16]));
    message.then.as_mut().unwrap().rows[0].kind = Some(crate::family::proto::row_effect::Kind::Put(crate::family::proto::row_effect::Put {
        table: Some(crate::family::table_ref(&TableRef::new("public", "docs"))),
        rows: vec![crate::family::proto::RequestRow {
            id: Some(crate::family::entity_id(&EntityId::String("a".into()))),
            valid: None,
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
    let cut = |position| Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(10) };
    for version in [1, 2] {
        let at = cut(version);
        let mut tx = TransactionBuffer::new(head.snapshot().clone(), db_writer::tx_key(at)?, Arc::clone(&budget))?;
        let row = |id: &EntityId| StructFields::from([("_id".into(), id.as_value()), ("revision".into(), Value::I64(version as i64))]);
        tx.put(table.clone(), row(&keep), Interval::ALL)?;
        if version == 1 {
            tx.put(table.clone(), row(&erase), Interval::ALL)?;
        } else {
            tx.erase(table.clone(), &erase)?;
        }
        let live = head.live().apply(&tx.stage()?)?;
        head = HeadState::from_parts((**head.catalog()).clone(), Arc::new(head.meta.advance(at)?), live, head.snapshot().lineage_keys().clone())?;
    }
    let iids = [&keep, &erase].map(|id| head.snapshot().lineage_keys().table(&table).of(id));
    let keys: BTreeSet<_> = iids.into_iter().map(|iid| ReadKey::Point { table: table.clone(), iid })
        .chain([ReadKey::BatchTime { pos: 1 }]).collect();
    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let mut admission = rtdb_fold_persisted::catalog::Admission::read(&budget)?;
    let prefetched = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, cut(2), &mut admission).await?;
    let reads = db_writer::Reads::new(&prefetched, &head);
    let view = state::View { head: &head, cut: cut(2), reads: &reads };
    for iid in iids {
        let claim = |version| ClaimEvidence {
            basis: cut(version).basis, footprint: ClaimFootprint::from_regions([ClaimRegion::Row { table: table.clone(), iid }]),
            binding: Default::default(),
        };
        let visibility = DecisionVisibility::unrestricted();
        assert!(!decide::claim_unchanged(&view, &claim(1), Timestamp(10), &visibility)?);
        assert!(decide::claim_unchanged(&view, &claim(2), Timestamp(10), &visibility)?);
    }
    Ok(())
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
        database_id: [1; 32], retry_key: vec![9; 16], guards: Vec::new(), ops, alternative: None, within: None,
    });
    let erase = |hold: bool| AdapterMutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(), permit: [7; 32],
        hold: hold.then(|| Hold { id: b"hold".to_vec(), at: rtdb_typed::submit::HoldAt::Place(b"home".to_vec()) }),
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
    let beyond = crate::log_entry::effects_commit_beyond_erasure;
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
}

#[test]
fn only_erasure_effects_leave_a_suspension_unbroken() {
    let table = || TableRef::new("public", "notes");
    assert!(!crate::log_entry::effect_commits_beyond_erasure(&Effect::Erase {
        table: table(),
        id: EntityId::Binary(vec![1]),
    }));
    assert!(!crate::log_entry::effect_commits_beyond_erasure(&Effect::EraseVersions {
        table: table(),
        id: EntityId::Binary(vec![1]),
        iid: rtdb_value::id::Iid([1; 16]),
        versions: Vec::new(),
        ends_visible: false,
        kept_counts: Default::default(),
    }));
    assert!(crate::log_entry::effect_commits_beyond_erasure(&Effect::Delete {
        table: table(),
        id: EntityId::Binary(vec![1]),
        valid: Interval::ALL,
    }));
    assert!(crate::log_entry::effect_commits_beyond_erasure(&Effect::DeletePlaced {
        table: table(),
        id: EntityId::Binary(vec![1]),
        iid: rtdb_value::id::Iid::default(),
        valid: Interval::ALL,
    }));
}

/// SHARD-v2 §5.1 K2, K3 (R56): an attach's anchor registration is kept, and folded, only at the owner of the unit's anchor
/// cell, and its marker only at the owner of the writing cell: one record carries both, each owner keeps its own.
#[tokio::test]
async fn k3_an_attach_s_registration_and_marker_are_each_kept_and_folded_at_their_own_owner() -> Result<()> {
    use rtdb_fold_persisted::history::{AnchorChange};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};

    let idempotency_key = b"attach-replay-key";
    let receipt = Receipt { erasure: None, ..receipt(idempotency_key) };
    let before = Cut { basis: Basis::new(receipt.basis.database_id(), 2), system_time: Timestamp(20) };
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
    // Shard 1 owns the places [0x40.., 0x80..): the unit's anchor lies there, the writing cell at 0x10.. is home's.
    let placement = ShardRecord::Place {
        places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 1, seat: None,
    };
    let meta = DbHead::genesis(before.basis.database_id()).advance(before)?.fold_shard_record(&placement, 1)?;
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), meta, &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let unit = rtdb_value::unit_digest::UnitAnchorKey::of(b"Placement-key").unwrap();
    let digest = unit.digest().0;
    let cell = RowCell::At(0x1000_0000_0000_0001);
    let place = cell.place();
    let tx = ResolvedTransact {
        fingerprint: [9; 32], receipt, metadata: Metadata::default(), receipt_namespace: None,
        effects: vec![
            Effect::Anchor { unit, change: AnchorChange::Register { place } },
            Effect::Marker { unit: digest, cell },
        ],
        admitted_at: Timestamp(30), commit_ts: Timestamp(30), request: Some(request(idempotency_key)),
        adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    assert_eq!(head.meta.shard_placement().owner(unit.cell()).shard, ShardId(1));
    let placement = head.meta.shard_placement();
    let at_home = tx.retaining_places(&head, &OwnedBy { placement, shard: ShardId::HOME })?;
    let at_anchor = tx.retaining_places(&head, &OwnedBy { placement, shard: ShardId(1) })?;
    assert_eq!(at_home.effects(), &[Effect::Marker { unit: digest, cell }][..]);
    assert_eq!(at_anchor.effects(), &[Effect::Anchor { unit, change: AnchorChange::Register { place } }][..]);

    let mut anchor_owner = TransactState::new(head.clone(), Arc::clone(&memory));
    anchor_owner.apply_prefetched(&buffers, 3, TransactionRecord::Tx(at_anchor)).await?;
    let scopes = anchor_owner.head().meta.shard_placement().unit_scopes().clone();
    assert!(scopes.anchor(&unit).is_some_and(|anchor| anchor.places.contains(&place)));
    assert!(!scopes.is_marked(&digest, place), "the anchor's owner holds no marker of a write it did not make");
    let mut writer = TransactState::new(head, memory);
    writer.apply_prefetched(&buffers, 3, TransactionRecord::Tx(at_home)).await?;
    let scopes = writer.head().meta.shard_placement().unit_scopes().clone();
    assert!(scopes.is_marked(&digest, place) && scopes.anchor(&unit).is_none());
    Ok(())
}

/// SHARD-v1 §13 A4: a claim's basis above the head is refused unless the reads span shards, and then only at or below
/// the version below the decision's, of this database. `exact` itself still refuses every basis above the head, though
/// the batch-time lookup would answer one with the head's time. A basis an in-place restore undid is refused on every
/// path, a shard that restored only its global replica included (review counterexample 2).
#[tokio::test]
async fn a_claim_basis_above_the_head_needs_reads_across_shards_below_the_decision() -> Result<()> {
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
    let future = [10, 12, u64::MAX];
    let keys: BTreeSet<ReadKey> = [7].into_iter().chain(future).map(|pos| ReadKey::BatchTime { pos })
        .chain([5, 7, 10].map(|pos| ReadKey::CutTime { pos })).collect();
    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let mut admission = rtdb_fold_persisted::catalog::Admission::read(&budget).unwrap();
    let mut prefetched = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, cut, &mut admission).await?;
    {
        // N = 1: one shard's reads. The lookup answers every future position with the head's time; no claim takes it.
        let reads = db_writer::Reads::new(&prefetched, &head);
        assert_eq!(reads.batch_time(u64::MAX)?, Some(Timestamp(20)));
        for position in future {
            assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(position)).unwrap_err().code.name, "rtdb/unknown-basis", "{position}");
            assert_eq!(state::exact(&reads, cut, basis(position)).unwrap_err().code.name, "rtdb/unknown-basis", "{position}");
        }
        assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(7))?.system_time, Timestamp(10));
    }
    // Read across shards for a decision at 12: a basis at 10 is below it, at the newest batch time of every shard
    // read; 12 and above are not yet decided.
    prefetched.read_across(11);
    let reads = db_writer::Reads::new(&prefetched, &head);
    assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(10))?, Cut { basis: basis(10), system_time: Timestamp(20) });
    for position in [12, u64::MAX] {
        assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(position)).unwrap_err().code.name, "rtdb/unknown-basis", "{position}");
    }
    let mut other = database_id;
    other[0] ^= 0xff;
    assert_eq!(state::claim_cut(&head.meta, &reads, cut, Basis::new(other, 10)).unwrap_err().code.name, "rtdb/unknown-basis");
    // `exact` and every caller of it but a claim refuse a basis above the head as before.
    assert_eq!(state::exact(&reads, cut, basis(10)).unwrap_err().code.name, "rtdb/unknown-basis");

    // Home's restore to 5 at 11, folded as a replica restore: a basis in `(5, 11)` is refused before any lookup, on the
    // path across shards and on one shard's; 5 itself is not undone.
    let restored = head.meta.restored_global_replica(RestoreRecord {
        position: 5, cap: Timestamp(20), at: 11, through: 11, root: [0; 32], kept: None, scope_change: None, previous_marker: None,
    }).unwrap();
    for position in [7, 10] {
        assert_eq!(state::claim_cut(&restored, &reads, cut, basis(position)).unwrap_err().code.name, rtdb_value::error::CUT_UNDONE, "{position}");
    }
    assert_eq!(state::claim_cut(&restored, &reads, cut, basis(5))?.basis, basis(5), "5 itself is not undone");
    Ok(())
}
/// `retaining_places` marks a share's receipt elsewhere exactly when the applying shard does not own the transaction's
/// anchor, and never otherwise: on every effect path it keeps (a placement declaration, a row erase, an erase scope, a
/// census index over a home table) the flag is false while the anchor is owned, whatever else the share drops; a mark the
/// transaction already carried survives; and the flag is not encoded, so a decoded record holds it clear.
#[test]
fn retaining_places_marks_the_receipt_elsewhere_only_where_the_anchor_is_not_owned() -> Result<()> {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let table = TableRef::new("public", "docs");
    let tx = |effects: Vec<Effect>| ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects, receipt_namespace: None, admitted_at: Timestamp(30),
        commit_ts: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    let paths = [
        Effect::Place { table: table.clone(), placement: rtdb_value::id::PlacementClass::default() },
        Effect::Erase { table: table.clone(), id: EntityId::String("a".into()) },
        Effect::CensusIndex { table: table.clone(), rows: Vec::new() },
    ];
    assert_eq!(tx(Vec::new()).anchor(), Place::Home);
    for effect in paths {
        let whole = tx(vec![effect.clone()]);
        assert!(!whole.receipt_elsewhere(), "a record as a log holds it carries no mark: {effect:?}");
        // Owning everything, and owning the anchor but nothing else the effect names: the receipt stays here.
        assert!(!whole.retaining_places(&head, &crate::transact::ByPlace::new(|_| true))?.receipt_elsewhere(), "owns all: {effect:?}");
        assert!(!whole.retaining_places(&head, &crate::transact::ByPlace::new(|place| place == Place::Home))?.receipt_elsewhere(), "owns the anchor: {effect:?}");
        // Owning nothing, the anchor included, moves the receipt with it; an earlier mark is never cleared.
        assert!(whole.retaining_places(&head, &crate::transact::ByPlace::new(|_| false))?.receipt_elsewhere(), "owns none: {effect:?}");
        let marked = whole.clone().with_receipt_elsewhere(true);
        assert!(marked.retaining_places(&head, &crate::transact::ByPlace::new(|_| true))?.receipt_elsewhere(), "an earlier mark survives: {effect:?}");
    }
    // The flag is not encoded: a decoded record holds it clear.
    let marked = tx(Vec::new()).with_receipt_elsewhere(true);
    assert!(marked.receipt_elsewhere());
    let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&TransactionRecord::Tx(marked).encode()?)?;
    assert!(!decoded.receipt_elsewhere());
    Ok(())
}

#[test]
fn a_shard_folds_only_its_bound_deletes_from_a_definition() -> Result<()> {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(memory), rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    let key = rtdb_typed::bound::BoundKey { table: rtdb_typed::model::TableName::new("app", "seats").unwrap(), index: "charges".into(), scope: b"[]".to_vec() };
    let blocks = rtdb_typed::bound::bound_blocks_table().table.table_ref();
    let parents = rtdb_typed::bound::bounds_table().table.table_ref();
    let RowCell::At(cell) = crate::typed::placer::declared_cell(&head, &parents, &key.parent_key()) else { panic!("a parent's key cell") };
    let placement = head.meta.shard_placement().fold_record(&ShardRecord::Place {
        places: vec![PlaceRange::Cells { start: cell.to_be_bytes(), end: cell.checked_add(1).map(u64::to_be_bytes) }],
        shard: ShardId(5), epoch: 1, seat: None,
    }, 1)?;
    let meta = Arc::new(head.meta.with_shard_placement(placement));
    let head = head.with_meta(meta);
    let delete = |table: &TableRef, key: Vec<u8>| Effect::Delete { table: table.clone(), id: EntityId::Binary(key), valid: Interval::ALL };
    let parent = Effect::DeletePlaced { table: parents.clone(), id: EntityId::Binary(key.parent_key()), valid: Interval::ALL,
        iid: crate::typed::placer::row_iid(head.snapshot().lineage_keys(), head.snapshot().placement(&parents), &parents, &key.parent_key())? };
    let effects = vec![parent.clone(), delete(&blocks, key.block_key(0)), delete(&blocks, key.block_key(5)),
        delete(&TableRef::new("app", "seats"), b"row".to_vec())];
    let mut metadata = Metadata::default();
    metadata.define(key.table.table_ref(), BranchTable { dropped: true, ..BranchTable::default() });
    let tx = ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata, effects, receipt_namespace: None, admitted_at: Timestamp(30),
        commit_ts: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false,
        foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    let at_five = tx.bound_deletes_at(&head, ShardId(5)).unwrap();
    assert_eq!(at_five.effects(), [parent, delete(&blocks, key.block_key(5))].as_slice());
    assert!(at_five.receipt_elsewhere() && at_five.metadata().is_empty());
    assert_eq!(tx.bound_deletes_at(&head, ShardId::HOME).unwrap().effects(), [delete(&blocks, key.block_key(0))].as_slice());
    assert!(tx.bound_deletes_at(&head, ShardId(3)).is_none());
    Ok(())
}

#[test]
fn replay_requires_the_authored_placed_iid_for_a_bound_parent_put() -> Result<()> {
    use rtdb_fold_persisted::sections::{KeyedRowAddress, RowAddresses, RowSlot};
    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([7; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(memory), rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    let key = rtdb_typed::bound::RuntimeBound::UnpublishedBytes.key().parent_key();
    let table = rtdb_typed::bound::bounds_table().table.table_ref();
    let keys = head.snapshot().lineage_keys();
    let placed = crate::typed::placer::row_iid(keys, head.snapshot().placement(&table), &table, &key)?;
    let legacy = keys.table(&table).of(&EntityId::Binary(key.clone()));
    let tx = |iid| -> Result<ResolvedTransact> {
        let writer_receipt = [1; 32];
        let addresses = RowAddresses::from_local_slots([7; 16], rtdb_value::coord::Version(3), vec![RowSlot { table: table.clone(), writer_receipt }])?
            .with_keyed_rows(vec![KeyedRowAddress { writer_receipt, iid, place_digest: keys.change_place(&table, b"bound"),
                row_hash: keys.row_coordinate(&table, &key), column_coordinates: Default::default() }])?;
        let effects = vec![Effect::Put { table: table.clone(), valid: Interval::ALL,
            cells: StructFields::from([("_id".into(), Value::Binary(key.clone()))]) }];
        Ok(ResolvedTransact { fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects,
            receipt_namespace: None, admitted_at: Timestamp(30), commit_ts: Timestamp(30), request: None, adapter_frame: None,
            escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None,
            appended: Some(MetadataSections::routed(None, None, Some(addresses))) })
    };
    assert_eq!(crate::typed::bound_places::check_replay_bounds(&head, &tx(legacy)?).unwrap_err().code, crate::errors::FORMAT_UNSUPPORTED);
    crate::typed::bound_places::check_replay_bounds(&head, &tx(placed)?)
}

/// A version erase of a row of a table placed by a column other than `_id` follows the iid it was keyed at, as an erase by
/// iid does (SHARD-v2 typed places): its id alone names no locality value, so the retention never recomputes the place.
#[test]
fn retaining_places_keeps_a_version_erase_of_a_placed_table_where_its_iid_lies() -> Result<()> {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let table = TableRef::new("app", "rows");
    let at = Place::At([7, 7, 7, 7]);
    let mut iid = [0u8; 16];
    iid[..4].copy_from_slice(&[7, 7, 7, 7]);
    let tx = |effects: Vec<Effect>| ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects, receipt_namespace: None, admitted_at: Timestamp(30),
        commit_ts: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    let erase = Effect::EraseVersions {
        table: table.clone(), id: EntityId::Binary(b"key".to_vec()), iid: rtdb_value::id::Iid(iid), versions: Vec::new(),
        ends_visible: false, kept_counts: Default::default(),
    };
    let placed = Effect::Place { table: table.clone(), placement: rtdb_value::id::PlacementClass::PlaceBy { column: "place".into() } };
    let both = tx(vec![placed, erase]);
    let kept_at = |owned: Place| -> Result<usize> {
        Ok(both.retaining_places(&head, &crate::transact::ByPlace::new(|place| place == owned))?.effects().len())
    };
    assert_eq!(kept_at(at)?, 2, "the owner of the iid's place keeps the erase and the declaration");
    assert_eq!(kept_at(Place::Home)?, 1, "another shard keeps the declaration only");
    Ok(())
}

/// `retaining_places_and_routers` keeps a router lifecycle row where the typed place its generation's scope names lies, the
/// way a replay of an `Adopted` at home (home locating every typed place at `Home`) and the shards' tails retain it, and
/// never where plain `retaining_places` would put it (SHARD-v2 ix-routers).
#[test]
fn a_router_row_is_retained_where_its_generation_s_place_lies() -> Result<()> {
    use rtdb_index::generation::{RouterGenerationId, RouterScope};
    use crate::typed::routers::{router_generations_table, router_row_id};
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let row = |place: &[u8]| {
        let id = RouterGenerationId {
            scope: RouterScope { table: TableRef::new("app", "items"), projection: [1; 32], table_generation: 0, place: place.to_vec() },
            staged_at: rtdb_value::coord::Version(3),
        };
        let EntityId::String(key) = router_row_id(&id).unwrap() else { panic!("a router row is keyed by a string") };
        Effect::Put {
            table: router_generations_table(), valid: Interval::ALL,
            cells: StructFields::from([("_id".into(), Value::Utf8(key))]),
        }
    };
    let (alpha, beta) = (row(b"alpha"), row(b"beta"));
    let tx = ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects: vec![alpha.clone(), beta.clone()],
        receipt_namespace: None, admitted_at: Timestamp(30), commit_ts: Timestamp(30), request: Some(request(b"key")),
        adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    let elsewhere = Place::At([1; 4]);
    let places: crate::typed::placer::TypedPlaces = |_, _, name| if name == b"alpha" { Place::At([1; 4]) } else { Place::Home };
    let held = |owned: Place| -> Result<Vec<Effect>> {
        Ok(tx.retaining_places_and_routers(&head, &crate::transact::ByPlace::new(|place| place == owned), places)?.effects().to_vec())
    };
    let kept = |effects: &[Effect], effect: &Effect| effects.iter().any(|held| held == effect);
    let there = held(elsewhere)?;
    assert!(kept(&there, &alpha) && !kept(&there, &beta), "the owner of alpha's place keeps alpha's row only");
    let home = held(Place::Home)?;
    assert!(kept(&home, &beta) && !kept(&home, &alpha), "home keeps the rows of the places it locates at Home only");
    Ok(())
}

/// A held copy of a source-place hold is retained where its source place lies, so a split that moves the place moves the
/// copy with it, and the giver keeps none (SHARD-v2 R33).
#[test]
fn a_held_copy_is_retained_where_its_source_place_lies() -> Result<()> {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let copy = |place: &[u8], id: &[u8]| Effect::Put {
        table: rtdb_typed::model::legal_hold_definition().table.table_ref(), valid: Interval::ALL,
        cells: StructFields::from([
            ("_id".into(), Value::Binary(id.to_vec())), ("source_table".into(), Value::Utf8("app.items".into())),
            ("source_place".into(), Value::Binary(place.to_vec())), ("source_id".into(), Value::Binary(b"r1".to_vec())),
        ]),
    };
    let (alpha, beta) = (copy(b"alpha", b"1"), copy(b"beta", b"2"));
    let tx = ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects: vec![alpha.clone(), beta.clone()],
        receipt_namespace: None, admitted_at: Timestamp(30), commit_ts: Timestamp(30), request: Some(request(b"key")),
        adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    let two = Place::At([2; 4]);
    let places: crate::typed::placer::TypedPlaces = |_, _, name| if name == b"alpha" { Place::At([2; 4]) } else { Place::Home };
    let held = |owned: Place| -> Result<Vec<Effect>> {
        Ok(tx.retaining_places_and_routers(&head, &crate::transact::ByPlace::new(|place| place == owned), places)?.effects().to_vec())
    };
    let (shard_two, home) = (held(two)?, held(Place::Home)?);
    assert!(shard_two.contains(&alpha) && !shard_two.contains(&beta), "shard 2 holds the copy at its place only");
    assert!(home.contains(&beta) && !home.contains(&alpha), "home holds the copies of places it locates at Home only");
    // After a split moves alpha's place from shard 2 to shard 3, the copy follows it.
    let three = Place::At([3; 4]);
    let moved: crate::typed::placer::TypedPlaces = |_, _, name| if name == b"alpha" { Place::At([3; 4]) } else { Place::Home };
    let receiver = tx.retaining_places_and_routers(&head, &crate::transact::ByPlace::new(|place| place == three), moved)?;
    assert!(receiver.effects().contains(&alpha));
    let giver = tx.retaining_places_and_routers(&head, &crate::transact::ByPlace::new(|place| place == two), moved)?;
    assert!(!giver.effects().contains(&alpha));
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
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects: effects.clone(),
        receipt_namespace: None, admitted_at: Timestamp(30), commit_ts: Timestamp(30), request: Some(request(b"key")),
        adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: Some(appended),
    };
    Ok((tx, effects))
}

/// SHARD-v2 R33, R57 §1, §6, R75 (unrun; fixture guessed): a held copy and every index entry of it, its unit posting included,
/// are retained together where the copy's source row lies, never at their own keys' cells: a split hands all of them to the
/// receiver and leaves the giver none, a merge brings all of them back, and a handoff repeated over what it retained keeps the
/// same. The addresses authored at the source row's cell travel with them.
#[test]
fn a_held_copy_and_its_entries_hand_off_together_by_the_source_row_s_cell() -> Result<()> {
    use rtdb_value::cell::Cell;
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let (two, three) = (Place::At([2; 4]), Place::At([3; 4]));
    let before: crate::typed::placer::TypedPlaces = |_, _, name| if name == b"alpha" { Place::At([2; 4]) } else { Place::Home };
    let after: crate::typed::placer::TypedPlaces = |_, _, name| if name == b"alpha" { Place::At([3; 4]) } else { Place::Home };
    let source = crate::typed::placer::Locator::new(&head, after).cell(&TableRef::new("app", "items"), &rtdb_value::place::row_key(b"alpha", b"r1"));
    let (tx, effects) = held_record(b"alpha", b"held-key", source)?;
    let kept = |owned: Place, places: crate::typed::placer::TypedPlaces| -> Result<ResolvedTransact> {
        tx.retaining_places_and_routers(&head, &crate::transact::ByPlace::new(|place| place == owned), places)
    };
    let holds_all = |retained: &ResolvedTransact| effects.iter().all(|effect| retained.effects().contains(effect));
    let holds_none = |retained: &ResolvedTransact| effects.iter().all(|effect| !retained.effects().contains(effect));

    // Before the split the owner of the source row's place holds the copy and every entry, home none of them.
    assert!(holds_all(&kept(two, before)?), "the source row's owner holds the copy with its posting and entries");
    assert!(holds_none(&kept(Place::Home, before)?), "no entry lies at its own key's cell, Home");
    // A split moves the source row's place from shard 2 to shard 3: the receiver takes them all, the giver keeps none.
    let receiver = kept(three, after)?;
    assert!(holds_all(&receiver), "the receiver adopts the copy and every entry of it in one step");
    assert!(holds_none(&kept(two, after)?), "the giver keeps neither the copy nor any entry");
    let addresses = receiver.row_addresses().expect("the receiver carries the addresses of what it holds");
    assert_eq!(addresses.rows().len(), 4, "the copy's and its three entries' addresses travel with them");
    assert!(addresses.rows().iter().all(|row| row.cell == source));
    // A handoff repeated over what it retained retains the same (an adopted copy replayed, a retried Adopted).
    let again = receiver.retaining_places_and_routers(&head, &crate::transact::ByPlace::new(|place| place == three), after)?;
    assert_eq!(again.effects(), receiver.effects(), "a repeated handoff is idempotent");
    assert_eq!(again.row_addresses(), receiver.row_addresses());
    // A merge gives every place back to one owner, which holds them all.
    let merged = tx.retaining_places_and_routers(&head, &crate::transact::ByPlace::new(|_| true), after)?;
    assert!(holds_all(&merged), "a merge brings the copy and its entries back together");
    assert_eq!(merged.effects().iter().filter(|effect| effects.contains(effect)).count(), effects.len(), "each once");
    // An entry whose copy the record does not write keeps its own key's cell: no record splits a copy from its entries.
    let (_, lone) = held_record(b"alpha", b"other-key", Cell::Home)?;
    let stray = ResolvedTransact { effects: vec![lone[2].clone()], appended: None, ..tx.clone() };
    let home = stray.retaining_places_and_routers(&head, &crate::transact::ByPlace::new(|place| place == Place::Home), after)?;
    assert!(home.effects().contains(&lone[2]), "an entry alone stays where its key lies");
    Ok(())
}

/// A kept-total carry counts into the partial of the owner of its erased row's cell (SHARD-v2 R57 §3.1, ix-guard R28): a shard
/// keeps the count of the rows at the cells it owns, and one that re-applies the erase without owning that partial (it took
/// the cell by handoff; the giver's partial moves only whole, by its carry) keeps the erase and never counts it again.
#[test]
fn a_kept_total_carry_follows_its_row_s_cell_and_is_not_counted_again_by_a_shard_that_took_the_cell() -> Result<()> {
    use crate::transact::{Owns, RowCell, db_writer::KeptCount};
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    ).with_declared_placements(&BTreeMap::from([
        (TableRef::new("app", "items"), rtdb_value::id::PlacementClass::PlaceBy {
            column: rtdb_value::id::KEY_PLACE_COLUMN.into(),
        }),
    ]))?;
    let erase = |place: &[u8], iid: [u8; 16]| Effect::EraseVersions {
        table: TableRef::new("app", "items"), id: EntityId::Binary(rtdb_value::place::row_key(place, b"r1")),
        iid: rtdb_value::id::Iid(iid), versions: Vec::new(), ends_visible: true,
        kept_counts: std::collections::BTreeSet::from([KeptCount { index: "total".into(), projection: [1; 32], event: None, group: None }]),
    };
    let (alpha, beta) = (erase(b"alpha", [2; 16]), erase(b"beta", [3; 16]));
    let tx = ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects: vec![alpha.clone(), beta.clone()],
        receipt_namespace: None, admitted_at: Timestamp(30), commit_ts: Timestamp(30), request: Some(request(b"key")),
        adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    let held = |owned: Place| -> Result<Vec<Effect>> {
        Ok(tx.retaining_places(&head, &crate::transact::ByPlace::new(|place| place == owned))?.effects().to_vec())
    };
    let (shard_two, shard_three) = (held(Place::At([2; 4]))?, held(Place::At([3; 4]))?);
    assert!(shard_two.contains(&alpha) && !shard_two.contains(&beta), "the owner keeps the carry of its own cells only");
    assert!(shard_three.contains(&beta) && !shard_three.contains(&alpha));

    /// A receiver of a handoff: it owns the cells, and holds no partial of the giver's.
    struct Took;
    impl Owns for Took {
        fn cell(&self, _: RowCell) -> bool { true }
        fn copy(&self, _: Place) -> bool { true }
        fn partial_place(&self, _: Place) -> bool { false }
        fn partial(&self, _: RowCell) -> bool { false }
        fn shard_local(&self, _: rtdb_format::log_record::shard::ShardId) -> bool { true }
    }
    let took = tx.retaining_places(&head, &Took)?;
    assert_eq!(took.effects().len(), 2, "the erase of each row is kept: a row is the cell owner's");
    for effect in took.effects() {
        let Effect::EraseVersions { kept_counts, .. } = effect else { panic!("an erase stays an erase") };
        assert!(kept_counts.is_empty(), "its kept count lies in the giver's partial, which moves by its carry");
    }
    Ok(())
}

/// An expiry fold counts into the partial of the shard that swept the rows, and into no other owner's (SHARD-v2 R57 §3.1).
#[test]
fn an_expiry_fold_is_kept_by_the_owner_that_swept_and_not_replayed_by_a_receiver_of_its_cells() -> Result<()> {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let event = rtdb_typed::submit::ExpiredEvent {
        key: rtdb_value::place::row_key(b"alpha", b"event"),
        version: rtdb_index::projection::VersionId { iid: [9; 16], system_from: 3, version: 0, ordinal: 7 },
        deadline: 8,
        group: None,
    };
    let fold = Effect::FoldExpired { table: rtdb_typed::model::TableName::try_from("app.items".to_owned()).unwrap(),
        place: b"alpha".to_vec(), projection: [1; 32], events: [event].into() };
    let tx = ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects: vec![fold.clone()],
        receipt_namespace: None, admitted_at: Timestamp(30), commit_ts: Timestamp(30), request: Some(request(b"key")),
        adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    let at_home = tx.retaining_places(&head, &crate::transact::ByPlace::new(|place| place == Place::Home))?;
    assert!(at_home.effects().contains(&fold));
    let elsewhere = tx.retaining_places(&head, &crate::transact::ByPlace::new(|place| place != Place::Home))?;
    assert!(!elsewhere.effects().contains(&fold));
    Ok(())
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
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects, receipt_namespace: None, admitted_at: Timestamp(30),
        commit_ts: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    });
    let typed = TableRef::new("app", "parts");
    let registry = super::db_writer::whole_table(&crate::typed::cells::definitions());
    let TransactionRecord::Tx(mut declaration) = tx(vec![]);
    declaration.metadata.define(typed.clone(), BranchTable::default());
    assert_eq!(state.index_reads(&TransactionRecord::Tx(declaration)), BTreeSet::from([registry.clone()]));
    let placement = Effect::Place { table: typed.clone(), placement: rtdb_value::id::PlacementClass::Home };
    assert_eq!(state.index_reads(&tx(vec![placement])), BTreeSet::from([registry.clone()]));
    let id = EntityId::Binary(b"row".to_vec());
    let keys = state.index_reads(&tx(vec![Effect::Delete { table: typed.clone(), id: id.clone(), valid: Interval::ALL }]));
    let iid = head.snapshot().row_iid(&typed, &id, None)?;
    assert_eq!(keys, BTreeSet::from([ReadKey::Point { table: typed.clone(), iid }, registry.clone()]));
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

#[test]
fn text_evidence_tracks_the_cells_each_owner_holds() -> Result<()> {
    use rtdb_fold_persisted::{history::ShardPlacement, sections::TextEvidenceShare};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};

    let place = Place::At(9u32.to_be_bytes());
    let record = ShardRecord::Place {
        places: vec![PlaceRange::Cells { start: (9u64 << 32).to_be_bytes(), end: Some(((9u64 << 32) + 10).to_be_bytes()) }],
        shard: ShardId(1), epoch: 1, seat: None,
    };
    let placement = ShardPlacement::default().fold_record(&record, 1)?;
    for shard in [ShardId::HOME, ShardId(1)] {
        let owns = OwnedBy { placement: &placement, shard };
        assert_eq!(keep_text_evidence(&placement, &owns, place), TextEvidenceShare::Cells);
    }
    let outsider = OwnedBy { placement: &placement, shard: ShardId(2) };
    assert_eq!(keep_text_evidence(&placement, &outsider, place), TextEvidenceShare::Nothing);
    let home = OwnedBy { placement: &placement, shard: ShardId::HOME };
    assert_eq!(keep_text_evidence(&placement, &home, Place::Home), TextEvidenceShare::Whole);
    Ok(())
}

#[tokio::test]
async fn placed_owner_authors_and_replays_its_own_text_erase() -> Result<()> {
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
    use rtdb_fold_persisted::{live::sql_placed, sections::TextEraseCorrections};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
    use rtdb_history::admission::SchemaAdmitted;
    use rtdb_index::{projection::VersionId, section::SectionKey, text::epochs::{CorpusDelta, PartitionDelta, PlaceEpochs}};
    use rtdb_value::{id::PlacementClass, schema::Schema};

    let idempotency_key = b"placed-erase-replay";
    let receipt = receipt(idempotency_key);
    let before = Cut { basis: Basis::new(receipt.basis.database_id(), 2), system_time: Timestamp(20) };
    let erase = Cut { basis: receipt.basis, system_time: receipt.system_time };
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
    let table = TableRef::new("public", "docs");
    let class = PlacementClass::PlaceBy { column: "_id".to_owned() };
    let id = EntityId::String("erased".into());
    let keys = rtdb_keys::memory::lineage_keys();
    let (place, cell) = sql_placed(&keys, &table, &class, &id, None)?;
    let Place::At(prefix) = cell.place() else { panic!("expected a placed row") };
    let iid = rtdb_fold_persisted::live::row_iid(&keys, &table, &class, &id, None)?;
    let mark = EraseMark { time: Timestamp(19), version: 0, ordinal: 1 };
    let source = VersionId { iid: iid.0, system_from: mark.time.0, version: mark.version, ordinal: mark.ordinal };
    let key = SectionKey { table: table.clone(), identity: [2; 32], generation: 1 };
    let owner = ShardId(1);
    let place_end = u32::from_be_bytes(prefix).checked_add(1).map(u32::to_be_bytes);
    let placement = ShardRecord::Place {
        places: vec![PlaceRange::Prefixes { start: prefix, end: place_end }],
        shard: owner, epoch: 1, seat: None,
    };
    let mut meta = DbHead::genesis(before.basis.database_id()).advance(before)?
        .fold_shard_record(&placement, 1)?
        .admit_schemas(
            SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID),
            &rtdb_fold_persisted::catalog::roots::host_inventory(),
        )?;
    meta.install_text_epochs(key.clone(), place.clone(), PlaceEpochs::from_sources(before, None, BTreeMap::from([
        (source, (None, PartitionDelta {
            corpus: CorpusDelta { documents: 1, length: 3, frequencies: BTreeMap::new() },
            expiries: BTreeMap::new(),
        })),
    ]))?);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), meta, &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
        keys,
    ).with_declared_placements(&BTreeMap::from([(table.clone(), class)]))?;
    let tx = ResolvedTransact {
        fingerprint: [9; 32], receipt, metadata: Metadata::default(), receipt_namespace: None,
        effects: vec![Effect::EraseVersions {
            table: table.clone(), id, iid, versions: vec![mark], ends_visible: false, kept_counts: Default::default(),
        }],
        admitted_at: erase.system_time, commit_ts: erase.system_time, request: Some(request(idempotency_key)),
        adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    let placement = head.meta.shard_placement();
    let elsewhere = tx.retaining_places(&head, &OwnedBy { placement, shard: ShardId::HOME })?;
    let share = tx.retaining_places(&head, &OwnedBy { placement, shard: owner })?;
    let state = TransactState::new(head.clone(), Arc::clone(&memory));
    assert!(state.author_owner_text_erase(&buffers, ShardId::HOME, &elsewhere).await?.is_none());
    assert!(state.author_owner_text_erase(&buffers, ShardId::HOME, &share).await.is_err());
    let evidence = state.author_owner_text_erase(&buffers, owner, &share).await?.unwrap();
    assert_eq!(evidence.cut(), erase);
    assert_eq!(evidence.source_transitions()[&(key.clone(), place.clone())].retired, BTreeSet::from([source]));
    assert_eq!(state.cut(), before);
    assert!(state.head().meta.text_epochs(&key, &place).unwrap().contains_source_version(source));

    let encoded = evidence.encode()?;
    let share = share.with_owner_text_erase(TextEraseCorrections::try_decode(&encoded)?)?;
    assert!(share.clone().with_owner_text_erase(evidence).is_err());
    let mut masks = LineageErasures::default();
    masks.erase_version(&table, iid, mark, (erase.system_time, erase.basis.position()));
    let mut replay = TransactState::new(head.with_lineage_erasures(Arc::new(masks)), memory);
    replay.apply_prefetched(&buffers, erase.basis.position(), TransactionRecord::Tx(share)).await?;
    let corrected = replay.head().meta.text_epochs(&key, &place).unwrap();
    assert!(!corrected.contains_source_version(source));
    assert_eq!(corrected.statistics(before.basis.version(), &[]).unwrap().1.documents, 0);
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
    use rtdb_index::{projection::VersionId, section::SectionKey, text::epochs::{CorpusDelta, PartitionDelta, PlaceEpochs}};
    use rtdb_value::{coord::Version, schema::Schema};

    let idempotency_key = b"ordered-erase-replay";
    let receipt = receipt(idempotency_key);
    let erase = Cut { basis: receipt.basis, system_time: receipt.system_time };
    let before = Cut { basis: Basis::new(receipt.basis.database_id(), 2), system_time: Timestamp(20) };
    let inventory = rtdb_fold_persisted::catalog::roots::host_inventory();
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
    let catalog = head.catalog().with_table_catalog(Arc::new(head.snapshot().table_catalog().clone()));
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
    let mut meta = (*head.meta).clone();
    meta.install_text_epochs(key.clone(), place.clone(), PlaceEpochs::from_sources(before, None, sources)?);
    let head = head.with_meta(Arc::new(meta));
    let record = ResolvedTransact {
        fingerprint: [9; 32], receipt, metadata: Metadata::default(), receipt_namespace: None,
        effects: vec![Effect::EraseVersions {
            table: table.clone(), id, iid, versions: vec![mark], ends_visible: false, kept_counts: Default::default(),
        }],
        admitted_at: erase.system_time, commit_ts: erase.system_time, request: Some(request(idempotency_key)), adapter_frame: None,
        escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    let resolved = super::state::prepare(&head, &memory, &ReadSet::empty(before), None, |_| {
        Ok(super::decide::Decision::Append { position: erase.basis.position(), tx: record, cut: erase, escrow_bounds: Default::default() })
    })?;
    let Resolved::Decided(append, _) = resolved else { panic!("erase should need no row reads") };
    let encoded = append.entry()?;
    let evidence = encoded.decode_section::<TextEraseCorrections>()?.unwrap();
    assert_eq!(evidence.source_transitions()[&(key.clone(), place.clone())].retired, BTreeSet::from([source]));
    let record = TransactionRecord::from_entry(&encoded)?.unwrap();
    if locality.is_some() {
        let mut legacy = (*head.meta).clone();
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
    use rtdb_index::{section::SectionKey, text::epochs::{CorpusDelta, ErasePartition, PartitionDelta, PlaceEpochs, SampleSubtraction, StatisticsAxis}};
    use rtdb_value::{coord::Version, schema::Schema};

    let idempotency_key = b"erase-text-replay";
    let receipt = receipt(idempotency_key);
    let erase = Cut { basis: receipt.basis, system_time: receipt.system_time };
    let before = Cut { basis: Basis::new(receipt.basis.database_id(), 2), system_time: Timestamp(20) };
    let mut meta = DbHead::genesis(receipt.basis.database_id()).advance(before)?.admit_schemas(
        SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID),
        &rtdb_fold_persisted::catalog::roots::host_inventory(),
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
    let catalog = head.catalog().with_table_catalog(Arc::new(head.snapshot().table_catalog().clone()));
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
        fingerprint: [9; 32], receipt, metadata, effects, receipt_namespace: None, admitted_at: Timestamp(30),
        commit_ts: Timestamp(30), request: Some(request(idempotency_key)), adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false,
        foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    });
    let decoded = TransactionRecord::from_entry(&record.entry(&sections)?)?.unwrap();
    assert!(replay.index_reads(&decoded).is_empty());
    replay.apply(3, decoded)?;
    let corrected = replay.head().meta.text_epochs(&key, &place).unwrap();
    for version in [Version(2), Version(3)] {
        let (_, stats) = corrected.statistics(version, &[]).unwrap();
        assert_eq!((stats.documents, stats.length), (9, 9));
    }
    Ok(())
}

/// A scoped hold release is shipped to every shard without gating a shard grant (SHARD-v1 V6).
#[test]
fn a_hold_release_gates_no_grant_and_is_folded_on_shards() -> Result<()> {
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
            fingerprint: [9; 32], receipt: receipt(b"key"), metadata, effects: Vec::new(), receipt_namespace: None, admitted_at: Timestamp(30),
            commit_ts: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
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
    assert!(release.folds_globally());
    let retention = entry_of(release)?;
    {
        use rtdb_fold_persisted::{history::ScopedHoldEdit, sections::TxBatch};
        use rtdb_value::schema::Schema;
        let [hold, batch] = retention.sections.sections() else { panic!("expected a hold edit and a batch") };
        assert_eq!((hold.family(), hold.schema()), (ScopedHoldEdit::NAME, ScopedHoldEdit::ID));
        assert_eq!((batch.family(), batch.schema()), (TxBatch::NAME, TxBatch::ID));
    }
    assert!(!crate::log_entry::gates_shard_grants(&retention, &rtdb_format::log_record::AlignedRecordFacts)?, "a hold release gates no grant");
    assert!(crate::log_entry::folds_on_shards(&retention)?, "a shard's replay folds it, so home ships it");

    let empty = entry_of(Metadata::default())?;
    assert!(!crate::log_entry::gates_shard_grants(&empty, &rtdb_format::log_record::AlignedRecordFacts)?);
    assert!(!crate::log_entry::folds_on_shards(&empty)?, "a transaction with no global effect ships nothing");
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
        Effect::Delete { table: typed.clone(), id: id(b"sql"), valid: open },
        Effect::DeletePlaced { table: typed.clone(), id: id(b"placed"), iid: rtdb_value::id::Iid::default(), valid: Interval::new(Timestamp(50), Timestamp::MAX)? },
        Effect::Erase { table: typed.clone(), id: id(b"erased") },
        Effect::EraseIid { table: typed.clone(), id: id(b"erased-placed"), iid: rtdb_value::id::Iid::default() },
        Effect::EraseVersions { table: typed.clone(), id: id(b"visible"), iid: rtdb_value::id::Iid::default(), versions: Vec::<EraseMark>::new(), ends_visible: true, kept_counts: Default::default() },
        Effect::EraseVersions { table: typed.clone(), id: id(b"history"), iid: rtdb_value::id::Iid::default(), versions: Vec::new(), ends_visible: false, kept_counts: Default::default() },
        Effect::Delete { table: typed.clone(), id: id(b"bounded"), valid: Interval::new(now, Timestamp(200))? },
        Effect::Delete { table: typed.clone(), id: id(b"future"), valid: Interval::new(Timestamp(150), Timestamp::MAX)? },
        Effect::Delete { table: plain.clone(), id: id(b"sql"), valid: open },
    ];
    let removals = super::db_writer::row_removals(cut, &Metadata::default(), &effects);
    let row = |key: &[u8]| RowAddress { table: typed.clone(), row_key: key.to_vec() };
    assert_eq!(removals.rows, [row(b"sql"), row(b"placed"), row(b"erased"), row(b"erased-placed"), row(b"visible"), row(b"bounded")].into());
    assert!(removals.tables.is_empty());

    let mut metadata = Metadata::default();
    metadata.define(typed.clone(), BranchTable { dropped: true, generation: 3, ..BranchTable::default() });
    metadata.define(TableRef::new("app", "recreated"), BranchTable { generation: 7, ..BranchTable::default() });
    metadata.define(TableRef::new("app", "evolved"), BranchTable { generation: 3, ..BranchTable::default() });
    metadata.define(plain.clone(), BranchTable { dropped: true, generation: 7, ..BranchTable::default() });
    let removals = super::db_writer::row_removals(cut, &metadata, &[]);
    assert_eq!(removals.tables, [typed, TableRef::new("app", "recreated")].into(), "a drop, and a drop the record redefines after");
    Ok(())
}

/// SHARD-v2 R38, R45: the owners' evidence of a placed database rides on the request without touching its canonical bytes, and an
/// answer that did not open is not evidence a shard collects parts for (unrun; fixture guessed from `request_value`).
#[test]
fn owner_evidence_is_request_local_and_an_unopened_answer_is_not_collected() {
    struct NoPartials;
    impl OwnerKept for NoPartials {
        fn places(&self, _: &rtdb_index::section::SectionKey, _: (Timestamp, u64)) -> Vec<Vec<u8>> { Vec::new() }
        fn timeline(&self, _: &rtdb_index::section::SectionKey, _: &[u8], _: (Timestamp, u64)) -> Result<Vec<(Timestamp, u64)>> { Ok(Vec::new()) }
        fn grouped(
            &self, _: &rtdb_index::section::SectionKey, _: &[u8], _: &[u8], _: rtdb_value::coord::TimedCut, _: Timestamp, width: usize,
        ) -> Result<rtdb_index::section::WideSummary> { Ok(rtdb_index::section::WideSummary::zero(width)) }
        fn answer_owners(
            &self, _: &rtdb_value::id::TableRef, _: &BTreeSet<Vec<u8>>,
        ) -> Result<Option<Vec<AnswerOwner>>> { Ok(None) }
    }
    let plain = request_value(vec![7; 16]);
    let mut judged = plain.clone()
        .with_owner_judgment(vec![1], OwnerJudgment::Invalid)
        .with_owner_kept(OwnerKeptPartials(std::sync::Arc::new(NoPartials)));
    assert_eq!(judged.canonical_request().unwrap(), plain.canonical_request().unwrap(), "owner evidence is excluded from the canonical bytes");
    let invalid = Anomaly::from_code(
        rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness).code(), "an answer that does not open",
    );
    let sealed = vec![9];
    let recipe = vec![10];
    let digest = rtdb_typed::recorded_answer::recipe_digest(&recipe);
    judged.adapter.as_mut().unwrap().answers.insert((sealed.clone(), digest), Err(invalid));
    assert!(judged.opened_answer(&sealed, &recipe).is_none(), "only an answer that opened is collected");
    assert!(judged.adapter.as_ref().unwrap().owner_kept.is_some());
}

/// SHARD-v2 R44: a kept event is authenticated against the sealed record that ends it and the applying head before anything
/// settles: one naming another cut, owner, row, place, version, generation or database, or whose expiry evidence shows the row
/// expired at the cut, is refused `rtdb.shard/kept-event-forged`. GUESSED fixture (unrun): an unplaced table lies at `Home`,
/// whose owner is home (shard 0).
#[test]
fn a_kept_event_naming_another_cut_owner_row_or_an_expired_row_is_refused_before_it_settles() {
    use super::db_writer::{ErasedRow, KeptCount, authenticate_kept_event};
    use rtdb_index::kept_total::KeptEvent;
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
        row: [6; 16], version: (20, 0, 1), deadline: Some(90),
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
        KeptEvent { row: [7; 16], ..event.clone() },
        KeptEvent { version: (20, 0, 2), ..event.clone() },
        KeptEvent { deadline: Some(50), ..event.clone() },
    ];
    for forged in forged {
        let refused = authenticate_kept_event(&head, &meta, cut, &erased, &count, &forged).unwrap_err();
        assert_eq!(refused.code, crate::errors::KEPT_EVENT_FORGED, "{forged:?}");
    }
}

/// SHARD-v2 R45: a writer that does not clear the whole constraint domain of a table every branch of its request writes is
/// refused `ConstraintAboveWriter` from the definitions alone, before any hold, and so is one that puts a row into a grouped bound
/// fixed on a label above it (a domain the request's own cells determine); an unrestricted writer, a row outside the group, and a
/// delete (whose stored cells only the decision reads), are not. The R40 turn and the R45 claims ride outside the
/// canonical bytes. (Unrun; fixture guessed from `request_value`, whose both branches write `public.docs`.)
#[test]
fn an_uncleared_constraint_domain_is_refused_from_the_definitions_alone() {
    use rtdb_fold_persisted::meta::{BranchTable, GroupedCount};
    use rtdb_value::labels::{DecisionVisibility, LabelScope, ReaderScope, Visibility};
    let docs = TableRef::new("public", "docs");
    let meta_with = |equals: std::collections::BTreeMap<String, Vec<u8>>| {
        let rule = GroupedCount { column: "g".into(), prefix_bytes: None, equals, valid_at: None, n: 1 };
        let definition = BranchTable {
            grouped_constraints: [("one".to_owned(), rule)].into(), visibility: Some(Visibility { column: "label".into() }),
            ..BranchTable::default()
        };
        let cut = rtdb_value::coord::TimedCut { basis: Basis::new([7; 16], 1), system_time: Timestamp(1) };
        DbHead::genesis([7; 16]).advance(cut).unwrap().define(docs.clone(), definition, Timestamp::MIN).unwrap()
    };
    let low = ReaderScope::scoped(LabelScope { read: [b"low".to_vec()].into(), write: [b"low".to_vec()].into() }).for_decision();
    let request = request_value(vec![7; 16]);
    let whole = meta_with(Default::default());
    let refused = request.require_constraint_domains(&whole, Some(&low)).unwrap_err();
    assert_eq!(refused.code, crate::errors::CONSTRAINT_ABOVE_WRITER);
    assert!(request.require_constraint_domains(&whole, Some(&DecisionVisibility::unrestricted())).is_ok());
    let fixed = meta_with([("label".to_owned(), b"low".to_vec())].into());
    assert!(request.require_constraint_domains(&fixed, Some(&low)).is_ok(), "a narrower domain is the decision's to prove");
    let putting = |label: &[u8]| {
        let mut request = request_value(vec![7; 16]);
        request.otherwise = Effects::default();
        request.then.rows = vec![RowEffect::Put { table: docs.clone(), rows: vec![Row {
            id: EntityId::String("a".into()), valid: None,
            cells: StructFields::from([("label".to_owned(), Cell::Value(Value::Binary(label.to_vec())))]),
        }], if_absent: false }];
        request
    };
    let high_rule = meta_with([("label".to_owned(), b"high".to_vec())].into());
    assert_eq!(putting(b"high").require_constraint_domains(&high_rule, Some(&low)).unwrap_err().code, crate::errors::CONSTRAINT_ABOVE_WRITER,
        "a row the plan puts into a group fixed on a label above the writer is refused before any hold");
    assert!(putting(b"other").require_constraint_domains(&high_rule, Some(&low)).is_ok(), "a row that is not in the group moves nothing");
    let low_rule = meta_with([("label".to_owned(), b"low".to_vec())].into());
    assert!(putting(b"low").require_constraint_domains(&low_rule, Some(&low)).is_ok(), "a domain the writer dominates is cleared");
    let turned = request.clone()
        .with_turn(rtdb_typed::reservation::Turn { attempt: None })
        .with_unique_claims(UniqueClaims::new(rtdb_value::coord::Version(3)));
    assert_eq!(turned.canonical_request().unwrap(), request.canonical_request().unwrap(), "the turn and the claims are request-local");
    assert!(turned.turn().is_some() && turned.unique_claims().is_some());
}

/// SHARD-v2 R61 (unrun; fixture guessed): a share and an adopted copy keep the addresses of the events whose cell the holder owns,
/// each with the writer receipt the coordinator signed over the whole decision, never a re-derived one; an owner of none of the
/// cells carries none.
#[test]
fn retaining_places_carries_the_decisions_original_writer_receipts_to_each_owner() -> Result<()> {
    use rtdb_fold_persisted::sections::{RowAddress, RowAddresses};
    use rtdb_value::cell::Cell;

    struct Cells(Cell);
    impl Owns for Cells {
        fn cell(&self, cell: RowCell) -> bool { cell == self.0 }
        fn copy(&self, _: Place) -> bool { false }
        fn partial_place(&self, _: Place) -> bool { false }
        fn shard_local(&self, _: rtdb_format::log_record::shard::ShardId) -> bool { false }
    }
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let address = |cell| RowAddress { table: TableRef::new("public", "docs"), cell, owner: 1, governed: false };
    let whole = RowAddresses::from_writer([1; 16], rtdb_value::coord::Version(3), vec![
        (address(Cell::At(1)), [1; 32]), (address(Cell::At(2)), [2; 32]), (address(Cell::At(1)), [3; 32]),
    ])?;
    let mut appended = MetadataSections::default();
    appended.row_addresses = Some(whole);
    let tx = ResolvedTransact {
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects: Vec::new(), receipt_namespace: None,
        admitted_at: Timestamp(30), commit_ts: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false,
        foreign_deadlines: Default::default(), kept_owner: None,
        appended: Some(appended),
    };
    let share = tx.retaining_places(&head, &Cells(Cell::At(1)))?;
    let kept: Vec<_> = share.row_addresses().expect("an owner of two of the events keeps their addresses").positioned_rows().unwrap()
        .map(|(row, receipt)| (row.cell, receipt)).collect();
    assert_eq!(kept, vec![(Cell::At(1), [1; 32]), (Cell::At(1), [3; 32])], "the coordinator's receipts, in the coordinator's order");
    assert!(tx.retaining_places(&head, &Cells(Cell::At(9)))?.row_addresses().is_none(), "an owner of none of them carries none");
    // An adopted copy retains the share again and keeps what the first retained.
    assert_eq!(share.retaining_places(&head, &Cells(Cell::At(1)))?.row_addresses(), share.row_addresses());
    Ok(())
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
    use rtdb_format::log_record::{shard::{CopyKind, HolderSlots, ShardRecord, ShareKind, XactOutcome}};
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
    let retry_key = vec![5; 16];
    let request = GuardedWrite::adapter(principal, Submit {
        database_id: log.bytes(), retry_key: retry_key.clone(), guards: Vec::new(),
        ops: vec![Mutation::Delete { table: table.clone(), place: b"home".to_vec(), id: b"a".to_vec() }],
        alternative: None, within: None,
    }).with_custody_edep(Some(next.clone()))?;
    let submission = request.adapter.as_ref().unwrap();
    let fingerprint = crate::adapter::ordered_fingerprint(submission, &submission.submit).unwrap();
    let write = Write::Delete { table, key: row_key(b"home", b"a"), valid: DeleteValidTime::All };
    let frame = proto::SubmitFrame {
        database_id: Some(log.bytes().to_vec()), predecessor_position: Some(2), predecessor_time: Some(20),
        position: Some(3), time: Some(30), observed: Some(30), principal: Some(principal.to_vec()),
        retry_key: Some(retry_key), fingerprint: Some(fingerprint.to_vec()),
        outcome: Some(proto::submit_frame::Outcome::Writes(proto::submit_frame::Writes {
            branch: Some(typed::branch(Branch::Primary)), writes: vec![typed::write(&write)], ..Default::default()
        })),
        ..Default::default()
    }.encode_to_vec();
    let effects = vec![Effect::Delete { table: TableRef::new("app", "notes"), id: EntityId::String("a".into()), valid: Interval::ALL }];
    let mut metadata = Metadata::default();
    metadata.set_custody_edep(Some(next), &effects);
    let tx = TransactionRecord::Tx(ResolvedTransact {
        fingerprint, receipt: Receipt { basis: Basis::new([1; 16], 3), ..receipt(&request.key) },
        metadata, receipt_namespace: Some(principal), effects,
        admitted_at: Timestamp(30), commit_ts: Timestamp(30), request: Some(request.canonical_request()?),
        adapter_frame: Some(frame), escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    });
    let holder = ShardId(1);
    let slots = HolderSlots { held_at: Version(2), terminal_at: Version(5) };
    let coordinator = tx.to_share(ShardId::HOME, ShareKind::Coordinator)?;
    let participant = tx.to_share(holder, ShareKind::Holder(slots))?;
    assert_eq!(
        TransactionRecord::from_share(participant.as_ref())?.to_share(holder, ShareKind::Holder(slots))?,
        participant,
    );
    let decision = ShardRecord::Xact {
        v: 3, transaction: [2; 32], coordinator: ShardId::HOME, outcome: XactOutcome::Commit,
        writes: vec![coordinator, participant.clone()], scoped: None,
    };
    let terminal = ShardRecord::Copy {
        v: 3, kind: CopyKind::Xact { share: participant.payload, sections: participant.sections },
    };
    let held = ShardRecord::Held {
        v: 3, coordinator: ShardId::HOME, coordinator_epoch: 1, transaction: [2; 32],
        terminal_at: slots.terminal_at.0, terminal_time: Timestamp(50), hold: None,
    };
    assert!(held.share_of().is_none());

    let at = |version| TimedCut { basis: Cut::new([1; 16], version), system_time: Timestamp(10 * version as i64) };
    let base = head.meta.advance(at(1))?.with_custody_edep(&CustodyEdep(first.clone()))?;
    let expected = first.max(next);
    for (owner, record) in [(ShardId::HOME, decision), (holder, terminal)] {
        let (version, share) = record.share_of().unwrap();
        assert_eq!(version, 3);
        assert!(share.sections.iter().any(|entry| entry.family() == CustodyEdep::NAME));
        let TransactionRecord::Tx(resolved) = crate::log_entry::share_for(share, &head, owner)?;
        let installed = resolved.metadata().fold(&base.advance(at(version))?, Timestamp::MIN, &head.snapshot().addresses(), owner)?;
        assert_eq!(installed.index().edep_at(Version(2)), Some(first));
        assert_eq!(installed.index().edep_at(Version(version)), Some(expected));
    }
    Ok(())
}

#[tokio::test]
async fn an_ordered_fence_end_refunds_and_replays_its_exact_predecessor() -> Result<()> {
    use std::num::NonZeroU64;
    use rtdb_fold_persisted::{head::HeadState, history::DbHead, persisted::{ReadSet, prefetch, read_admission}};
    use rtdb_typed::{bound, escrow, fence::{FenceClaim, FenceId, FenceIssuer, FenceKey, FenceLineage, FenceNamespace, FenceRegister, FenceValue, FenceWrite}};
    use rtdb_value::{coord::{DatabaseId, LogId, TimedCut}, time::Interval};

    let database = DatabaseId([7; 16]);
    let principal = [8; 32];
    let namespace = FenceNamespace::of_principal(principal);
    let lineage = FenceLineage::first(database);
    let key = FenceKey { lineage, slot: 1 };
    let fence = FenceId { namespace, key };
    let claim = FenceClaim { fence, value: NonZeroU64::MIN };
    let issuer = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
    let mut floors = FenceRegister::default();
    floors.mark_enrolled(namespace, database, issuer).unwrap();
    floors.raise(fence, FenceValue::At(claim.value), Version(1));
    floors.clear_claim_enrollments();
    let meta = DbHead::genesis(database.0).with_fence_floors(floors);
    let incarnation = meta.fence_incarnation();
    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), meta, &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, memory);
    let group = rtdb_typed::submit::BoundGroup { table: rtdb_typed::model::TableName::new("app", "jobs").unwrap(),
        index: "count".into(), scope: Vec::new() };
    let bound = group.bound_key();
    let account = escrow::AccountId { issuer: principal, account: [3; 32] };
    let block = escrow::BlockKey { bound: bound.canonical_bytes(), declaration_generation: NonZeroU64::MIN,
        account, owner: escrow::fence_owner(claim, incarnation) };
    let mut parent = rtdb_budget::escrow::bound::BoundRow::new(10);
    parent.issue_external(block.clone(), [4; 32], 10).unwrap();
    parent.redeem_external(&block, [4; 32], [5; 32], 3, 10, escrow::ReservationEffect::Standalone).unwrap();
    parent.mode = rtdb_budget::escrow::bound::Mode::Exact;
    parent.set_max(7);
    assert_eq!((parent.free, parent.debt), (0, 3));
    let seed_time = Timestamp(10);
    let put = |table: rtdb_typed::model::TableDef, row: rtdb_typed::model::Row| -> Result<_> {
        let mut cells = crate::typed::cells::cells(&row)?;
        cells.insert("_id".into(), Value::Binary(row.key()));
        cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(Basis::new(database.0, 1).to_bytes().to_vec()));
        Ok(Effect::Put { table: table.table.table_ref(), valid: Interval::new(seed_time, Timestamp::MAX)?, cells })
    };
    let seed_key = [6; 16];
    let seed = ResolvedTransact {
        receipt: Receipt { key: seed_key.to_vec(), basis: Basis::new(database.0, 1), system_time: seed_time,
            outcome: Outcome::Then, replayed: false, erasure: None, adapter: None, reservation_guard: None,
            extension: None, cancelled_deadlines: Vec::new(), not_after: None },
        request: Some(request(&seed_key)), fingerprint: [2; 32], metadata: Metadata::default(),
        effects: vec![put(bound::bounds_table(), bound::parent_row(&bound, &parent))?,
            put(bound::fence_blocks_table(), bound::fence_block_row(&block, &bound))?],
        receipt_namespace: None, admitted_at: seed_time, commit_ts: seed_time, adapter_frame: None, escrow_issuer: None,
        receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    state.apply_prefetched(&buffers, 1, TransactionRecord::Tx(seed)).await?;

    let mut operator_state = state.clone();
    let mut submit = rtdb_typed::submit::Submit {
        database_id: LogId::of(database).bytes(), retry_key: vec![9; 16], guards: Vec::new(),
        ops: vec![rtdb_typed::submit::Mutation::Fence(FenceWrite::Raise { key, value: FenceValue::Sealed, issued_under: None })],
        alternative: None, within: None,
    };
    let request = GuardedWrite::adapter(principal, submit.clone());
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    let predecessor = state.cut();
    let mut reads = ReadSet::empty(predecessor);
    let mut budget = read_admission(4 << 20)?;
    let append = loop {
        match state.resolve(&request, &reads, 2, Timestamp(20), &[], &claims)? {
            Resolved::NeedReads(keys) => reads.merge(prefetch(state.head(), &buffers, &keys, predecessor, &mut budget).await?)?,
            Resolved::Decided(append, _) => break append,
            _ => panic!("the fence end orders its refund"),
        }
    };
    let record = append.into_record();
    let TransactionRecord::Tx(tx) = &record;
    let frame = crate::adapter::SubmitFrame::decode(tx.adapter_frame().unwrap())?;
    let rtdb_typed::judge::BatchOutcome::Writes { writes, .. } = frame.outcome() else { panic!("fence refund writes") };
    let mut expected = parent;
    assert_eq!(expected.end_external_blocks([&block]), Ok(7));
    assert_eq!((expected.free, expected.debt), (4, 0));
    assert_eq!(expected.mode, rtdb_budget::escrow::bound::Mode::Lending);
    assert_eq!(writes.as_slice(), [
        rtdb_typed::submit::Write::Put { table: bound::bounds_table().table, row: bound::parent_row(&bound, &expected) },
        rtdb_typed::submit::Write::Delete { table: bound::fence_blocks_table().table, key: bound::fence_block_key(&block),
            valid: rtdb_typed::submit::DeleteValidTime::FromCommit },
    ]);
    let receipt = state.apply_prefetched(&buffers, 2, record).await?.unwrap();
    let cut = TimedCut { basis: receipt.basis, system_time: receipt.system_time };
    let recovery = escrow::ChargeRecovery { bound: group, account, declaration_generation: NonZeroU64::MIN,
        charge: escrow::ChargeRef { reservation: [5; 32], original_claim: claim, original_incarnation: incarnation },
        fence_end: cut, possible_since: seed_time };
    assert_eq!(recover_charge(state.head(), &buffers, &recovery, ADAPTER_RECEIPT_RETENTION).await?,
        Ok(escrow::RecoveredCharge::Present { units: 3, state: escrow::ChargeState::Held }));
    assert_eq!(state.head().meta.fence_floors().get(fence).unwrap().value, FenceValue::Sealed);
    let retry_reads = prefetch(state.head(), &buffers, &state.read_keys(&request, None), cut, &mut budget).await?;
    let Resolved::Answered(replayed) = state.resolve(&request, &retry_reads, 3, Timestamp(30), &[], &claims)?
        else { panic!("a retained fence end answers before a fresh decision") };
    assert!(replayed.replayed);
    assert_eq!(replayed.basis, receipt.basis);

    submit.ops = vec![escrow::OperatorAction::Seal(namespace).mutation()];
    let terminal = rtdb_value::principal_revocation::TerminalPrincipalRevocation::new(
        "cell".into(), principal, uuid::Uuid::from_u128(42),
    )?;
    let mut observed = rtdb_value::principal_revocation::PrincipalRevocations::empty("cell".into());
    observed.observe(terminal.clone())?;
    let visibility = DecisionVisibility::unrestricted().with_bound_authority(rtdb_value::labels::BoundAuthority::EscrowOperator);
    let operator = GuardedWrite::adapter_admitted(escrow::OPERATOR_PRINCIPAL, submit, visibility)
        .with_observed_revocations(Arc::new(observed))?;
    let append = loop {
        match operator_state.resolve(&operator, &reads, 2, Timestamp(20), &[], &claims)? {
            Resolved::NeedReads(keys) => reads.merge(prefetch(operator_state.head(), &buffers, &keys, predecessor, &mut budget).await?)?,
            Resolved::Decided(append, _) => break append,
            _ => panic!("the terminal namespace seal orders its refund"),
        }
    };
    let operator_record = append.into_record();
    let TransactionRecord::Tx(tx) = &operator_record;
    assert_eq!(tx.metadata.operator_revocations().unwrap().rows(), [terminal]);
    let frame = crate::adapter::SubmitFrame::decode(tx.adapter_frame().unwrap())?;
    let rtdb_typed::judge::BatchOutcome::Writes { writes: sealed, .. } = frame.outcome() else { panic!("operator refund writes") };
    assert_eq!(sealed, writes);
    operator_state.apply_prefetched(&buffers, 2, operator_record).await?;
    assert_eq!(operator_state.head().meta.fence_floors().get(fence).unwrap().value, FenceValue::Sealed);
    Ok(())
}
