use super::*;

#[test]
fn transaction_entries_use_one_schema_and_refuse_a_retired_descriptor() -> Result<()> {
    use rtdb_fold_persisted::sections::TxBatch;
    use rtdb_history::Entry;
    use rtdb_storage_encoding::schema::{Framed, Schema, SchemaId};

    // The TxBatch descriptor immediately preceding the joint P9 and P11 cutover.
    let retired = SchemaId(hex_bytes("cbaad68599c979eca83d87810b36a3e6d9212cba88d06d5bc51e111a42cb7264").try_into().unwrap());
    let put = Effect::Delete { table: TableRef::new("app", "rows"), id: EntityId::Integer(1), valid: Interval::ALL, units: Default::default() };
    for effects in [vec![], vec![put]] {
        let tx = ResolvedTransact {
            receipt_units: Default::default(), ended_labels: Default::default(), dated_units: Vec::new(),
            fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), receipt_namespace: None,
            effects: effects.clone(), admitted_at: Timestamp(30), census_moment: Timestamp(30),
            request: Some(request(b"key")), adapter_frame: None,
            opened: Default::default(), appended: None,
        };
        let record = TransactionRecord::Tx(tx);
        let plain = Entry::single(&TxBatch { record: crate::family::decode(&record.encode()?)?, objects: Vec::new() })?;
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
    use {rtdb_history::Entry, rtdb_frame_evidence::frame_header::ContinuingTime};
    use rtdb_storage_encoding::{schema::Schema};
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
    let wrong_id = rtdb_storage_encoding::schema::SchemaId([0x42; 32]);
    let wrong = Entry::new(vec![rtdb_storage_encoding::schema::Framed::from_parts(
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
    use rtdb_format_keys::log_record::{ContinuingRecord as Record, reservation::{ReservationEvent, ReservationRecord}};
    use rtdb_history::Entry;

    let tx = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), receipt_namespace: None,
        effects: Vec::new(), admitted_at: Timestamp(30), census_moment: Timestamp(30),
        request: Some(request(b"key")), adapter_frame: None,
        opened: Default::default(), appended: None,
    };
    let payload = TransactionRecord::Tx(tx).encode()?.to_vec();
    let sections = Entry::single(&TxBatch { record: crate::family::decode(&payload)?, objects: Vec::new() })?;
    let record = Record::Reservation(ReservationRecord { sequence: 12, event: ReservationEvent::Ended });
    {
        use rtdb_storage_encoding::schema::Schema;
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
            rtdb_format_keys::errors::INVALID_LOG_ENVELOPE);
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
    use rtdb_storage_encoding::id::Place;
    let home = GuardedWrite {
        key: test_key(&[4; 16]), require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(), otherwise: Effects::default(),
        requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, anchor: Place::Home,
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
    let decoded: GuardedWrite = canonical.decode().unwrap();
    assert_eq!(decoded.anchor, anchored.anchor);
    assert_eq!(decoded.key, anchored.key);
    assert_eq!(bytes.decode::<(), ()>().unwrap().anchor, Place::Home);

    let truncated = &canonical.as_bytes()[..canonical.as_bytes().len() - bytes.as_bytes().len() - 1];
    assert!(GuardedWrite::decode_canonical_request(truncated).is_err());
}

#[test]
fn no_canonical_message_begins_with_the_anchor_tag_s_first_byte() {
    let request = request_value(vec![4; 16]);
    let message = crate::family::request::guarded_write(&request);
    assert_eq!(message.encode_to_vec()[0], 0x0a, "the key, field 1 as bytes, is encoded first");
    assert_eq!(ANCHOR_CANONICAL[0] & 7, 7, "the anchor tag's first byte names wire type 7, which no protobuf key takes");
    assert!(rtdb_tx_contract::proto::RequestKey::decode(ANCHOR_CANONICAL).is_err());
}

#[test]
fn a_canonical_request_decodes_to_the_request_it_encodes_and_has_one_encoding() {
    let request = request_value(vec![4; 16]);
    let canonical = request.canonical_request().unwrap();
    let decoded: GuardedWrite = canonical.decode().unwrap();
    assert_eq!(decoded.canonical_request().unwrap(), canonical);
    assert_eq!(decoded.require, vec![LINEARIZABLE.to_owned(), RELATIVE_VALID_TIME.to_owned()], "features ascending and distinct");
    let RowEffect::Put { rows, .. } = &decoded.then.rows[0] else { panic!("a put") };
    assert_eq!(rows[0].cells.keys().map(String::as_str).collect::<Vec<_>>(), ["_id", "a", "z"], "cells in name order");
    assert_eq!(decoded.adapter.as_ref().unwrap().submit, request.adapter.as_ref().unwrap().submit);
}

#[test]
fn a_counter_add_round_trips_only_with_its_authenticated_actor() -> Result<()> {
    use rtdb_storage_encoding::coord::{DatabaseId, LogId};

    let principal = [8; 32];
    let actor = rtdb_bounds::owner_counter::CounterActor::new([5; 32]);
    let counted = rtdb_submit::submit::Submit {
        ops: vec![rtdb_submit::submit::Mutation::AddOwnerCounter(rtdb_bounds::owner_counter::Add {
            key: rtdb_bounds::owner_counter::Key { window_end_micros: 10, scope: b"meter".to_vec() }, close_at_micros: 11, amount: 1,
        })],
        database_id: LogId::of(DatabaseId([7; 16])).bytes(), retry_key: test_key(&[9; 16]),
        guards: Vec::new(), within: None, blinding: None,
    };
    assert!(GuardedWrite::adapter(principal, counted.clone()).canonical_request().is_err(), "a counter never orders without its actor");
    let counted = GuardedWrite::adapter(principal, counted).with_counter_actor(Some(actor));
    let encoded = counted.canonical_request()?;
    let decoded = GuardedWrite::decode_canonical_request(encoded.as_bytes())?;
    assert_eq!(decoded.canonical_request()?, encoded, "a request restores the actor of its counter");
    Ok(())
}

#[test]
fn an_attempt_has_one_receipt_key_inline_and_staged_and_a_publication_binds_the_exact_manifest() {
    let adapter = request_value(vec![4; 16]).adapter.unwrap();
    let ordinary = GuardedWrite::adapter(adapter.principal, adapter.submit.clone());
    let make = |manifest| GuardedWrite::publication_admitted(
        adapter.principal, adapter.submit.clone(), manifest, None, DecisionScope::unrestricted(),
    );
    let first = make([1; 32]);
    let changed = make([2; 32]);
    assert_eq!(ordinary.key, first.key);
    assert_eq!(first.key, changed.key);
    for (write, manifest) in [(first, [1; 32]), (changed, [2; 32])] {
        let decoded: GuardedWrite = write.canonical_request().unwrap().decode().unwrap();
        assert_eq!(decoded.key, write.key);
        let submission = decoded.adapter.unwrap();
        assert_eq!(submission.publication_manifest, Some(manifest));
        assert_eq!(submission.publication_intent, Some(crate::publication::publish_intent(manifest, None, None)));
    }
    let fingerprint = |manifest| crate::adapter::submission_fingerprint(&adapter.submit, manifest, None).unwrap();
    assert_ne!(fingerprint(Some([1; 32])), fingerprint(Some([2; 32])));
    assert_ne!(fingerprint(Some([1; 32])), fingerprint(None));

    let empty_tail = crate::publication::Part::new(Vec::new(), Vec::new()).unwrap();
    let without_tail = crate::publication::publish_intent([1; 32], None, None);
    let with_tail = crate::publication::publish_intent([1; 32], Some(&empty_tail), None);
    assert_ne!(without_tail, with_tail);
    let fingerprint = |intent| crate::adapter::submission_fingerprint(&adapter.submit, Some([1; 32]), Some(intent)).unwrap();
    assert_ne!(fingerprint(without_tail), fingerprint(with_tail));
}

#[test]
fn publication_scope_is_request_local_and_the_retired_part_token_is_refused() {
    use rtdb_domain::scope::{ScopeFilter};

    let adapter = request_value(vec![4; 16]).adapter.unwrap();
    let part = crate::publication::Part::new(Vec::new(), Vec::new()).unwrap();
    let mut retired = part.encode();
    prost::encoding::bytes::encode(4, &vec![11; 32], &mut retired);
    assert_eq!(crate::publication::Part::decode(&retired), Err(crate::publication::PartError::InvalidEncoding));

    let request = |visibility| GuardedWrite::publication_admitted(adapter.principal, adapter.submit.clone(), [4; 32], Some(&part), visibility);
    let scoped = request(ScopeFilter::Denied.for_decision());
    let unrestricted = request(DecisionScope::unrestricted());
    let canonical = scoped.canonical_request().unwrap();
    assert_eq!(canonical, unrestricted.canonical_request().unwrap());
    let fingerprint = |request: &GuardedWrite| {
        let adapter = request.adapter.as_ref().unwrap();
        crate::adapter::ordered_fingerprint(adapter, &adapter.submit).unwrap()
    };
    assert_eq!(fingerprint(&scoped), fingerprint(&unrestricted));
    let reopened: GuardedWrite = canonical.decode().unwrap();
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
    message.then.as_mut().unwrap().rows[0].kind = Some(rtdb_tx_contract::proto::row_effect::Kind::Put(rtdb_tx_contract::proto::row_effect::Put {
        table: Some(crate::family::table_ref(&TableRef::new("public", "docs"))),
        rows: vec![rtdb_tx_contract::proto::RequestRow {
            id: Some(crate::family::entity_id(&EntityId::String("a".into()))),
            valid: Some(rtdb_tx_contract::proto::ValidTime {
                kind: Some(rtdb_tx_contract::proto::valid_time::Kind::FromCommit(rtdb_tx_contract::proto::Empty {})),
            }),
            cells: ["b", "a"].map(|name| rtdb_tx_contract::proto::RequestCell {
                name: Some(name.into()), kind: Some(rtdb_tx_contract::proto::request_cell::Kind::TxBasis(rtdb_tx_contract::proto::Empty {})),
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
    use rtdb_domain::claim::footprint::{ClaimFootprint, ClaimRegion};

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = MemoryBudget::new(1 << 20);
    let mut head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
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
        let visibility = DecisionScope::unrestricted();
        assert!(!decide::claim_unchanged(&view, &claim(1), Timestamp(10), &visibility, &decide::WrittenRows::default())?);
        assert!(decide::claim_unchanged(&view, &claim(2), Timestamp(10), &visibility, &decide::WrittenRows::default())?);
    }
    for (standing, holds) in [(true, true), (false, false)] {
        assert_eq!(decide::claim_unchanged(&view, &row_claim(covered, standing, 2), Timestamp(12), &DecisionScope::unrestricted(),
            &decide::WrittenRows::default())?, holds, "a version that ended before the claim begins to be valid at 12");
    }
    assert!(head.meta.table(&table).is_none());
    assert!(head.snapshot().contains_table(&table));
    let database_claim = |version| ClaimEvidence {
        basis: cut(version).basis, footprint: ClaimFootprint::default(), binding: Default::default(), live_at: None, valid_at: None,
    };
    let visibility = DecisionScope::unrestricted();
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
