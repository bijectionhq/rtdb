use super::*;

#[test]
fn ordered_typed_erase_authors_and_replays_numeric_corrections_without_a_corpus_read() -> Result<()> {
    let place = b"here".to_vec();
    let id = EntityId::Binary(rtdb_storage_encoding::row_key::row_key(&place, b"gone"));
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
    let class = rtdb_storage_encoding::id::PlacementClass::PartitionBy { column: "region".into() };
    let cells = StructFields::from([("region".into(), Value::Utf8("west".into()))]);
    let place = rtdb_fold_persisted::live::sql_place_key(&table, &class, &id, Some(&cells))?;
    ordered_erase_replay(table, place, id, Some((class, cells)))
}

#[test]
fn an_ordered_erase_replays_text_corrections_without_the_masked_versions() -> Result<()> {
    use rtdb_fold_persisted::sections::TextEraseCorrections;
    use rtdb_history::admission::SchemaAdmitted;
    use rtdb_index::section::SectionKey;
    use rtdb_text_epochs::epochs::{CorpusDelta, ErasePartition, PartitionDelta, PlaceEpochs, SampleSubtraction, StatisticsAxis};
    use rtdb_storage_encoding::{coord::Version, schema::Schema};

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
        rtdb_storage_encoding::coord::SpaceId([3; 32]), meta, &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    ).with_declared_placements(&BTreeMap::from([(table.clone(), rtdb_storage_encoding::id::PlacementClass::Home)]))?;
    let catalog = head.catalog().with_table_catalog(Arc::new(head.snapshot().table_catalog().clone())).unwrap();
    let head = head.with_catalog(Arc::new(catalog));
    let mut replay = TransactState::new(head.clone(), budget);
    let id = EntityId::Binary(rtdb_storage_encoding::row_key::row_key(&place, b"gone"));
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
        receipt_units: Default::default(), ended_labels: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt, metadata, effects, receipt_namespace: None, admitted_at: Timestamp(30),
        census_moment: Timestamp(30), request: Some(request(idempotency_key)), adapter_frame: None,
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
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let entry_of = |metadata: Metadata| -> Result<crate::record_codec::Entry<rtdb_format_keys::log_record::ContinuingRecord>> {
        let sections = metadata.sections(Timestamp(0), &head.snapshot().addresses())?;
        let tx = ResolvedTransact {
            receipt_units: Default::default(), ended_labels: Default::default(), dated_units: Vec::new(),
            fingerprint: [9; 32], receipt: receipt(b"key"), metadata, effects: Vec::new(), receipt_namespace: None, admitted_at: Timestamp(30),
            census_moment: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, opened: Default::default(), appended: None,
        };
        Ok(crate::record_codec::Entry {
            epoch: rtdb_storage_encoding::coord::WriterEpoch(1), record: rtdb_format_keys::log_record::ContinuingRecord::Beacon, fork: None,
            sections: TransactionRecord::Tx(tx).entry(&sections)?, witnessed: Vec::new(),
            coordinates: rtdb_frame_evidence::frame_header::FrameCoordinates::default(),
        })
    };

    use rtdb_tx_contract::proto;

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
        use rtdb_storage_encoding::schema::Schema;
        let [hold, batch] = retention.sections.sections() else { panic!("expected a hold edit and a batch") };
        assert_eq!((hold.family(), hold.schema()), (ScopedHoldEdit::NAME, ScopedHoldEdit::ID));
        assert_eq!((batch.family(), batch.schema()), (TxBatch::NAME, TxBatch::ID));
    }

    Ok(())
}

/// SHARD-v2 R44: a kept event is authenticated against the sealed record that ends it and the applying head before anything
/// settles: one naming another cut, owner, row, place, version, generation or database, or whose expiry evidence shows the row
/// expired at the cut, is refused `rtdb.shard/kept-event-forged`. GUESSED fixture (unrun): an unplaced table lies at `Home`,
/// whose owner is home (shard 0).
#[test]
fn a_kept_event_naming_another_cut_owner_row_or_an_expired_row_is_refused_before_it_settles() {
    use super::super::db_writer::{ErasedRow, authenticate_kept_event};
    use crate::record_effect::KeptCount;
    use rtdb_index::{kept_total::KeptEvent, projection::VersionId};
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let table = TableRef::new("app", "items");
    let meta = head.meta.define(table.clone(), rtdb_fold_persisted::meta::BranchTable::default(), Timestamp::MIN).unwrap();
    let generation = meta.table(&table).unwrap().generation;
    let cut = rtdb_storage_encoding::coord::TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 4), system_time: Timestamp(50) };
    let versions = vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(20), version: 0, ordinal: 1 }];
    let erased = ErasedRow { table: &table, place: b"eu", iid: rtdb_storage_encoding::id::Iid([6; 16]), versions: &versions };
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
    let turned = request.clone().with_turn(rtdb_tx_contract::reservation::Turn { attempt: None });
    assert!(turned.turn().is_some());
    assert_eq!(turned.canonical_request().unwrap(), request.canonical_request().unwrap());
}

#[test]
fn a_disabled_reservation_authority_refuses_with_a_definite_typed_kind() {
    use rtdb_tx_contract::reservation::ticket::Refusal;
    use rtdb_value::error::{Kind, OutcomeEffect, Retry};

    let refused = reservation_refused(Refusal::Disabled);
    assert_eq!(refused.code, rtdb_tx_contract::errors::RESERVATION_DISABLED);
    assert_eq!(refused.code.detail, Some(public::RESERVATION_DISABLED));
    assert_eq!(refused.effect(), OutcomeEffect::NotApplied);
    assert_eq!(refused.kind.retry(), Retry::Never);
}

/// SHARD-v2 R60 §3: a restore's and a succession's reservation refusals are of the `CutUndone` kind under their own codes, and
/// carry the context the adapter's typed `Undone` refusal names: the restore's marker and cut, or the successor and its cut.
/// (Unrun.)
#[test]
fn a_restored_or_succeeded_reservation_refusal_names_its_marker_or_successor() {
    use rtdb_tx_contract::reservation::ticket::{Refusal, RestoreFence, Succession};
    use rtdb_value::error::{ConflictKind, Kind};

    let fence = RestoreFence { through: 9, marker: 40, cap: 30, cap_time: Some(300) };
    let restored = reservation_refused(Refusal::Restored { database: [1; 16], fence });
    assert_eq!(restored.code, rtdb_tx_contract::errors::RESERVATION_RESTORED);
    assert!(restored.is(&Kind::Conflict(ConflictKind::CutUndone)));
    assert_eq!(restored.context.get("restored-marker").and_then(|marker| marker.as_u64()), Some(40));
    assert_eq!(restored.context.get("cap-position").and_then(|cap| cap.as_u64()), Some(30));
    assert_eq!(restored.context.get("cap-time").and_then(|time| time.as_i64()), Some(300));

    let succeeded = reservation_refused(Refusal::Succeeded(Succession { predecessor: [1; 16], successor: [2; 16], cut: 7, cut_time: Some(70) }));
    assert_eq!(succeeded.code, rtdb_tx_contract::errors::RESERVATION_SUCCEEDED);
    assert!(succeeded.is(&Kind::Conflict(ConflictKind::CutUndone)));
    assert_eq!(succeeded.context.get("database").and_then(|database| database.as_str()), Some("02".repeat(16).as_str()), "it names the successor");
    assert_eq!(succeeded.context.get("cap-position").and_then(|cut| cut.as_u64()), Some(7), "and the cut");
    assert_eq!(succeeded.context.get("predecessor").and_then(|database| database.as_str()), Some("01".repeat(16).as_str()));
}

#[test]
fn the_expected_incarnation_binds_the_retry_and_the_publication_part() {
    use rtdb_storage_encoding::coord::{DatabaseId, Version};
    use crate::publication::{Part, publish_intent};

    let empty = Part::new(Vec::new(), Vec::new()).unwrap();
    let expected = Some(rtdb_submit::submit::DatabaseIncarnation {
        database: DatabaseId([6; 16]), marker: Version(10),
    });
    let claimed = empty.clone().with_expected_incarnation(expected).unwrap();
    assert_eq!(Part::decode(&claimed.encode()).unwrap().expected_incarnation(), expected);
    let request = request_value(vec![4; 16]).with_expected_incarnation(expected).unwrap();
    let decoded: GuardedWrite = request.canonical_request().unwrap().decode().unwrap();
    let adapter = decoded.adapter.as_ref().unwrap();
    assert_eq!(adapter.expected_incarnation, expected);
    let fingerprint = |value| crate::adapter::submit_fingerprint(&adapter.submit, value).unwrap();
    assert_ne!(fingerprint(expected), fingerprint(None));
    assert_ne!(publish_intent([1; 32], Some(&empty), None), publish_intent([1; 32], Some(&claimed), None));
}
