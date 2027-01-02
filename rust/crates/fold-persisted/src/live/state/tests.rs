use super::*;
use arrow_array::RecordBatch;

#[test]
fn batch_times_share_storage_but_keep_their_own_transaction_times() -> Result<()> {
    use rtdb_fold_core::temporal::time_map::{batches_columns, batches_table};

    let memory = MemoryBudget::new(4 << 20);
    let times = LiveTable::new(batches_table(), TrieConfig::default());
    let first = LiveBatch { t: Timestamp(10), labels: vec![b"red".to_vec()] };
    let second = LiveBatch { t: Timestamp(20), labels: Vec::new() };
    let group = [(1, &first), (3, &second)];
    let built = times.append_batch_times(&group, &memory)?;
    assert_eq!(built.batches().count(), 1);
    assert_eq!(built.header(0)?.system_from, first.t);
    assert_eq!(built.header(1)?.system_from, second.t);
    assert!(times.append_batch_times(&[(1, &second), (3, &first)], &memory).is_err());
    assert!(built.append_batch_times(&[(4, &first)], &memory).is_err());

    let ordinary = LiveTable::new(TableRef::new("public", "t"), TrieConfig::default());
    assert!(ordinary.append_batch_times(&group, &memory).is_err());
    let write = TableWrite::new(batches_columns(), built.latest_batch().cloned());
    assert!(times.append(&write, second.t).is_err(), "a single transaction still requires a uniform time");
    Ok(())
}

#[test]
fn a_frozen_cut_masks_unit_versions_and_their_signed_entries_without_a_resolution() {
    use rtdb_index::section::{SectionKey, Sign, SignedEntry};
    use rtdb_storage_encoding::{position::TxId, key_id::KeyId};

    let memory = MemoryBudget::new(1 << 24);
    let table = TableRef::new("app", "rows");
    let at = Timestamp(10);
    let put = |id, unit: &[u8]| StoredEvent {
        position: Some(EventPosition { transaction: TxId(1), ordinal: u64::from(id) }),
        origin: None, entity_key: None, commit_position: 0, iid: Iid([id; 16]), system_from: at,
        valid_time: Interval::new(Timestamp(12), Timestamp(19)).unwrap(), recency: None,
        operation: StoredOperation::Put(StructFields::from([
            (rtdb_schema::model::UNITS.into(), Value::list(vec![Value::Binary(unit.to_vec())])),
        ])),
    };
    let closed = put(1, b"closed");
    let kept = put(2, b"kept");
    let rows = IndexBatch::copy_events(&[closed.clone(), kept.clone()], &StructFields::new(), &memory).unwrap();
    let live = LiveTable::new(table.clone(), TrieConfig::default())
        .append(&TableWrite::new(StructFields::new(), Some(rows)), at).unwrap();
    let signed = |event: &StoredEvent, sign| SignedEntry {
        key: event.iid.0.to_vec(), version: VersionId {
            iid: event.iid.0, system_from: event.system_from.0, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
        },
        at: 1, time: event.system_from.0, sign, payload: vec![1], summary: Default::default(),
    };
    let entries = [signed(&closed, Sign::Plus), signed(&closed, Sign::Minus), signed(&kept, Sign::Plus)];
    let section = crate::index::HeadSection::default().applied(&entries);
    let index = SectionKey { table: table.clone(), identity: [8; 32], generation: 1 };
    let frozen = FrozenLive {
        flushed: None, hi: TransactionKey { tx_id: TxId(1), system_time: at }, oldest: Some(rtdb_storage_encoding::coord::Version(1)),
        tables: [(Arc::new(table.clone()), Arc::new(live))].into_iter().collect(),
        sections: [(Arc::new(index.clone()), section)].into_iter().collect(),
        batches: BTreeMap::new(),
    };
    let mut masks = LineageErasures::default();
    masks.close_units([KeyId::of(b"closed").0], Timestamp(40));

    assert!(masks.table(&table).is_none());
    let masked = frozen.masking_erased(&masks, &memory).unwrap();
    let events: BTreeMap<_, _> = masked.tables.get(&table).unwrap().ordered_events().unwrap().into_iter()
        .map(|row| (row.header.iid, row.source.event().unwrap())).collect();
    assert_eq!(events[&closed.iid], StoredEvent { operation: StoredOperation::Redacted, ..closed });
    assert_eq!(events[&kept.iid], kept);
    assert_eq!(masked.sections.get(&index).unwrap().section().entries(), &[signed(&kept, Sign::Plus)]);
}

fn test_iid(table: &TableRef, id: &EntityId) -> Iid { rtdb_keys::memory::lineage_keys().table(table).of(id) }

#[test]
fn a_staged_index_cannot_publish_or_activate_over_an_uncovered_live_prefix() {
    use rtdb_index::section::SectionKey;
    use rtdb_storage_encoding::position::TxId;

    let memory = MemoryBudget::new(32 << 20);
    let config = TrieConfig::default();
    let table = TableRef::new("app", "rows");
    let section = SectionKey { table: table.clone(), identity: [7; 32], generation: 1 };
    let tx = |at| TransactionKey { tx_id: TxId(at), system_time: Timestamp(at) };
    let write = |at, previous: Option<i64>, indexed| {
        let event = StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: test_iid(&table, &EntityId::Integer(at)),
            system_from: Timestamp(at),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(at))])),
            recency: None,
        };
        let rows = IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap();
        let table_write = TableWrite::new(StructFields::new(), Some(rows));
        let staged = StagedWrite::new(tx(at), previous.map(tx), BTreeMap::from([(table.clone(), table_write)])).unwrap();
        if indexed { staged.with_index(BTreeMap::from([(section.clone(), Vec::new())])) } else { staged }
    };
    let empty = LiveIndex::new(None, config);
    let snapshot = crate::snapshot::Snapshot::new(
        Arc::default(), Arc::default(), Arc::new(empty.clone()), rtdb_keys::memory::lineage_keys(),
    );
    let uncovered = snapshot.with_staged(&[Arc::new(write(1, None, false)), Arc::new(write(2, Some(1), true))]).unwrap();
    assert_eq!(uncovered.index_overlays(&section).map(|entries| entries.is_some()).collect::<Vec<_>>(), [false, true]);
    assert_eq!(crate::index::section_coverage(&uncovered, &section, 2).missing, 1);
    let covered = snapshot.with_staged(&[Arc::new(write(1, None, true))]).unwrap();
    assert_eq!(crate::index::section_coverage(&covered, &section, 1).counts(),
        rtdb_index::lifecycle::SectionCoverage { held: 0, missing: 0, owners: 1 });

    let live = empty.apply(&write(1, None, false)).unwrap();
    let renewed = SectionKey { generation: 2, ..section.clone() };
    assert_eq!(live.section_coverage(&section, 0), (0, 0));
    assert_eq!(live.sections_at(&section, 0).count(), 0);
    assert_eq!(live.section_coverage(&section, 1), (0, 1));
    assert!(matches!(live.sections_at(&section, 1).next(), Some(crate::live::LiveSectionRead::Missing(_))));
    assert_eq!(live.section_coverage(&renewed, 1), (0, 0));
    assert_eq!(live.sections_at(&renewed, 1).count(), 0);
    let live = live.apply(&write(2, Some(1), true)).unwrap().seal();
    assert_eq!(live.freeze(tx(2)).unwrap().sections(&table).count(), 0);
    assert_eq!(live.section_coverage(&section, 2).1, 1);
    assert_eq!(live.head_sections(&section).count(), 1);

    let live = live.apply(&write(3, Some(2), true)).unwrap();
    assert_eq!(live.section_coverage(&section, 3).1, 1);
    let live = live.absorb(tx(2)).unwrap();
    assert_eq!(live.section_coverage(&section, 3), (1, 0));
    assert!(matches!(live.sections_at(&section, 3).next(), Some(crate::live::LiveSectionRead::Held(_))));
    assert_eq!(live.head_sections(&section).count(), 1);
    let live = live.apply(&write(4, Some(3), false)).unwrap();
    let live = live.apply(&write(5, Some(4), true)).unwrap();
    assert_eq!(live.section_coverage(&section, 5).1, 1);
    assert_eq!(live.head_sections(&section).count(), 1);
    assert_eq!(live.freeze(tx(5)).unwrap().sections(&table).count(), 0);
}

#[test]
fn trie_appends_find_repeated_keys_across_repacked_and_uneven_batches() -> Result<()> {
    let memory = MemoryBudget::new(32 << 20);
    let empty = TableWrite::new(StructFields::new(), None);
    let iid = |row: u32| Iid([(row % 97) as u8; 16]);
    for pack in [false, true] {
        let mut table = LiveTable::new(TableRef::new("public", "t"), TrieConfig::new(4, 32)?);
        for pass in 0..42 {
            let at = Timestamp(i64::from(pass));
            let first = table.row_count();
            let count = if pass >= 40 { 97 } else { 1 + (pass * 13) % 18 };
            let events = (first..first + count).map(|row| StoredEvent {
                position: None, origin: None, entity_key: None, commit_position: 0,
                iid: iid(row), system_from: at, valid_time: Interval::ALL, recency: None,
                operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(i64::from(row % 97)))])),
            }).collect::<Vec<_>>();
            let write = |rows: &[StoredEvent]| -> Result<TableWrite> {
                let batch = IndexBatch::copy_events(rows, &StructFields::new(), &memory)?;
                Ok(TableWrite::new(StructFields::new(), Some(batch)))
            };
            let next = match pass % 3 {
                0 => table.append_group(&[(&write(&events)?, at)], pack)?,
                1 => table.append_group(&[(&empty, at), (&write(&events)?, at)], pack)?,
                _ => {
                    let (left, right) = events.split_at(1);
                    table.append_group(&[(&write(left)?, at), (&empty, at), (&write(right)?, at)], pack)?
                }
            };
            assert_eq!(table.row_count(), first);
            assert_eq!(next.row_count(), first + count);
            table = next;
        }
        let mut expected = (0..table.row_count()).collect::<Vec<_>>();
        expected.sort_unstable_by_key(|&row| (iid(row).0, std::cmp::Reverse(row)));
        assert_eq!(table.trie().sorted_rows(&table)?, expected);
        for row in 0..97 {
            let times = table.iid_headers(iid(row))?.map(|header| header.system_from).collect::<Vec<_>>();
            assert_eq!(times.len(), (row..table.row_count()).step_by(97).count());
            assert!(times.is_sorted_by(|a, b| a > b));
        }
    }
    Ok(())
}

#[test]
fn block_pages_preserve_order_and_layout_across_live_batches() {
    let memory = MemoryBudget::new(32 << 20);
    for recency in [false, true] {
        let table = TableRef::new("public", "docs");
        let rows = |start, time, text| (start..start + 2).map(|id| {
            let id = EntityId::Integer(id);
            StoredEvent {
                position: None,
                origin: Some(rtdb_storage_encoding::time::EventOrigin([time as u8; 32])),
                commit_position: 0,
                entity_key: None,
                iid: test_iid(&table, &id),
                system_from: Timestamp(time),
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([
                    ("_id".into(), id.as_value()),
                    ("value".into(), if text { Value::Utf8(time.to_string()) } else { Value::I64(time) }),
                ])),
                recency: recency.then_some(Timestamp(time * 100)),
            }
        }).enumerate().map(|(offset, mut event)| {
            event.position = Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(time), ordinal: offset as u64 });
            event
        }).collect::<Vec<_>>();
        let first = rows(0, 1, false);
        for layout_changes in [false, true] {
            let second = rows(2, 2, layout_changes);
            let write = |events: &[StoredEvent]| TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(events, &StructFields::new(), &memory).unwrap()));
            let live = LiveTable::new(table.clone(), TrieConfig::default())
                .append(&write(&first), Timestamp(1)).unwrap()
                .append(&write(&second), Timestamp(2)).unwrap();
            let pages = live.block_pages(&memory).unwrap();
            assert_eq!(pages.sources.is_some(), !layout_changes && !recency);
            let actual = pages.copy(&[3, 0, 2]).unwrap();
            let selected = vec![second[1].clone(), first[0].clone(), second[0].clone()];
            let expected = IndexBatch::copy_events_with_put_schema(&selected, live.column_types(), &memory).unwrap();
            assert_eq!(&pages.schema, expected.arrow().schema_ref());
            assert_eq!(actual.as_record_batch(), expected.arrow());
            if layout_changes {
                assert!(pages.copy_relayout(&[3, 0, 2]).unwrap().is_some());
            }
            let bytes = |batch: &RecordBatch| rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
            assert_eq!(bytes(actual.as_record_batch()), bytes(expected.arrow()));
        }
    }
}

#[test]
fn block_relayout_remaps_redaction_tags_without_reordering_nested_values() {
    let memory = MemoryBudget::new(16 << 20);
    let table = TableRef::new("public", "docs");
    let doc = Value::Struct(StructFields::from([("v".into(), Value::list(vec![
        Value::I64(42), Value::Utf8("text".into()), Value::Null,
    ]))]));
    let fields = StructFields::from([("nested".into(), doc.logical_type().maybe())]);
    let operations = [
        StoredOperation::Put(StructFields::from([("nested".into(), doc)])),
        StoredOperation::DELETE,
        StoredOperation::Erase,
        StoredOperation::Put(StructFields::new()),
        StoredOperation::Redacted,
    ];
    let events: Vec<_> = operations.into_iter().enumerate().map(|(index, operation)| StoredEvent {
        position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(1), ordinal: index as u64 }),
        origin: None,
        entity_key: None,
        iid: Iid([index as u8; 16]),
        system_from: Timestamp(1),
        commit_position: 0,
        valid_time: Interval::ALL,
        operation,
        recency: None,
    }).collect();
    let (redacted, ordinary) = events.split_last().unwrap();
    let ordinary = IndexBatch::copy_events_with_put_schema(ordinary, &fields, &memory).unwrap();
    let redacted = rtdb_format::batch::copy_compaction_batch(
        std::slice::from_ref(redacted), None, None, false, true, None, &memory,
    ).unwrap();
    let redaction_tag = |schema: &arrow_schema::Schema| {
        let DataType::Union(arms, _) = schema.field_with_name("op").unwrap().data_type() else { unreachable!() };
        arms.iter().find(|(_, field)| field.name() == "redacted").unwrap().0
    };
    assert_eq!(redaction_tag(redacted.schema()), 2);
    let redacted = IndexBatch::from_funded(redacted, &memory).unwrap();
    let table = LiveTable::new(table, TrieConfig::default())
        .append(&TableWrite::new(fields.clone(), Some(ordinary)), Timestamp(1)).unwrap()
        .append(&TableWrite::new(fields, Some(redacted)), Timestamp(1)).unwrap();
    let pages = table.block_pages(&memory).unwrap();
    assert!(pages.sources.is_none());
    assert_eq!(redaction_tag(pages.schema()), 3);
    let order = [3, 4, 1, 0, 2];
    let output = pages.copy_relayout(&order).unwrap().unwrap();
    let expected: Vec<_> = order.into_iter().map(|row| events[row as usize].clone()).collect();
    let expected = rtdb_format::batch::copy_compaction_batch(
        &expected, Some(table.column_types().clone()), None, false, true, None, &memory,
    ).unwrap();
    let bytes = |batch: &RecordBatch| rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    assert_eq!(bytes(output.as_record_batch()), bytes(expected.as_record_batch()));

    // Split through the redaction arm, drop the input batches and gather
    // again across the new leaf boundary in original occurrence order.
    let mut rebuilt = LiveTable::new(table.table().clone(), TrieConfig::default());
    for leaf in order.chunks(2) {
        let batch = IndexBatch::from_funded(pages.copy(leaf).unwrap(), &memory).unwrap();
        rebuilt = rebuilt.append(&TableWrite::new(table.column_types().clone(), Some(batch)), Timestamp(1)).unwrap();
    }
    drop(pages);
    drop(table);
    let joined = rebuilt.block_pages(&memory).unwrap().copy(&[3, 2, 4, 0, 1]).unwrap();
    let original = rtdb_format::batch::copy_compaction_batch(
        &events, Some(rebuilt.column_types().clone()), None, false, true, None, &memory,
    ).unwrap();
    assert_eq!(joined.as_record_batch(), original.as_record_batch());
}


#[test]
fn evolving_live_layouts_flush_with_column_bounded_scratch() {
    let source = MemoryBudget::new(128 << 20);
    let table = TableRef::new("public", "docs");
    let make_event = |id, value| {
        let mut document = StructFields::from([("_id".into(), Value::I64(id)), ("value".into(), value)]);
        for column in 0..6 { document.insert(format!("payload_{column}"), Value::Binary(vec![id as u8; 1 << 17])); }
        StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: test_iid(&table, &EntityId::Integer(id)), system_from: Timestamp(id), valid_time: Interval::ALL,
            operation: StoredOperation::Put(document), recency: None,
        }
    };
    let events = vec![make_event(2, Value::I64(2)), make_event(1, Value::Utf8("one".into()))];
    let mut live = LiveTable::new(table, TrieConfig::default());
    for event in events.iter().rev() {
        let batch = IndexBatch::copy_events(std::slice::from_ref(event), &StructFields::new(), &source).unwrap();
        live = live.append(&TableWrite::new(StructFields::new(), Some(batch)), event.system_from).unwrap();
    }
    let expected = IndexBatch::copy_events_with_put_schema(&events, live.column_types(), &source).unwrap();
    let output = MemoryBudget::new(4 << 20);
    assert!(IndexBatch::copy_events_with_put_schema(&events, live.column_types(), &output).is_err());

    let pages = live.block_pages(&output).unwrap();
    assert!(pages.sources.is_none());
    let result = pages.copy(&[1, 0]).unwrap();
    assert_eq!(result.as_record_batch(), expected.arrow());
    drop(result);
    drop(pages);
    assert_eq!(output.used_bytes(), 0);
}

#[test]
fn live_index_structural_sharing_preserves_batches_times_and_absorb_boundaries() {
    use rtdb_fold_core::temporal::time_map::TimeLookup;
    use rtdb_storage_encoding::position::TxId;

    let memory = MemoryBudget::new(64 << 20);
    let docs = TableRef::new("public", "docs");
    let other = TableRef::new("public", "other");
    let tx = |id: i64| TransactionKey { tx_id: TxId(id), system_time: Timestamp(id * 10) };
    let write = |table: &TableRef, id: i64, previous: Option<i64>, value: Value| {
        let document = StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), value)]);
        let event = StoredEvent {
            position: Some(EventPosition { transaction: TxId(id), ordinal: 0 }),
            origin: None,
            entity_key: None,
            commit_position: 0,
            iid: test_iid(table, &EntityId::Integer(id)),
            system_from: Timestamp(id * 10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(document),
            recency: None,
        };
        let rows = IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap();
        let types = rows.put_types().clone();
        let table_write = TableWrite::new(types, Some(rows));
        StagedWrite::new(tx(id), previous.map(tx), BTreeMap::from([(table.clone(), table_write)])).unwrap()
    };

    let mut live = LiveIndex::new(None, TrieConfig::default());
    let mut mid = None;
    for id in 1..=120i64 {
        let table = if id % 5 == 0 { &other } else { &docs };
        let value = if id == 110 { Value::Utf8("widened".into()) } else { Value::I64(id) };
        let staged = write(table, id, (id > 1).then_some(id - 1), value);
        live = live.apply(&staged).unwrap();
        if id == 60 {
            live = live.seal();
            mid = Some(live.clone());
        }
    }

    let mid = mid.unwrap();
    assert_eq!(mid.batches().len(), 60);
    assert_eq!(mid.batch_times().len(), 60);
    assert_eq!(mid.last_writes().get(&docs), Some(&tx(59)));
    assert_eq!(mid.last_writes().get(&other), Some(&tx(60)));

    assert_eq!(live.batches().len(), 120);
    assert_eq!(live.batch_times().len(), 120);
    assert_eq!(live.last_writes().get(&docs), Some(&tx(119)));
    assert_eq!(live.last_writes().get(&other), Some(&tx(120)));
    assert_eq!(live.lookup_batch_time(0, 75), TimeLookup::Live { position: 75, time: Timestamp(750) });

    let frozen = live.freeze(tx(60)).unwrap();
    assert_eq!(frozen.batches().len(), 60);
    assert_eq!(frozen.batches().keys().copied().min(), Some(1));
    assert_eq!(frozen.batches().keys().copied().max(), Some(60));

    use crate::live::coverage::{Extent, decide};
    let [own, other_database] = [1, 2].map(|id| rtdb_storage_encoding::coord::DatabaseId([id; 16]));
    let leaving = || decide(own, Extent { oldest: None, flushed: Some(60) }, &[], 60).leaving.unwrap();
    assert!(live.leave(other_database, leaving()).is_err(), "the cut is one of another database's line");
    assert_eq!(live.leave(own, leaving()).unwrap().unwrap().batches().len(), 60);

    let absorbed = live.absorb(tx(60)).unwrap();
    assert_eq!(absorbed.flushed(), Some(tx(60)));
    assert_eq!(absorbed.owed_times(), None);
    assert_eq!(absorbed.batches().len(), 60);
    assert_eq!(absorbed.batch_times().len(), 60);
    assert_eq!(absorbed.batches().keys().copied().min(), Some(61));
    assert_eq!(absorbed.batches().keys().copied().max(), Some(120));
    assert_eq!(absorbed.batch_times().get(&60), None);
    assert_eq!(absorbed.batch_times().get(&61), Some(&Timestamp(610)));
    assert_eq!(absorbed.lookup_batch_time(60, 61), TimeLookup::Live { position: 61, time: Timestamp(610) });
    assert!(matches!(absorbed.lookup_batch_time(60, 60), TimeLookup::Predecessor { .. }));
    assert_eq!(absorbed.indexed_batch(60), Some(Some((60, Timestamp(600)))));
    assert_eq!(absorbed.indexed_batch(61), Some(Some((61, Timestamp(610)))));
    assert_eq!(absorbed.last_writes().get(&docs), Some(&tx(119)));
    assert_eq!(absorbed.last_writes().get(&other), Some(&tx(120)));
    // Pinned snapshot before absorb stays intact.
    assert_eq!(live.batches().len(), 120);
    assert_eq!(mid.batches().len(), 60);
}

#[test]
fn a_live_table_keeps_one_page_layout_and_drops_a_closed_delete_s_units_before_a_flush() {
    use rtdb_format::event::DeleteUnits;

    let memory = MemoryBudget::new(16 << 20);
    let table = TableRef::new("public", "docs");
    let event = |time: i64, operation| StoredEvent {
        position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(time), ordinal: 0 }),
        origin: None, entity_key: None, iid: Iid([time as u8; 16]), system_from: Timestamp(time), commit_position: 0,
        valid_time: Interval::ALL, operation, recency: None,
    };
    let plain = event(1, StoredOperation::DELETE);
    let carrying = event(2, StoredOperation::Delete(DeleteUnits::of([b"closed".as_slice()]).unwrap()));
    let write = |event: &StoredEvent| TableWrite::new(StructFields::new(),
        Some(IndexBatch::copy_events(std::slice::from_ref(event), &StructFields::new(), &memory).unwrap()));
    let live = LiveTable::new(table, TrieConfig::default())
        .append(&write(&plain), Timestamp(1)).unwrap()
        .append(&write(&carrying), Timestamp(2)).unwrap();
    assert!(live.carries_delete_units());
    let pages = live.block_pages(&memory).unwrap();
    for (row, event) in [(0, &plain), (1, &carrying)] {
        let page = pages.copy(&[row]).unwrap();
        assert_eq!(page.as_record_batch().schema_ref(), pages.schema());
        let events = rtdb_format::batch::EventBatch::new(page.as_record_batch().clone()).unwrap();
        assert_eq!(&events.read_event(0).unwrap(), event);
    }
    let mut erased = rtdb_fold_core::erasure::LineageErasures::default();
    erased.close_units([rtdb_storage_encoding::key_id::KeyId::of(b"closed").0], Timestamp(3));
    let (masked, tombstones) = live.masking_erased(&erased, ErasedPut::Taken, &memory).unwrap().expect("the closed unit is dropped");
    assert!(tombstones.is_empty() && !masked.carries_delete_units());
    assert_eq!(masked.row_count(), live.row_count());
}

/// A period without an instant, which an earlier build stored, stops no erase of another row and is itself erased by its id.
#[test]
fn a_row_with_a_cell_that_no_reader_decodes_is_kept_and_erased_like_any_other() {
    use arrow_array::{FixedSizeListArray, Int64Array, TimestampMicrosecondArray};
    use rtdb_storage_encoding::logical::{ListKind, ScalarType, TimeUnit};

    let memory = MemoryBudget::new(16 << 20);
    let table = TableRef::new("public", "docs");
    let instant = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".to_owned()) });
    let period = rtdb_columnar::to_field("during", &LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(instant) }).unwrap();
    let DataType::FixedSizeList(item, width) = period.data_type() else { unreachable!() };
    let bounds = Arc::new(TimestampMicrosecondArray::from(vec![5, 5, 5, 6]).with_timezone("UTC"));
    let periods = FixedSizeListArray::try_new(Arc::clone(item), *width, bounds, None).unwrap();
    let id = rtdb_columnar::to_field("_id", &LogicalType::Scalar(ScalarType::I64)).unwrap();
    let documents = StructArray::try_new(
        vec![id, period].into(), vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef, Arc::new(periods)], None,
    ).unwrap();
    let headers = [1u8, 2].map(|row| EventHeader {
        position: Some(EventPosition { transaction: TxId(1), ordinal: u64::from(row) }), commit_position: 0, iid: Iid([row; 16]),
        system_from: Timestamp(1), valid_time: Interval::ALL, op: EventOp::Put,
    });
    let funded = rtdb_format::batch::owned_put_batch(Arc::new(documents), &headers, None, &memory).unwrap();
    let rows = IndexBatch::from_written_headers(funded, headers.to_vec(), &memory).unwrap();
    assert!(rows.view().read_event(0).is_err() && rows.view().read_event(1).is_ok());
    let source = |row| crate::live::RowSource { batch: Arc::clone(&rows), row };
    let refused = source(0).whole_row(&table).unwrap_err();
    let cell = crate::unread_cell::UnreadCell::of(&refused).expect("the refusal says where the cell lies");
    assert_eq!((cell.file, cell.iid, cell.column.as_str()), (None, Iid([1; 16]).to_string(), "during"));
    assert_eq!(refused.code, rows.view().read_event(0).unwrap_err().code, "a caller is told what it was told before");
    assert_eq!(source(1).whole_row(&table).unwrap().iid, Iid([2; 16]));
    let hidden = crate::unread_cell::judged_row(rows.view(), 0, None, rows.view().read_event(0), |_| Err::<StoredEvent, _>("erased"));
    assert_eq!(hidden.unwrap(), Err("erased"), "an erased row stops no work, whatever its cells hold");
    let deleted = crate::unread_cell::judged_row(rows.view(), 0, None, rows.view().read_event(0), |mut event| {
        event.operation = StoredOperation::DELETE;
        Ok::<_, ()>(event)
    });
    assert_eq!(deleted.unwrap().unwrap().operation, StoredOperation::DELETE);
    let unrelated = crate::unread_cell::judged_row(rows.view(), 1, None, rows.view().read_event(0), Ok::<_, ()>);
    assert_eq!(unrelated.unwrap_err().code, refused.code);
    let live = LiveTable::new(table.clone(), TrieConfig::default())
        .append(&TableWrite::new(StructFields::new(), Some(rows)), Timestamp(1)).unwrap();
    let erasing = |row: u8| {
        let mut erased = LineageErasures::default();
        let mark = rtdb_fold_core::erasure::EraseMark { time: Timestamp(2), version: 2, ordinal: 0 };
        erased.erase_through(&table, Iid([row; 16]), mark);
        let (masked, _) = live.masking_erased(&erased, ErasedPut::Taken, &memory).unwrap().expect("one row is erased");
        assert_eq!(masked.row_count(), live.row_count());
        let batches = masked.relation().iter().map(|(_, batch)| Arc::clone(batch)).collect::<Vec<_>>();
        batches.iter().flat_map(|batch| (0..batch.len()).map(move |at| {
            (batch.header(at).unwrap().iid.0[0], batch.header(at).unwrap().op, batch.view().read_event(at).is_ok())
        })).collect::<BTreeSet<_>>()
    };
    assert_eq!(erasing(2), BTreeSet::from([(1, EventOp::Put, false), (2, EventOp::Erase, true)]));
    assert_eq!(erasing(1), BTreeSet::from([(1, EventOp::Erase, true), (2, EventOp::Put, true)]));
}

#[test]
fn boundary_freezes_only_the_unabsorbed_head_and_rejoins_its_clock() {
    use rtdb_storage_encoding::position::TxId;

    let key = |n| TransactionKey { tx_id: TxId(n), system_time: Timestamp(224) };
    let base = LiveIndex::new(Some(key(64)), TrieConfig::default());
    let empty = base.boundary();
    assert_eq!(empty.section(rtdb_storage_encoding::coord::Lsn(12)).through_tx(), None);
    assert_eq!(empty.replay(Some(Version(64))), None);
    assert_eq!(base.boundary().replay(None), Some(None));

    let applied = |tx| base.apply(&StagedWrite::new(tx, Some(key(64)), BTreeMap::new()).unwrap()).unwrap();
    let live = applied(key(70));
    let cut = live.boundary();
    assert_eq!(cut.section(rtdb_storage_encoding::coord::Lsn(12)).through_tx(), Some(Version(70)));
    assert_eq!(cut.replay(Some(Version(70))), Some(Some(key(70))));
    assert_eq!(live.boundary().replay(None), None);
    assert_eq!(live.boundary().replay(Some(Version(69))), None);

    let local = TransactionKey { system_time: Timestamp(225), ..key(70) };
    let written = live.boundary().section(rtdb_storage_encoding::coord::Lsn(12)).through_tx();
    assert_eq!(applied(local).boundary().replay(written), Some(Some(local)));
    assert_eq!(live.seal().absorb(key(70)).unwrap().boundary().replay(None), Some(None));

    let fresh = LiveIndex::new(None, TrieConfig::default());
    let negative = StagedWrite::new(key(-1), None, BTreeMap::new()).unwrap();
    assert!(fresh.apply(&negative).is_err());
    assert_eq!(fresh.boundary().replay(None), Some(None));
    let before = LiveIndex::new(Some(key(-1)), TrieConfig::default());
    assert_eq!(before.boundary().replay(None), Some(None));
}

#[test]
fn grouped_positions_match_singletons_across_receipt_only_gaps() {
    use rtdb_storage_encoding::position::TxId;

    let key = |n, t| TransactionKey { tx_id: TxId(n), system_time: Timestamp(t) };
    let base = LiveIndex::new(None, TrieConfig::default());
    let keys = [key(0, 7), key(3, 7), key(4, 8), key(21, 8), key(i64::MAX, 10)];
    let mut previous = None;
    let writes = keys.map(|tx| {
        let staged = StagedWrite::new(tx, previous, BTreeMap::new()).unwrap();
        previous = Some(tx);
        staged
    });
    let group = base.apply_group(&writes.each_ref()).unwrap();
    let serial = writes.iter().fold(base.clone(), |index, write| index.apply(write).unwrap());
    assert_eq!(group.latest_completed_tx(), serial.latest_completed_tx());
    assert_eq!(group.batches(), serial.batches());
    assert_eq!(group.batch_times(), serial.batch_times());
    assert_eq!(group.batch_times().len(), keys.len());
    assert_eq!(group.boundary().replay(Some(Version(i64::MAX as u64))), Some(Some(keys[4])));

    let stale = StagedWrite::new(keys[4], Some(key(21, 9)), BTreeMap::new()).unwrap();
    let mut stale_group = writes.each_ref();
    stale_group[4] = &stale;
    assert!(base.apply_group(&stale_group).is_err());
    assert!(base.batches().is_empty());
    assert_eq!(base.boundary().replay(None), Some(None));
}

#[test]
fn grouped_boundary_requires_the_exact_predecessor_and_keeps_later_writes() {
    use rtdb_storage_encoding::position::TxId;

    let key = |n, t| TransactionKey { tx_id: TxId(n), system_time: Timestamp(t) };
    let stage = |tx, prior| StagedWrite::new(tx, Some(prior), BTreeMap::new()).unwrap();
    let (a, b, c) = (key(64, 224), key(70, 224), key(72, 226));
    let base = LiveIndex::new(Some(a), TrieConfig::default());
    let first = stage(b, a);
    let stale = stage(c, key(70, 225));
    assert!(base.apply_group(&[&first, &stale]).is_err());
    let sealed = base.apply(&first).unwrap().seal();
    assert!(sealed.apply(&stale).is_err());
    let last = stage(c, b);
    let grouped = base.apply_group(&[&first, &last]).unwrap();
    let observed = grouped.boundary().section(rtdb_storage_encoding::coord::Lsn(12)).through_tx();
    assert_eq!(observed, Some(Version(72)));
    let pending = sealed.apply(&last).unwrap().absorb(b).unwrap();
    assert_eq!(pending.flushed(), Some(b));
    assert_eq!(pending.latest_completed_tx(), Some(c));
    assert_eq!(pending.absorb(b).unwrap().boundary().replay(observed), Some(Some(c)));
    assert_eq!(pending.seal().absorb(c).unwrap().boundary().replay(None), Some(None));
}

#[test]
fn only_closed_units_need_a_delete_scan_when_no_other_mask_applies() {
    use index_step::{TableMask, table_mask_step};

    assert!(matches!(table_mask_step(false, false, false), TableMask::Skip));
    assert!(matches!(table_mask_step(false, false, true), TableMask::CheckDeletes));
    assert!(matches!(table_mask_step(true, false, false), TableMask::Rewrite));
    assert!(matches!(table_mask_step(false, true, true), TableMask::Rewrite));
}

#[test]
fn either_lineage_or_a_local_tombstone_hides_a_signed_version() {
    use index_step::section_version_hidden;

    assert!(!section_version_hidden(false, false));
    assert!(section_version_hidden(true, false));
    assert!(section_version_hidden(false, true));
    assert!(section_version_hidden(true, true));
}

#[test]
fn only_keyed_non_receipt_puts_probe_the_erase_slot() {
    use table_step::probe_erased_key;

    assert!(probe_erased_key(true, false, true));
    assert!(!probe_erased_key(false, false, true));
    assert!(!probe_erased_key(true, true, true));
    assert!(!probe_erased_key(true, false, false));
}

#[test]
fn secondary_index_tables_of_typed_tables_keep_ordered_binary_keys() {
    let memory = MemoryBudget::new(1 << 20);
    for (schema, name, expected) in [
        ("app", "notes", true),
        ("app", "notes$units", true),
        ("app", "records$by_body", true),
        ("sys", "grants$by_holder", true),
        ("rtdb", "bounds$by_key", true),
        ("public", "notes$by_body", false),
        ("rtdb", "batches$by_time", false),
    ] {
        let table = TableRef::new(schema, name);
        assert_eq!(LiveTable::new(table, TrieConfig::default()).has_binary_keys(), expected, "{schema}.{name}");
    }

    let index_table = TableRef::new("app", "records$by_body");
    let put = |key: &[u8], id: u8| StoredEvent {
        position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(4), ordinal: u64::from(id) }),
        origin: None, entity_key: None, commit_position: 0, iid: Iid([id; 16]), system_from: Timestamp(4),
        valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(key.to_vec()))])),
    };
    let batch = IndexBatch::copy_events(&[put(b"a1", 1), put(b"b2", 2), put(b"b3", 3), put(b"c4", 4)], &StructFields::new(), &memory).unwrap();
    let live = LiveTable::new(index_table, TrieConfig::default())
        .append(&TableWrite::new(StructFields::new(), Some(batch)), Timestamp(4)).unwrap();
    assert!(live.has_binary_keys());
    let ranged: Vec<(&[u8], Iid)> = live.binary_ids(b"b", b"c").collect();
    assert_eq!(ranged, vec![(b"b2".as_slice(), Iid([2; 16])), (b"b3".as_slice(), Iid([3; 16]))]);
    let unbounded: Vec<(&[u8], Iid)> = live.binary_ids(b"b3", b"").collect();
    assert_eq!(unbounded, vec![(b"b3".as_slice(), Iid([3; 16])), (b"c4".as_slice(), Iid([4; 16]))]);
}

#[test]
fn a_hinted_copy_gives_the_batch_that_inference_gives() {
    let memory = MemoryBudget::new(1 << 24);
    let put = |value: &Value| StoredEvent {
        position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(1), ordinal: 0 }),
        origin: None, entity_key: None, commit_position: 0, iid: Iid([1; 16]), system_from: Timestamp(10),
        valid_time: Interval::new(Timestamp(12), Timestamp(19)).unwrap(), recency: None,
        operation: StoredOperation::Put(StructFields::from([("v".into(), value.clone())])),
    };
    let values = [
        Value::I64(7),
        Value::Binary(b"a".to_vec()),
        Value::list(Vec::new()),
        Value::list(vec![Value::Binary(b"a".to_vec())]),
        Value::list(vec![Value::I64(7)]),
    ];
    for earlier in &values {
        let hint = IndexBatch::copy_events(&[put(earlier)], &StructFields::new(), &memory).unwrap();
        for value in &values {
            let events = [put(value)];
            let inferred = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
            let hinted = IndexBatch::copy_events_with_hint(&events, &StructFields::new(), Some(&hint), &memory).unwrap();
            assert_eq!(hinted.put_types(), inferred.put_types());
            assert_eq!(hinted.put_field_types(), inferred.put_field_types());
            assert_eq!(hinted.arrow(), inferred.arrow());
        }
    }
}

#[test]
fn a_borrowed_binary_key_orders_as_the_owned_one() {
    let keys = [
        BinaryKey::new(b"", Iid([9; 16])),
        BinaryKey::new(b"a", Iid([1; 16])),
        BinaryKey::new(b"a", Iid([2; 16])),
        BinaryKey::new(b"ab", Iid([0; 16])),
        BinaryKey::new(b"b", Iid([1; 16])),
    ];
    for left in &keys {
        for right in &keys {
            let (borrowed, other): (&dyn BinaryKeyLike, &dyn BinaryKeyLike) = (left, right);
            assert_eq!(borrowed.cmp(other), left.cmp(right));
            assert_eq!(borrowed == other, left == right);
        }
    }
}

#[test]
fn type_absorbs_matches_logical_join_across_type_shapes() {
    use rtdb_storage_encoding::logical::{ListKind, RunEndWidth, ScalarType};
    use rtdb_storage_encoding::ordered::OrderedSet;

    let binary = LogicalType::Scalar(ScalarType::Binary);
    let i64_ty = LogicalType::Scalar(ScalarType::I64);
    let maybe_binary = LogicalType::Maybe(Box::new(binary.clone()));
    let maybe_i64 = LogicalType::Maybe(Box::new(i64_ty.clone()));
    let list_bin = LogicalType::List { kind: ListKind::List, element: Box::new(binary.clone()) };
    let list_maybe_bin = LogicalType::List { kind: ListKind::List, element: Box::new(maybe_binary.clone()) };
    let maybe_list_bin = LogicalType::Maybe(Box::new(list_bin.clone()));
    let struct_full = LogicalType::Struct(StructFields::from([
        ("a".into(), maybe_i64.clone()),
        ("b".into(), binary.clone()),
    ]));
    let struct_partial = LogicalType::Struct(StructFields::from([("b".into(), binary.clone())]));
    let union_ty = LogicalType::Union(OrderedSet::from([binary.clone(), i64_ty.clone()]));
    let maybe_struct_full = LogicalType::Maybe(Box::new(struct_full.clone()));
    let run_ends = LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(binary.clone()) };
    let list_run_ends = LogicalType::List { kind: ListKind::List, element: Box::new(run_ends.clone()) };

    let samples = [
        LogicalType::Nothing,
        LogicalType::Null,
        binary,
        i64_ty,
        maybe_binary,
        maybe_i64,
        list_bin,
        list_maybe_bin,
        maybe_list_bin,
        struct_full,
        struct_partial,
        union_ty,
        maybe_struct_full,
        run_ends,
        list_run_ends,
    ];
    for left in &samples {
        for right in &samples {
            assert_eq!(
                type_absorbs(left, right),
                identical_type(&left.join(right), left),
                "left={left:?} right={right:?}",
            );
        }
    }
}
