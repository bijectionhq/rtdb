use super::*;

#[test]
fn only_ordered_live_names_fit_a_row_window() {
    use reader_step::{LiveNameMode::*, live_name_mode_step};
    assert_eq!(live_name_mode_step(true, true, true), Ordered);
    assert_eq!(live_name_mode_step(true, false, true), Exhausted);
    assert_eq!(live_name_mode_step(false, true, true), Exhausted);
    assert_eq!(live_name_mode_step(false, true, false), Collect);
}

#[test]
fn live_names_require_an_admitted_put_and_its_visible_identity() {
    use reader_step::{LiveNameRead::*, live_name_read_step, masked_live_name_step};
    assert_eq!(live_name_read_step(false, true, 1), Skip);
    assert_eq!(live_name_read_step(true, false, 2), Skip);
    assert_eq!(live_name_read_step(true, true, 1), IdOnly);
    assert_eq!(live_name_read_step(true, true, 2), WithUnits);
    assert_eq!(masked_live_name_step(Some(7), false, true), Some(7));
    assert_eq!(masked_live_name_step(Some(7), true, true), None);
    assert_eq!(masked_live_name_step(Some(7), false, false), None);
    assert_eq!(masked_live_name_step(None::<u8>, false, true), None);
}

#[test]
fn history_keeps_older_files_and_the_captured_archive_window() {
    let default = (3, 10);
    let all = (i64::MIN, 10);
    assert_eq!(reader_step::cold_window(Some(all), default), all);
    assert_eq!(reader_step::cold_window(None, default), default);
    assert_eq!(reader_step::file_floor(false, 3), None);
    assert_eq!(reader_step::file_floor(true, 3), Some(3));
    assert_eq!(reader_step::standing_limit(false, 3, true), None);
    assert_eq!(reader_step::standing_limit(true, 3, false), Some((3, false)));
    assert_eq!(reader_step::standing_limit(true, 3, true), Some((3, true)));
    assert!(reader_step::shows_header(true, false));
    assert!(!reader_step::shows_header(false, false));
    assert!(!reader_step::shows_header(true, true));
}

#[test]
fn a_mask_column_leaves_only_the_projection_that_borrowed_it() {
    assert_eq!(reader_step::extra_mask_column(None, "owner"), None);
    assert_eq!(reader_step::extra_mask_column(Some(true), "owner"), None);
    assert_eq!(reader_step::extra_mask_column(Some(false), "owner"), Some("owner"));
}

#[test]
fn staged_batches_and_group_counts_keep_their_extrema() {
    assert_eq!(reader_step::count_slice(false, 0), None);
    assert_eq!(reader_step::count_slice(true, -1), Some((-1, 0)));
    assert_eq!(reader_step::count_slice(true, i64::MAX), Some((i64::MAX, i64::MAX)));
    assert_eq!(reader_step::staged_through(0, u64::MAX), 0);
    assert_eq!(reader_step::staged_through(u64::MAX, 1), 1);
    assert_eq!(reader_step::staged_through(7, 7), 7);
    let (mut first, mut other, mut largest) = (0, 0, 0);
    (first, largest) = reader_step::add_counted(first, largest);
    (first, largest) = reader_step::add_counted(first, largest);
    (other, largest) = reader_step::add_counted(other, largest);
    assert_eq!((first, other, largest), (2, 1, 2));
    assert_eq!(reader_step::add_counted(u64::MAX, u64::MAX), (u64::MAX, u64::MAX));
}

#[test]
fn page_cursor_preserves_unbounded_overlapping_and_regressing_pages() {
    let iid = |n| Iid([n; 16]);
    let pages: Vec<_> = [Some((0, 3)), Some((3, 5)), None, Some((8, 9)), Some((1, 2)), Some((1, 7))]
        .into_iter().enumerate().map(|(page, bounds)| KeyedPage {
            page, keys: None, iids: bounds.map(|(a, b)| (iid(a), iid(b))),
            times: rtdb_format::page_times::PageTimes { min_system_from: None, max_system_from: None, valid: None },
            current_until: None, names_keys: true,
        }).collect();
    for mask in 0..1024 {
        let probes: Vec<_> = (0..10).filter(|&n| mask & (1 << n) != 0).map(iid).collect();
        let expected: Vec<_> = pages.iter().filter(|page| page.iids.is_none_or(|(lo, hi)| {
            probes.iter().any(|key| (lo..=hi).contains(key))
        })).collect();
        assert_eq!(matching_pages(&pages, Looks::at(Timestamp::MIN, Rows::Each(&probes))).collect::<Vec<_>>(), expected);
    }
}

#[test]
fn history_probes_keep_original_indices_and_clipped_versions_on_sliced_and_run_end_pages() {
    use rtdb_catalog::{ForkCap, proto::publication};
    use rtdb_format::batch::build_event_batch;
    use rtdb_format_keys::table_keys::TrieKey;
    use rtdb_storage_encoding::{logical::RunEndWidth, object::PhysicalObjectName, position::TxId, time::EventPosition};
    use rtdb_value::time::Interval;

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
    let object = |sequence| Some(publication::PhysicalObject {
        name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
        length: Some(8), sha256: Some(vec![1; 32]), ..Default::default()
    });
    let trie = CatalogTrie::published(&publication::File {
        trie_key: Some(TrieKey::l0(Version(3)).unwrap().to_string()),
        data: object(1), metadata: object(2), ..Default::default()
    }).unwrap().with_fork_cap(Some(ForkCap {
        at: 4, position: 2, system_time: Timestamp(2), valid_time: Some(Timestamp(55)),
    }));
    let iid = |id| Iid([id; 16]);
    let probes = [0, 2, 3, 4, 7].map(iid);
    let fields = StructFields::from([("_id".into(), Value::Binary(Vec::new()).logical_type())]);
    let mut rows = [(0, 1), (1, 1), (2, 2), (2, 1), (3, 1), (4, 3), (4, 1), (5, 1), (7, 1)]
        .map(|(id, at)| StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: u64::from(id) }),
            origin: None, entity_key: None, iid: iid(id), system_from: Timestamp(at), commit_position: 0,
            valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(vec![id]))])),
        });
    for (ordered, expected) in [(true, [(1, 1, 2), (1, 2, 1), (3, 5, 1)]), (false, [(3, 1, 1), (1, 4, 1), (1, 5, 2)])] {
        if !ordered { rows.reverse(); }
        for encoding in [None, Some(RunEndWidth::I16)] {
            let batch = build_event_batch(&rows, Some(fields.clone()), encoding).unwrap();
            let events = EventBatch::new(batch.slice(1, 7)).unwrap();
            let held = collect_matching_page_rows(
                &trie, &events, ordered && encoding.is_none(), &probes, Some((iid(2), iid(4))), &|h| h.iid != iid(3),
            ).unwrap();
            let visits = held.iter().map(|(probe, row, header)| {
                assert_eq!(header.iid, probes[*probe]);
                assert_eq!(header.valid_time.upper(), Timestamp(56));
                (*probe, *row, header.system_from.0)
            }).collect::<Vec<_>>();
            assert_eq!(visits, expected);
        }
    }
}

#[test]
fn batch_upper_bounds_keep_overlapping_and_unbounded_predecessors_across_gaps() {
    let files = [
        (Some(12), 19, vec![12, 19], None),
        (Some(3), 15, vec![3, 5, 15], None),
        (None, 10, vec![0, 7, 10], None),
        (Some(1), 4, vec![1, 4], None),
        // The cut at 6 hides batches 9 and 17 of the first file, and all of the second.
        (Some(2), 17, vec![2, 6, 9, 17], Some(6)),
        (Some(8), 18, vec![8, 18], Some(6)),
    ];
    for position in 0..=20 {
        let target = batch_iid(position);
        let mut candidates: Vec<_> = files.iter().filter_map(|(first, through, rows, cap)| {
            let cap = cap.map(|position| rtdb_catalog::ForkCap { at: 18, position, system_time: Timestamp(60), valid_time: None });
            batch_upper_bound(target, first.map(Version), Version(*through), cap).map(|upper| (upper, rows))
        }).collect();
        candidates.sort_by_key(|(upper, _)| std::cmp::Reverse(*upper));
        let mut best = None;
        let mut opened = 0;
        for (upper, rows) in candidates {
            if best.is_some_and(|iid| iid >= upper) { break; }
            opened += 1;
            best = best.max(rows.iter().copied().map(batch_iid).filter(|iid| *iid <= upper).max());
        }
        let expected = files.iter().flat_map(|(_, _, rows, cap)| rows.iter().copied().filter(move |row| cap.is_none_or(|cap| *row <= cap)))
            .filter(|row| *row <= position).max().map(batch_iid);
        assert_eq!(best, expected);
        if position == 19 { assert_eq!(opened, 1); }
        if position == 8 { assert_eq!(opened, 2); }
    }
}

#[tokio::test]
async fn sparse_history_probes_skip_disjoint_directories_and_keep_unknown_bounds() {
    use crate::live::LiveIndex;
    use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication};
    use rtdb_format::{IidPrefixRange, trie::TrieConfig};
    use rtdb_format_keys::table_keys::TrieKey;
    use rtdb_storage_encoding::object::PhysicalObjectName;

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
    let object = |sequence| Some(publication::PhysicalObject {
        name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
        length: Some(8), sha256: Some(vec![1; 32]), ..Default::default()
    });
    let missing = |n: u64, part, bounds| CatalogTrie::published(&publication::File {
        trie_key: Some(TrieKey::l0_in(part, Version(n)).unwrap().to_string()),
        summary: Some(publication::Summary::default().with_iid_prefixes(bounds)),
        data: object(2 * n), metadata: object(2 * n + 1), ..Default::default()
    }).unwrap();
    let prefixes = IidPrefixRange::covering(Iid([0xa0; 16]), Iid([0xb0; 16]));
    let table = TableRef::new("app", "probes");
    let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
    let tries = TrieCatalog::default().with_live_tries(table.clone(), [
        missing(1, vec![1], None), missing(2, vec![], Some(prefixes)),
    ]).unwrap();
    let live = LiveIndex::new(None, TrieConfig::default());
    let snapshot = Snapshot::new(Arc::new(tries), Arc::new(tables), Arc::new(live), rtdb_keys::memory::lineage_keys());
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let reader = Reader::whole(snapshot, &storage, MemoryBudget::new(1 << 24));
    let probes = [Iid::MIN, Iid::MAX];
    let open = reader.projection(&table, &|_| Ok(Some(())));
    let (held, work) = reader.seek_iids_projecting_with_zone_map(
        &table, &probes, None, SeekVersions::Visible, &open, None, None, &mut |_| Ok(()),
    ).await.unwrap();
    assert_eq!(held.len(), probes.len());
    assert!(held.iter().all(Vec::is_empty));
    assert_eq!(work, OrderedWork::default());

    for (lo, hi) in [path_range(&[1]).unwrap(), prefixes.bounds()] {
        for edge in [lo, hi] {
            assert_eq!(reader.history_files_for(&table, &[], Rows::Each(&[edge])).unwrap().len(), 1);
            assert_eq!(reader.history_files_for(&table, &[], Rows::Between(edge, edge)).unwrap().len(), 1);
        }
    }
    let cold = [missing(3, vec![], None), missing(4, vec![2], None)];
    let kept = reader.history_files_for(&table, &cold, Rows::Each(&probes)).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].key, cold[0].key);
}

#[tokio::test]
async fn history_windows_preserve_probe_slots_across_separate_and_coalesced_segments() {
    use crate::live::{IndexBatch, LiveIndex, StagedWrite, TableWrite};
    use rtdb_format::trie::TrieConfig;
    use rtdb_storage_encoding::{position::{TransactionKey, TxId}, time::EventPosition};
    use rtdb_value::time::Interval;

    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let memory = MemoryBudget::new(1 << 24);
    let table = TableRef::new("app", "windows");
    let live = LiveIndex::new(None, TrieConfig::default());
    let base = Snapshot::new(Arc::default(), Arc::default(), Arc::new(live), rtdb_keys::memory::lineage_keys());
    let mut layered = base.clone();
    let mut writes = Vec::new();
    let fields = StructFields::from([("_id".into(), Value::Binary(Vec::new()).logical_type())]);
    let iid = |id| Iid([id; 16]);
    for (time, ids) in [(1, [4, 2, 1]), (2, [1, 3, 2])] {
        let tx = TransactionKey { tx_id: TxId(time), system_time: Timestamp(time) };
        let events = ids.map(|id| StoredEvent {
            position: Some(EventPosition { transaction: tx.tx_id, ordinal: u64::from(id) }),
            origin: None, entity_key: None, iid: iid(id), system_from: tx.system_time, commit_position: 0,
            valid_time: if time == 2 && id == 1 { Interval::from_micros(10, 20).unwrap() } else { Interval::ALL },
            recency: None, operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(vec![id]))])),
        });
        let batch = IndexBatch::copy_events(&events, &fields, &memory).unwrap();
        let write = TableWrite::new(fields.clone(), Some(batch));
        let staged = Arc::new(StagedWrite::new(tx, layered.tx_basis(), BTreeMap::from([(table.clone(), write)])).unwrap());
        layered = layered.with_staged(std::slice::from_ref(&staged)).unwrap();
        writes.push(staged);
    }

    let probes = [1, 2, 3, 4, 5].map(iid);
    for snapshot in [layered, base.with_staged(&writes).unwrap()] {
        let reader = Reader::whole(snapshot, &storage, Arc::clone(&memory));
        let project = |event: &EventRef<'_>| Ok(Some(event.header().system_from.0));
        let open = reader.projection(&table, &project);
        for versions in [SeekVersions::Visible, SeekVersions::VisibleWithin(rtdb_read::filter::ValidSelect::At(15))] {
            for mut limit in [None, Some(RowWindowAllowance::new(std::num::NonZeroUsize::MIN))] {
                let mut decoded = BTreeMap::new();
                let histories = reader.seek_histories(
                    &table, &[], &mut [], &probes, &mut decoded, versions, limit.as_mut(), &open, &mut |_| Ok(()),
                ).await.unwrap();
                let held = histories.iter().enumerate().map(|(index, history)| history.iter().map(|event| {
                    assert_eq!(event.header.iid, probes[index]);
                    event.put.unwrap()
                }).collect::<Vec<_>>()).collect::<Vec<_>>();
                let first: Vec<i64> = if versions == SeekVersions::Visible { vec![2, 1] } else { vec![2] };
                assert_eq!(held, [first, vec![2], vec![2], vec![1], vec![]]);
                assert!(decoded.is_empty());
            }
        }
    }
}

#[tokio::test]
async fn live_history_batches_count_all_versions_and_open_only_the_settling_prefix_in_precedence_order() {
    use crate::live::{CompactCellRef, IndexBatch, LiveIndex, StagedWrite, TableWrite};
    use rtdb_format::trie::TrieConfig;
    use rtdb_storage_encoding::{position::{TransactionKey, TxId}, time::EventPosition};
    use rtdb_value::time::Interval;

    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let memory = MemoryBudget::new(1 << 24);
    let table = TableRef::new("app", "probes");
    let iid = |id| Iid([id; 16]);
    let events = [(1, 3), (2, 1), (2, 2), (1, 0)].map(|(id, ordinal)| StoredEvent {
        position: Some(EventPosition { transaction: TxId(1), ordinal }),
        origin: None, entity_key: None, iid: iid(id), system_from: Timestamp(1), commit_position: 0,
        valid_time: if ordinal == 3 { Interval::from_micros(1, 5).unwrap() } else { Interval::ALL },
        recency: None, operation: StoredOperation::Put(StructFields::from([("v".into(), Value::U64(ordinal))])),
    });
    let batch = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
    assert!(batch.is_compact());
    let write = TableWrite::new(StructFields::new(), Some(Arc::clone(&batch)));
    let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) };
    let staged = StagedWrite::new(tx, None, BTreeMap::from([(table.clone(), write)])).unwrap();
    let live = LiveIndex::new(None, TrieConfig::default()).apply(&staged).unwrap();
    let snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(live), rtdb_keys::memory::lineage_keys());
    let reader = Reader::whole(snapshot, &storage, memory);
    let compact = |source: &IndexBatch, row, header: EventHeader| {
        let Some(CompactCellRef::U64(value)) = source.compact_cell(row, "v") else { unreachable!() };
        assert_eq!(header.ordinal(), value);
        assert_ne!(value, 1);
        Ok(Some(value))
    };
    let open = reader.projection_with_compact(&table, &|_| unreachable!(), &compact);
    let mut charged = Vec::new();
    let (held, work) = reader.seek_iids_projecting_with_zone_map(
        &table, &[iid(1), iid(2), iid(3)], None, SeekVersions::Visible, &open, None, None,
        &mut |event| { charged.push(event.header.ordinal()); Ok(()) },
    ).await.unwrap();
    assert_eq!(work, OrderedWork { pages: 0, versions: 4 });
    assert_eq!(charged, [3, 0, 2]);
    assert_eq!(held[0].iter().map(|event| event.put).collect::<Vec<_>>(), [Some(3), Some(0)]);
    assert_eq!(held[1][0].put, Some(2));
    assert!(held[2].is_empty());
    let (one, work) = reader.seek_iids_projecting_with_zone_map(
        &table, &[iid(2)], None, SeekVersions::Visible, &open, None, None, &mut |_| Ok(()),
    ).await.unwrap();
    assert_eq!(work, OrderedWork { pages: 0, versions: 2 });
    assert_eq!(one[0].len(), 1);
    assert_eq!(one[0][0].put, Some(2));
    assert!(batch.resident_view().is_none());
}

#[tokio::test]
async fn iid_prefix_borrows_settled_leaf_rows_and_respects_exact_and_attachment_masks() {
    use crate::live::{IndexBatch, LiveIndex, StagedWrite, TableWrite};
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
    use rtdb_format::trie::TrieConfig;
    use rtdb_storage_encoding::{key_id::KeyId, position::{TransactionKey, TxId}, time::EventPosition};
    use rtdb_value::time::Interval;

    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let memory = MemoryBudget::new(1 << 24);
    let table = TableRef::new("app", "prefix");
    let iid = |id| Iid([id; 16]);
    let events = [9, 4, 1, 7, 2, 6, 4, 5, 3].into_iter().enumerate().map(|(ordinal, id)| StoredEvent {
        position: Some(EventPosition { transaction: TxId(1), ordinal: ordinal as u64 }),
        origin: None, entity_key: None, iid: iid(id), system_from: Timestamp(1), commit_position: 0,
        valid_time: Interval::ALL, recency: None,
        operation: if id == 3 { StoredOperation::DELETE } else {
            StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(vec![id])),
                ("_units".into(), Value::list(vec![Value::Binary(vec![id])])),
            ]))
        },
    }).collect::<Vec<_>>();
    let batch = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
    let write = TableWrite::new(StructFields::new(), Some(batch));
    let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) };
    let staged = StagedWrite::new(tx, None, BTreeMap::from([(table.clone(), write)])).unwrap();
    for (log_limit, bytes) in [(1, 3 * 64), (64, 1 << 16)] {
        let live = LiveIndex::new(None, TrieConfig::new(log_limit, 256).unwrap()).apply(&staged).unwrap();
        let snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(live), rtdb_keys::memory::lineage_keys());
        let mut masks = LineageErasures::default();
        masks.erase_through(&table, iid(2), EraseMark { time: Timestamp(2), version: 2, ordinal: 0 });
        let first = snapshot.clone().with_lineage_erasures(Arc::new(masks.clone()));
        let reader = Reader::whole(first, &storage, MemoryBudget::new(bytes));
        let held = reader.iid_prefix(&table, (iid(2), iid(7)), &[], &mut [], 3).await.unwrap();
        assert_eq!(held, [iid(4), iid(5), iid(6)]);
        masks.close_units([KeyId::of(&[4]).0], Timestamp(3));
        let reader = Reader::whole(snapshot.with_lineage_erasures(Arc::new(masks)), &storage, MemoryBudget::new(bytes));
        let held = reader.iid_prefix(&table, (iid(2), iid(7)), &[], &mut [], 3).await.unwrap();
        assert_eq!(held, [iid(5), iid(6), iid(7)]);
    }
}

#[tokio::test]
async fn reader_zone_map_pruning_skips_unreadable_and_out_of_window_pages() {
    use crate::live::LiveIndex;
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication, sealed_under};
    use rtdb_format::{batch::build_event_batch, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory, trie::TrieConfig, zone_map::{ValidTimeRange, ZoneMapFilter, derive_zone_map_salt}};
    use rtdb_format_keys::table_keys::TrieKey;
    use rtdb_ipc::write_file;
    use rtdb_storage_encoding::zone_label::label_bit;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::{id::StatsSeed, object::PhysicalObjectName};
    use rtdb_value::time::Interval;

    let store_backend = rtdb_unit_store::memory::writer();
    let storage = Arc::new(BufferPool::new(store_backend, 8 << 20, rtdb_effects::system::monotonic()));
    let memory = MemoryBudget::new(16 << 20);
    let table = TableRef::new("app", "events");

    let make_ev = |id: u8, valid: (i64, i64), label: &[u8]| StoredEvent {
        position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([id; 16]),
        system_from: Timestamp(10),
        valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::Binary(vec![id])),
            ("label".into(), Value::Binary(label.to_vec())),
        ])),
        recency: None,
    };
    let fields = StructFields::from([
        ("_id".into(), Value::Binary(Vec::new()).logical_type()),
        ("label".into(), Value::Binary(Vec::new()).logical_type()),
    ]);
    let b0 = build_event_batch(&[make_ev(0x10, (100, 200), b"team-x")], Some(fields.clone()), None).unwrap();
    let b1 = build_event_batch(&[make_ev(0x50, (500, 600), b"team-y")], Some(fields), None).unwrap();
    let data_bytes = write_file(&b0.schema(), &[b0.clone(), b1.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

    let unit_salt = [0x44; 32];
    let zm_salt = derive_zone_map_salt(&unit_salt);
    let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
    let l0 = meta_builder.write_leaf(&b0).unwrap();
    let l1 = meta_builder.write_leaf(&b1).unwrap();
    meta_builder.write_iid_branch([Some(l0), Some(l1), None, None]).unwrap();
    let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &unit_salt, Some("label"), &memory).unwrap();
    let meta_bytes = metadata.with_page_directory(&dir).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000002/00".parse().unwrap();
    let data_name = PhysicalObjectName { sequence: 1, ..producer };
    let meta_name = PhysicalObjectName { sequence: 2, ..producer };
    let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
    let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
    let stored_data = storage.object_store().put_unit(&data_unit, &ARROW_FILE, data_bytes.into()).await.unwrap();
    let stored_meta = storage.object_store().put_unit(&meta_unit, &ARROW_FILE, meta_bytes.into()).await.unwrap();

    let trie = CatalogTrie::published(&publication::File {
        data: Some(publication::PhysicalObject {
            name: Some(data_name.history_name().into()),
            sha256: Some(stored_data.sha256.to_vec()),
            length: Some(stored_data.length),
            version: None,
            sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
        }),
        metadata: Some(publication::PhysicalObject {
            name: Some(meta_name.history_name().into()),
            sha256: Some(stored_meta.sha256.to_vec()),
            length: Some(stored_meta.length),
            version: None,
            sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
        }),
        trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()),
        ..Default::default()
    }).unwrap();

    let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
    let tries = TrieCatalog::default().with_live_tries(table.clone(), [trie]).unwrap();
    let live = LiveIndex::new(None, TrieConfig::default());
    let snapshot = Snapshot::new(Arc::new(tries), Arc::new(tables), Arc::new(live), rtdb_keys::memory::lineage_keys());
    let reader = Reader::whole(snapshot, &storage, memory);

    let filter = ZoneMapFilter::unrestricted()
        .with_scope_mask(label_bit(&zm_salt, b"team-y"))
        .with_valid_range(ValidTimeRange::half_open(510, 590).unwrap());
    let mut stats = crate::persisted::page_reader::ZoneMapPruningStats::default();
    let mut iids = Vec::new();
    reader.visit_selected_with_zone_map(
        &table,
        EventSelection::Span(Iid::MIN, Iid::MAX),
        None,
        Some(&filter),
        Some(&mut stats),
        &mut |ev| { iids.push(ev.iid); Ok(()) },
    ).await.unwrap();
    assert_eq!(iids, vec![Iid([0x50; 16])]);
    assert_eq!(stats.pages_considered, 2);
    assert_eq!(stats.pages_skipped, 1);
    assert_eq!(stats.pages_decoded, 1);
}

#[tokio::test]
async fn seek_projected_with_zone_map_matches_unpruned_across_randomized_multi_run_queries() {
    use crate::live::LiveIndex;
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication, sealed_under};
    use rtdb_format::{batch::build_event_batch, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory, trie::TrieConfig, zone_map::{ValidTimeRange, ZoneMapQuery}};
    use rtdb_format_keys::table_keys::TrieKey;
    use rtdb_ipc::write_file;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::{id::StatsSeed, object::PhysicalObjectName, position::TxId, time::EventPosition, key_id::KeyId};
    use {rtdb_storage_encoding::id::{EntityId, TypedRange}, rtdb_value::time::Interval};

    let store_backend = rtdb_unit_store::memory::writer();
    let storage = Arc::new(BufferPool::new(store_backend, 16 << 20, rtdb_effects::system::monotonic()));
    let memory = MemoryBudget::new(32 << 20);
    let table = TableRef::new("app", "orders");
    let lineage = rtdb_keys::memory::lineage_keys();

    let fields = StructFields::from([
        ("_id".into(), Value::Binary(Vec::new()).logical_type()),
        ("_key_prefix".into(), Value::Binary(Vec::new()).logical_type()),
        ("_units".into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
        ("val".into(), Value::I64(0).logical_type()),
    ]);

    let make_row = |place: &[u8], id: &[u8], sys: i64, tx: i64, valid: (i64, i64), unit: &[u8], val: i64| {
        let key = rtdb_storage_encoding::row_key::row_key(place, id);
        let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
        StoredEvent {
            position: Some(EventPosition { transaction: TxId(tx), ordinal: 0 }),
            origin: None,
            commit_position: tx as u32,
            entity_key: None,
            iid,
            system_from: Timestamp(sys),
            valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(key)),
                ("_key_prefix".into(), Value::Binary(place.to_vec())),
                ("_units".into(), Value::List(vec![Value::Binary(unit.to_vec())].into())),
                ("val".into(), Value::I64(val)),
            ])),
            recency: None,
        }
    };

    // Two independently salted RTDBDIR3 runs, 4 pages each (distinct places, valid windows, units).
    let places: [&[u8]; 4] = [b"place-a", b"place-b", b"place-c", b"place-d"];
    let windows: [(i64, i64); 4] = [(100, 200), (300, 400), (500, 600), (700, 800)];
    let units: [&[u8]; 4] = [b"unit-a", b"unit-b", b"unit-c", b"unit-d"];

    let build_run = |run_idx: u64, unit_salt: [u8; 32], tx_base: i64, id_prefix: &[u8]| {
        let storage = Arc::clone(&storage);
        let memory = Arc::clone(&memory);
        let fields = fields.clone();
        let mut page_batches = Vec::new();
        for p in 0..4usize {
            let mut rows = vec![
                make_row(places[p], &[id_prefix, b"-1"].concat(), 10 + tx_base, tx_base, windows[p], units[p], (run_idx as i64) * 100 + p as i64),
                make_row(places[p], &[id_prefix, b"-2"].concat(), 10 + tx_base, tx_base, windows[p], units[p], (run_idx as i64) * 100 + p as i64 + 10),
            ];
            // On Run 1, page 0 also overwrites Run 0's `r0-1` at place-a with a closed-unit candidate (`unit-closed`)
            // to verify Pass-2 history resolution never drops covering redactions!
            if run_idx == 1 && p == 0 {
                rows.push(make_row(places[0], b"r0-1", 50, 50, (100, 200), b"unit-closed", 999));
            }
            // Run 0's `r0-2` holds over [100, 350), and Run 1's page 1, valid from 300, ends it at 300. A window
            // before 300 does not meet that page, yet the slice it answers ends where the page says.
            if run_idx == 0 && p == 0 {
                rows.pop();
                rows.push(make_row(places[0], b"r0-2", 10 + tx_base, tx_base, (100, 350), units[0], 10));
            }
            if run_idx == 1 && p == 1 {
                rows.push(make_row(places[0], b"r0-2", 60, 60, (300, 400), units[1], 998));
            }
            rows.sort_by_key(|e| (e.iid, std::cmp::Reverse(e.system_from)));
            page_batches.push(build_event_batch(&rows, Some(fields.clone()), None).unwrap());
        }
        async move {
            let data_bytes = write_file(&page_batches[0].schema(), &page_batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
            let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
            let leaves: Vec<usize> = page_batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
            meta_builder.write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), Some(leaves[3])]).unwrap();
            let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
            let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &unit_salt, None, &memory).unwrap();
            let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

            let producer: PhysicalObjectName = "~objects/00000000000040008000000000000009/00".parse().unwrap();
            let data_name = PhysicalObjectName { sequence: run_idx * 10 + 1, ..producer };
            let meta_name = PhysicalObjectName { sequence: run_idx * 10 + 2, ..producer };
            let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
            let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
            let stored_data = storage.object_store().put_unit(&data_unit, &ARROW_FILE, data_bytes.into()).await.unwrap();
            let stored_meta = storage.object_store().put_unit(&meta_unit, &rtdb_storage_encoding::page_layout::FIXED, meta_bytes.into()).await.unwrap();

            CatalogTrie::published(&publication::File {
                data: Some(publication::PhysicalObject {
                    name: Some(data_name.history_name().into()),
                    sha256: Some(stored_data.sha256.to_vec()),
                    length: Some(stored_data.length),
                    version: None,
                    sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
                }),
                metadata: Some(publication::PhysicalObject {
                    name: Some(meta_name.history_name().into()),
                    sha256: Some(stored_meta.sha256.to_vec()),
                    length: Some(stored_meta.length),
                    version: None,
                    sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
                }),
                trie_key: Some(TrieKey::l0(Version(run_idx + 1)).unwrap().to_string()),
                run_index: Some(run_index.into()),
                ..Default::default()
            }).unwrap()
        }
    };

    let trie0 = build_run(0, [0x11; 32], 1, b"r0").await;
    let trie1 = build_run(1, [0x22; 32], 2, b"r1").await;

    let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
    let tries = TrieCatalog::default().with_live_tries(table.clone(), [trie0, trie1]).unwrap();
    let live = LiveIndex::new(None, TrieConfig::default());
    let mut erasures = rtdb_fold_core::erasure::LineageErasures::default();
    erasures.close_units([KeyId::of(b"unit-closed").0, KeyId::of(b"unit-d").0], Timestamp(1000));
    let snapshot = Snapshot::new(Arc::new(tries), Arc::new(tables), Arc::new(live), lineage)
        .with_lineage_erasures(Arc::new(erasures));
    let reader = Reader::whole(snapshot, &storage, Arc::clone(&memory));

    let whole = TypedRange::between(&EntityId::Binary(Vec::new()), None).unwrap();
    let seek = KeySeek { range: &whole, reverse: false, wanted: None };

    // Deterministic randomized sweep over 60 place + valid-time queries.
    let mut seed = 0xD1CE_F00D_1234_5678u64;
    let mut next = || -> u64 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        seed
    };

    let mut total_skipped_label = 0u64;
    let mut total_skipped_valid = 0u64;
    let mut total_skipped_erased = 0u64;
    let mut saw_strictly_fewer_pages = false;

    for _ in 0..60 {
        let mut chosen_places = BTreeSet::new();
        let place_mask = (next() % 15) as usize; // 0 = unrestricted, 1..15 = non-empty subset
        if place_mask != 0 {
            for (i, p) in places.iter().enumerate() {
                if (place_mask & (1 << i)) != 0 {
                    chosen_places.insert(p.to_vec());
                }
            }
        }
        let use_valid = (next() % 3) != 0;
        let valid_range = if use_valid {
            let lo = (next() % 900) as i64;
            let hi = lo + (next() % 250) as i64 + 1;
            Some(ValidTimeRange::half_open(lo, hi).unwrap())
        } else {
            None
        };

        let mut zm_query = ZoneMapQuery::unrestricted().with_closed_unit_pruning(true);
        if !chosen_places.is_empty() {
            zm_query = zm_query.with_places(chosen_places.iter().cloned());
        }
        if let Some(vr) = valid_range {
            zm_query = zm_query.with_valid_range(vr);
        }

        let mut stats = crate::persisted::page_reader::ZoneMapPruningStats::default();
        let pruned = reader
            .seek_with_zone_map(
                &table, &[seek], &|_| true, SeekVersions::Visible, None, Some(&zm_query), Some(&mut stats), &mut |_| Ok(()),
            )
            .await
            .unwrap();
        let unpruned = reader
            .seek_with_zone_map(
                &table, &[seek], &|_| true, SeekVersions::Visible, None, None, None, &mut |_| Ok(()),
            )
            .await
            .unwrap();

        // Filter both results by the exact predicate (place + valid-time overlap) and compare bit-for-bit.
        let normalize = |entries: Vec<(EntityId, Vec<StoredEvent>)>| -> BTreeMap<Vec<u8>, Vec<(i64, i64, EventOp)>> {
            let mut out = BTreeMap::new();
            for (id, events) in entries {
                let EntityId::Binary(key) = id else { continue };
                let (place, _) = rtdb_storage_encoding::row_key::split_key(&key).unwrap();
                if !chosen_places.is_empty() && !chosen_places.contains(&place) {
                    continue;
                }
                // The slices a read answers: what no newer version covers, with its whole extent.
                let mut covered = rtdb_storage_encoding::valid_coverage::ValidCoverage::new();
                let mut matching = Vec::<(i64, i64, EventOp)>::new();
                for ev in events {
                    let (lo, hi) = (ev.valid_time.lower().0, ev.valid_time.upper().0);
                    matching.extend(covered.uncovered(lo, hi).into_iter()
                        .filter(|&(from, to)| valid_range.is_none_or(|vr| vr.from < to && from < vr.to))
                        .map(|(from, to)| (from, to, ev.header().op)));
                    covered.cover(lo, hi);
                }
                if !matching.is_empty() {
                    out.insert(key, matching);
                }
            }
            out
        };

        let pruned_norm = normalize(pruned.entries.into_iter().next().unwrap());
        let unpruned_norm = normalize(unpruned.entries.into_iter().next().unwrap());
        assert_eq!(pruned_norm, unpruned_norm, "pruned seek must match unpruned bit-for-bit (0 false negatives, 0 shadowing leaks)");

        total_skipped_label += stats.pages_skipped_label;
        total_skipped_valid += stats.pages_skipped_valid_time;
        total_skipped_erased += stats.pages_skipped_erased;
        if pruned.work.pages < unpruned.work.pages {
            saw_strictly_fewer_pages = true;
        }
    }

    assert!(total_skipped_label > 0, "expected place zone-map pruning");
    assert!(total_skipped_valid > 0, "expected valid-time zone-map pruning");
    assert!(total_skipped_erased > 0, "expected closed-unit zone-map pruning");
    assert!(saw_strictly_fewer_pages, "expected fewer decoded pages with zone-map pruning");
}

#[tokio::test]
async fn seek_with_zone_map_async_prefetch_accelerates_cold_scans_and_stops_on_limit_and_zone_maps() {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use crate::live::LiveIndex;
    use crate::persisted::page_reader::{
        DEFAULT_PREFETCH_LOOKAHEAD_PAGES, PageReader, PrefetchConfig,
        zone_map_tests::DelayedCountingBlobStore,
    };
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication, sealed_under};
    use rtdb_format::{batch::build_event_batch, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory, trie::TrieConfig, zone_map::{ValidTimeRange, ZoneMapQuery}};
    use rtdb_format_keys::table_keys::TrieKey;
    use rtdb_ipc::write_file;
    use rtdb_unit_store::memory::MemoryUnits;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::{id::StatsSeed, object::PhysicalObjectName, position::TxId, time::EventPosition};
    use {rtdb_storage_encoding::id::{EntityId, TypedRange}, rtdb_value::time::Interval};

    const NUM_PAGES: usize = 16;
    const PAGE_DELAY: Duration = Duration::from_millis(10);

    let units = MemoryUnits::new();
    let memory = MemoryBudget::new(32 << 20);
    let table = TableRef::new("app", "ordered_events");
    let lineage = rtdb_keys::memory::lineage_keys();

    let fields = StructFields::from([
        ("_id".into(), Value::Binary(Vec::new()).logical_type()),
        ("val".into(), Value::I64(0).logical_type()),
    ]);

    let mut page_batches = Vec::with_capacity(NUM_PAGES);
    for p in 0..NUM_PAGES {
        let key = format!("row-{p:02}").into_bytes();
        let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
        let lo = (p as i64) * 100 + 10;
        let hi = lo + 50;
        let ev = StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: p as u64 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid,
            system_from: Timestamp(10),
            valid_time: Interval::new(Timestamp(lo), Timestamp(hi)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(key)),
                ("val".into(), Value::I64(p as i64)),
            ])),
            recency: None,
        };
        page_batches.push(build_event_batch(&[ev], Some(fields.clone()), None).unwrap());
    }

    let data_bytes = write_file(&page_batches[0].schema(), &page_batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
    let leaves: Vec<usize> = page_batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
    let mut sub_branches = [None; 4];
    for g in 0..4usize {
        sub_branches[g] = Some(meta_builder.write_iid_branch([
            Some(leaves[g * 4]),
            Some(leaves[g * 4 + 1]),
            Some(leaves[g * 4 + 2]),
            Some(leaves[g * 4 + 3]),
        ]).unwrap());
    }
    meta_builder.write_iid_branch(sub_branches).unwrap();
    let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x88; 32], None, &memory).unwrap();
    let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000010/00".parse().unwrap();
    let data_name = PhysicalObjectName { sequence: 1, ..producer };
    let meta_name = PhysicalObjectName { sequence: 2, ..producer };
    let data_key = ObjectKey::new(data_name.to_string()).unwrap();
    let meta_key = ObjectKey::new(meta_name.to_string()).unwrap();
    let stored_data = units.writer().put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data_bytes.into()).await.unwrap();
    let stored_meta = units.writer().put_unit(&UnitName::new(meta_key).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, meta_bytes.into()).await.unwrap();

    let trie = CatalogTrie::published(&publication::File {
        data: Some(publication::PhysicalObject {
            name: Some(data_name.history_name().into()),
            sha256: Some(stored_data.sha256.to_vec()),
            length: Some(stored_data.length),
            version: None,
            sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
        }),
        metadata: Some(publication::PhysicalObject {
            name: Some(meta_name.history_name().into()),
            sha256: Some(stored_meta.sha256.to_vec()),
            length: Some(stored_meta.length),
            version: None,
            sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
        }),
        trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()),
        run_index: Some(run_index.into()),
        ..Default::default()
    }).unwrap();

    let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
    let tries = TrieCatalog::default().with_live_tries(table.clone(), [trie]).unwrap();
    let live = LiveIndex::new(None, TrieConfig::default());
    let lineage_for_iid = lineage.clone();
    let snapshot = Snapshot::new(Arc::new(tries), Arc::new(tables), Arc::new(live), lineage);
    let snapshot_for_iid = snapshot.clone();

    let make_delayed_pool = || {
        let data_reads = Arc::new(AtomicU64::new(0));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let store = Arc::new(units.reader(|inner| {
            Arc::new(DelayedCountingBlobStore {
                inner,
                data_key: data_key.clone(),
                delay: PAGE_DELAY,
                data_reads: Arc::clone(&data_reads),
                in_flight: Arc::clone(&in_flight),
                max_in_flight: Arc::clone(&max_in_flight),
                read_ranges: Arc::new(parking_lot::Mutex::new(Vec::new())),
            })
        }));
        (Arc::new(BufferPool::new(store, 16 << 20, rtdb_effects::system::monotonic())), data_reads, max_in_flight)
    };

    let whole = TypedRange::between(&EntityId::Binary(Vec::new()), None).unwrap();
    let full_seek = KeySeek { range: &whole, reverse: false, wanted: None };

    // 1. Serial baseline.
    let (serial_pool, serial_reads, serial_max_conc) = make_delayed_pool();
    let serial_reader = Reader::whole(snapshot.clone(), &serial_pool, Arc::clone(&memory))
        .with_prefetch(PrefetchConfig::serial());
    let t0 = Instant::now();
    let serial_res = serial_reader
        .seek_with_zone_map(&table, &[full_seek], &|_| true, SeekVersions::Visible, None, None, None, &mut |_| Ok(()))
        .await
        .unwrap();
    let serial_elapsed = t0.elapsed();
    assert_eq!(serial_res.entries[0].len(), NUM_PAGES);
    assert_eq!(serial_max_conc.load(Ordering::SeqCst), 1);
    let reads_per_page = serial_reads.load(Ordering::SeqCst) / (2 * NUM_PAGES as u64);
    assert!(reads_per_page >= 1);

    // 2. Bounded parallel lookahead prefetch: >= 3x faster & bit-for-bit identical ordered results!
    let (prefetch_pool, prefetch_reads, prefetch_max_conc) = make_delayed_pool();
    let prefetch_reader = Reader::whole(snapshot.clone(), &prefetch_pool, Arc::clone(&memory))
        .with_prefetch(PrefetchConfig::default());
    let t1 = Instant::now();
    let prefetch_res = prefetch_reader
        .seek_with_zone_map(&table, &[full_seek], &|_| true, SeekVersions::Visible, None, None, None, &mut |_| Ok(()))
        .await
        .unwrap();
    let prefetch_elapsed = t1.elapsed();
    assert_eq!(prefetch_res.entries, serial_res.entries, "prefetched seek must match serial bit-for-bit");
    let peak = prefetch_max_conc.load(Ordering::SeqCst);
    assert!(peak >= 4 && peak <= DEFAULT_PREFETCH_LOOKAHEAD_PAGES, "expected bounded concurrency in 4..=6, got {peak}");
    assert!(
        serial_elapsed >= prefetch_elapsed.saturating_mul(3),
        "expected >= 3x speedup on seek: serial={serial_elapsed:?}, prefetch={prefetch_elapsed:?}",
    );

    // 2b. Warm repeat seek hits DecodedBatchCache with 0 extra object-store reads and 0 extra decodes!
    let reads_before_warm = prefetch_reads.load(Ordering::SeqCst);
    let decodes_before_warm = PageReader::page_decodes(&prefetch_pool);
    let warm_res = prefetch_reader
        .seek_with_zone_map(&table, &[full_seek], &|_| true, SeekVersions::Visible, None, None, None, &mut |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(warm_res.entries, serial_res.entries);
    assert_eq!(prefetch_reads.load(Ordering::SeqCst), reads_before_warm, "warm seek must hit decoded cache with 0 blob reads");
    assert_eq!(PageReader::page_decodes(&prefetch_pool), decodes_before_warm, "warm seek must perform 0 repeat decodes");

    // 3. Zone-map-pruned seek skips 12 pages with ZERO prefetches on pruned pages!
    let (pruned_pool, pruned_reads, _) = make_delayed_pool();
    let pruned_reader = Reader::whole(snapshot.clone(), &pruned_pool, Arc::clone(&memory))
        .with_prefetch(PrefetchConfig::default());
    let zm_query = ZoneMapQuery::unrestricted()
        .with_valid_range(ValidTimeRange::half_open(410, 760).unwrap());
    let mut stats = crate::persisted::page_reader::ZoneMapPruningStats::default();
    let pruned_res = pruned_reader
        .seek_with_zone_map(&table, &[full_seek], &|_| true, SeekVersions::Visible, None, Some(&zm_query), Some(&mut stats), &mut |_| Ok(()))
        .await
        .unwrap();
    assert!(pruned_res.exhausted);
    assert_eq!(pruned_res.entries[0].len(), 4);
    assert_eq!(stats.pages_skipped_valid_time, 12);
    // 4 surviving pages read in Pass 1 (projected `_id`) + 4 in Pass 2 (full history) = 8 page fetches, 0 for the 12 pruned pages!
    assert_eq!(pruned_reads.load(Ordering::SeqCst), 8 * reads_per_page, "pruned pages must never be prefetched in seek");

    // 4. LIMIT 1 early exit (`wanted: Some(1)`) stops promptly and never touches pages past initial ramp-up window!
    let (limit_pool, limit_reads, _) = make_delayed_pool();
    let limit_reader = Reader::whole(snapshot, &limit_pool, Arc::clone(&memory))
        .with_prefetch(PrefetchConfig::default());
    let limit_seek = KeySeek { range: &whole, reverse: false, wanted: Some(1) };
    let t_limit = Instant::now();
    let limit_res = limit_reader
        .seek_with_zone_map(&table, &[limit_seek], &|_| true, SeekVersions::Visible, None, None, None, &mut |_| Ok(()))
        .await
        .unwrap();
    let limit_elapsed = t_limit.elapsed();
    assert!(!limit_res.exhausted);
    assert_eq!(limit_res.entries[0].len(), 1);
    assert_eq!(limit_res.entries[0][0].0, EntityId::Binary(b"row-00".to_vec()));
    assert!(
        limit_reads.load(Ordering::SeqCst) <= 4 * reads_per_page,
        "LIMIT 1 early exit must not prefetch past initial ramp-up window (got {} reads)",
        limit_reads.load(Ordering::SeqCst),
    );
    assert!(
        limit_elapsed < serial_elapsed / 3,
        "LIMIT 1 seek must exit promptly: limit={limit_elapsed:?}, serial={serial_elapsed:?}",
    );

    // 5. Direct batched IID lookup skips Pass-1 `_id` nomination and reads each page at most once!
    let (iid_pool, iid_reads, _) = make_delayed_pool();
    let iid_reader = Reader::whole(snapshot_for_iid, &iid_pool, Arc::clone(&memory))
        .with_prefetch(PrefetchConfig::default());
    let mut all_iids: Vec<Iid> = (0..NUM_PAGES)
        .map(|p| lineage_for_iid.table(&table).of(&EntityId::Binary(format!("row-{p:02}").into_bytes())))
        .collect();
    all_iids.sort();
    all_iids.dedup();
    let mut iid_stats = crate::persisted::page_reader::ZoneMapPruningStats::default();
    let open = iid_reader.projection(&table, &|ev| Ok(Some(ev.header().iid)));
    let (iid_histories, iid_work) = iid_reader
        .seek_iids_projecting_with_zone_map(
            &table,
            &all_iids,
            Some(&["_id".to_owned(), "val".to_owned()]),
            SeekVersions::Visible,
            &open,
            None,
            Some(&mut iid_stats),
            &mut |_| Ok(()),
        )
        .await
        .unwrap();
    assert_eq!(iid_histories.len(), NUM_PAGES);
    assert!(iid_histories.iter().all(|h| h.len() == 1));
    assert_eq!(iid_work.pages, NUM_PAGES as u64);
    assert_eq!(iid_work.versions, NUM_PAGES as u64);
    for (history, iid) in iid_histories.iter().zip(&all_iids) {
        assert_eq!(history[0].put, Some(*iid));
    }
    assert_eq!(iid_stats.pages_decoded, NUM_PAGES as u64);
    assert_eq!(
        iid_reads.load(Ordering::SeqCst),
        NUM_PAGES as u64 * reads_per_page,
        "direct IID seek must read each persisted page once with 0 Pass-1 scans",
    );
}

#[tokio::test]
async fn seek_projecting_prunes_point_reads_by_iid_and_membership_and_scans_interleaved_prefixes() {
    use crate::live::LiveIndex;
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication, sealed_under};
    use rtdb_format::{batch::build_event_batch, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory, trie::TrieConfig};
    use rtdb_format_keys::table_keys::TrieKey;
    use rtdb_ipc::write_file;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::{
        id::StatsSeed,
        index_key::successor,
        object::PhysicalObjectName,
        row_key::row_key,
        position::TxId,
        time::EventPosition,
    };
    use {rtdb_storage_encoding::id::{EntityId, TypedRange}, rtdb_value::time::Interval};

    let store_backend = rtdb_unit_store::memory::writer();
    let storage = Arc::new(BufferPool::new(store_backend, 32 << 20, rtdb_effects::system::monotonic()));
    let memory = MemoryBudget::new(64 << 20);
    let table = TableRef::new("app", "bench_records");
    let lineage = rtdb_keys::memory::lineage_keys();
    let place = b"default";

    let fields = StructFields::from([
        ("_id".into(), Value::Binary(Vec::new()).logical_type()),
        ("seq".into(), Value::I64(0).logical_type()),
    ]);

    let mut buckets: [Vec<StoredEvent>; 4] = Default::default();
    let mut all_keys = Vec::with_capacity(2500);
    let mut u2_keys = Vec::with_capacity(1500);

    for i in 0..1000usize {
        let id = format!("bench/u1/{i:04}").into_bytes();
        let key = row_key(place, &id);
        let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
        let bucket = usize::from(rtdb_format::trie::base4_bucket(&iid.0, 0).unwrap());
        all_keys.push((key.clone(), i as i64));
        buckets[bucket].push(StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: i as u64 }),
            origin: None,
            commit_position: 1,
            entity_key: None,
            iid,
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(key)),
                ("seq".into(), Value::I64(i as i64)),
            ])),
            recency: None,
        });
    }
    for i in 0..1500usize {
        let id = format!("bench/u2/{i:04}").into_bytes();
        let key = row_key(place, &id);
        let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
        let bucket = usize::from(rtdb_format::trie::base4_bucket(&iid.0, 0).unwrap());
        let seq = (1000 + i) as i64;
        all_keys.push((key.clone(), seq));
        u2_keys.push(key.clone());
        buckets[bucket].push(StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: seq as u64 }),
            origin: None,
            commit_position: 1,
            entity_key: None,
            iid,
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(key)),
                ("seq".into(), Value::I64(seq)),
            ])),
            recency: None,
        });
    }

    let mut page_batches = Vec::with_capacity(4);
    for bucket in &mut buckets {
        assert!(!bucket.is_empty());
        bucket.sort_by_key(|ev| ev.iid);
        page_batches.push(build_event_batch(bucket, Some(fields.clone()), None).unwrap());
    }
    let data_bytes = write_file(&page_batches[0].schema(), &page_batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
    let leaves: Vec<usize> = page_batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
    meta_builder
        .write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), Some(leaves[3])])
        .unwrap();
    let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x33; 32], None, &memory).unwrap();
    let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000019/00".parse().unwrap();
    let data_name = PhysicalObjectName { sequence: 1, ..producer };
    let meta_name = PhysicalObjectName { sequence: 2, ..producer };
    let stored_data = storage
        .object_store()
        .put_unit(&UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap(), &ARROW_FILE, data_bytes.into())
        .await
        .unwrap();
    let stored_meta = storage
        .object_store()
        .put_unit(&UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, meta_bytes.into())
        .await
        .unwrap();
    let trie = CatalogTrie::published(&publication::File {
        data: Some(publication::PhysicalObject {
            name: Some(data_name.history_name().into()),
            sha256: Some(stored_data.sha256.to_vec()),
            length: Some(stored_data.length),
            version: None,
            sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
        }),
        metadata: Some(publication::PhysicalObject {
            name: Some(meta_name.history_name().into()),
            sha256: Some(stored_meta.sha256.to_vec()),
            length: Some(stored_meta.length),
            version: None,
            sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
        }),
        trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()),
        run_index: Some(run_index.into()),
        ..Default::default()
    })
    .unwrap();

    let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
    let tries = TrieCatalog::default().with_live_tries(table.clone(), [trie]).unwrap();
    let live = LiveIndex::new(None, TrieConfig::default());
    let tries = Arc::new(tries);
    let live = Arc::new(live);
    let incomplete = Snapshot::new(Arc::clone(&tries), Arc::default(), Arc::clone(&live), lineage.clone());
    let reader = Reader::whole(incomplete, &storage, Arc::clone(&memory));
    let open = reader.projection(&table, &|_| Ok(Some(())));
    let result = reader.seek_iids_projecting_with_zone_map(
        &table, &[Iid::MIN], None, SeekVersions::Visible, &open, None, None, &mut |_| Ok(()),
    ).await;
    assert_eq!(result.err().unwrap().code, crate::errors::CORRUPT_PAGE);

    let snapshot = Snapshot::new(tries, Arc::new(tables), live, lineage);

    {
        let ids = buckets.iter().flatten().map(|event| event.iid).collect::<Vec<_>>();
        let reader = Reader::whole(snapshot.clone(), &storage, Arc::clone(&memory));
        let files = reader.history_files(&table).unwrap();
        let mut keyed = reader.open_history_files(&table, &files).await.unwrap();
        for (lo, hi, wanted) in [(17, 39, 7), (1199, 1299, 128), (2499, 2499, 1), (0, 2499, 0)] {
            let held = reader.iid_prefix(&table, (ids[lo], ids[hi]), &files, &mut keyed, wanted).await.unwrap();
            assert_eq!(held, &ids[lo..(lo + wanted).min(hi + 1)]);
        }
    }

    // Cold point reads across every IID bucket decode at most 1 leaf page.
    for (key, _) in all_keys.iter().step_by(61) {
        storage.budget().clear_decoded_cache();
        let (observed, io) = storage.observe_io();
        let reader = Reader::whole(snapshot.clone(), &observed, Arc::clone(&memory));
        let mut hi = key.clone();
        hi.push(0);
        let range = TypedRange::between(&EntityId::Binary(key.clone()), Some(&EntityId::Binary(hi))).unwrap();
        let seek = KeySeek { range: &range, reverse: false, wanted: Some(1) };
        let mut allowance = RowWindowAllowance::new(std::num::NonZeroUsize::MIN);
        let open = reader.projection(&table, &|_| Ok(Some(())));
        let res = reader
            .seek_projecting_with_zone_map(
                &table, &[seek], &|events| !events.is_empty(), SeekVersions::Visible,
                Some(&mut allowance), &open, None, None, &mut |_| Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(res.entries[0].len(), 1);
        assert_eq!(res.entries[0][0].0, EntityId::Binary(key.clone()));
        assert_eq!(res.work.pages, 1);
        assert_eq!(io.page_decodes(), 1);
    }

    // Missing point keys decode 0 leaf pages.
    storage.budget().clear_decoded_cache();
    let (observed, io) = storage.observe_io();
    let reader = Reader::whole(snapshot.clone(), &observed, Arc::clone(&memory));
    for i in 0..64usize {
        let key = row_key(place, format!("bench/u2/missing-{i:04}").as_bytes());
        let mut hi = key.clone();
        hi.push(0);
        let range = TypedRange::between(&EntityId::Binary(key), Some(&EntityId::Binary(hi))).unwrap();
        let seek = KeySeek { range: &range, reverse: false, wanted: Some(1) };
        let mut allowance = RowWindowAllowance::new(std::num::NonZeroUsize::MIN);
        let open = reader.projection(&table, &|_| Ok(Some(())));
        let res = reader
            .seek_projecting_with_zone_map(
                &table, &[seek], &|events| !events.is_empty(), SeekVersions::Visible,
                Some(&mut allowance), &open, None, None, &mut |_| Ok(()),
            )
            .await
            .unwrap();
        assert!(res.entries[0].is_empty());
        assert_eq!(res.work.pages, 0);
    }
    assert_eq!(io.page_decodes(), 0);

    // Forward and reverse limit=256 prefix scans over bench/u2/ return all 1,500 rows.
    let prefix_lo = row_key(place, b"bench/u2/");
    let prefix_hi = successor(&prefix_lo);
    for reverse in [false, true] {
        let mut got = Vec::new();
        let mut lo = prefix_lo.clone();
        let mut hi = prefix_hi.clone();
        loop {
            if !hi.is_empty() && lo >= hi { break; }
            let range = TypedRange::between(&EntityId::Binary(lo.clone()), Some(&EntityId::Binary(hi.clone()))).unwrap();
            let seek = KeySeek { range: &range, reverse, wanted: Some(256) };
            let mut allowance = RowWindowAllowance::new(std::num::NonZeroUsize::new(256).unwrap());
            let reader = Reader::whole(snapshot.clone(), &storage, Arc::clone(&memory));
            let open = reader.projection(&table, &|_| Ok(Some(())));
            let res = reader
                .seek_projecting_with_zone_map(
                    &table, &[seek], &|events| !events.is_empty(), SeekVersions::Visible,
                    Some(&mut allowance), &open, None, None, &mut |_| Ok(()),
                )
                .await
                .unwrap();
            let page = &res.entries[0];
            assert_eq!(res.exhausted, got.len() + page.len() == u2_keys.len());
            for (id, _) in page {
                let EntityId::Binary(k) = id else { panic!("expected binary id") };
                got.push(k.clone());
            }
            if res.exhausted { break; }
            assert_eq!(page.len(), 256);
            let last = got.last().unwrap().clone();
            if reverse {
                hi = last;
            } else {
                lo = last;
                lo.push(0);
            }
        }
        let mut expected = u2_keys.clone();
        if reverse { expected.reverse(); }
        assert_eq!(got, expected);
    }
}
