use rtdb_index::section::Summary;
use rtdb_storage_encoding::index_key::prefix_range;

use super::*;

#[test]
fn only_a_recorded_earlier_row_position_can_exclude_a_file_without_sections() {
    use rtdb_catalog::proto::publication;
    use rtdb_storage_encoding::object::PhysicalObjectName;

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
    let object = |sequence| Some(publication::PhysicalObject {
        name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
        length: Some(8),
        ..Default::default()
    });
    let file = |last: Option<u64>| CatalogTrie::published(&publication::File {
        data: object(1), metadata: object(2), trie_key: Some("l01-rc-b05".into()),
        summary: Some(publication::Summary {
            positions: last.map(|last| publication::PositionRange { first: Some(1), last: Some(last) }),
            ..Default::default()
        }),
        ..Default::default()
    }).unwrap();
    let key = SectionKey { table: TableRef::new("public", "docs"), identity: [1; 32], generation: 4 };

    assert!(matches!(file_section(&file(None), &key), FileSection::Missing));
    assert!(matches!(file_section(&file(Some(4)), &key), FileSection::Missing));
    assert!(matches!(file_section(&file(Some(3)), &key), FileSection::Predates));
}

#[test]
fn offloaded_runs_are_covered_exactly_where_their_manifest_records_the_key() {
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_catalog::{ColdArchiveRoot, ColdManifestSummary, TableCatalog, TrieCatalog};
    use rtdb_storage_encoding::coord::Version;
    use rtdb_value::timestamp::Timestamp;

    let table = TableRef::new("public", "docs");
    let summary = |name: &str, through: u64, sections: Vec<([u8; 32], u64)>| ColdManifestSummary {
        manifest_sha256: [7; 32], manifest_key: ObjectKey::new(format!("tables/1/cold/{name}.rcm")).unwrap(),
        min_system_from: Timestamp(1), max_system_from: Timestamp(2), min_recency: Timestamp(2), max_recency: Timestamp(3),
        run_count: 3, byte_len: 1024, erase_settled_through: Version(0), compartment: None, max_through: rtdb_catalog::RunsThrough(Version(through)),
        sections,
    };
    let mut root = ColdArchiveRoot::default();
    root.push_summary(summary("old", 3, Vec::new())).unwrap();
    root.push_summary(summary("new", 9, Vec::new())).unwrap();
    root.push_summary(summary("sectioned", 9, vec![([1; 32], 4)])).unwrap();
    let snapshot = Snapshot::new(
        Arc::new(TrieCatalog::default().with_cold_archive(table.clone(), root).unwrap()),
        Arc::new(TableCatalog::default().with_entries_for([table.clone()]).unwrap()),
        Arc::new(crate::live::LiveIndex::new(None, rtdb_format::trie::TrieConfig::default())),
        rtdb_keys::memory::lineage_keys(),
    );
    let key = SectionKey { table: table.clone(), identity: [1; 32], generation: 4 };

    assert_eq!(cold_unsectioned(&snapshot, &key), 3, "only the unsectioned manifest reaching the generation owes its section");
    assert_eq!(cold_sectioned(&snapshot, &key), 3, "a manifest recording the key covers its runs where they lie");
    let coverage = section_coverage(&snapshot, &key, 9);
    assert!(coverage.missing >= 3 && coverage.held >= 3 && !coverage.complete());
    let other = SectionKey { identity: [2; 32], ..key.clone() };
    assert_eq!(cold_unsectioned(&snapshot, &other), 6, "a manifest records only the keys its runs carry");
    assert_eq!(cold_unsectioned(&snapshot, &SectionKey { generation: 10, ..key }), 0);
}

#[test]
fn missing_and_damaged_sections_are_repairable_under_the_read_view() {
    assert!(repairable(&StorageError::MissingObject("section".into())));
    assert!(repairable(&StorageError::CorruptUnit { key: "section".into(), reason: "bad digest".into() }));
    assert!(!repairable(&StorageError::ErasedUnderView));
    assert!(!repairable(&StorageError::PermissionDenied { key: "section".into(), message: "no read access".into() }));
}

/// A missing section uncovers the index, and an answer of no owner covers nothing, whatever sections it counts.
#[test]
fn a_missing_section_uncovers_the_index_and_an_empty_answer_covers_nothing() {
    let covered = SectionCoverage { held: 2, missing: 0, owners: 1, stalled: None };
    let lacking = SectionCoverage { held: 0, missing: 1, owners: 1, stalled: None };
    assert!(covered.complete());
    assert!(!lacking.complete());
    assert!(!SectionCoverage { held: 9, missing: 0, owners: 0, stalled: None }.complete(), "sections counted by no owner prove nothing");
}

fn entry(key: &[u8], iid: u8, at: u64, sign: Sign) -> SignedEntry {
    SignedEntry {
        key: key.to_vec(), version: VersionId { iid: [iid; 16], system_from: i64::from(iid), version: 0, ordinal: 0 }, at,
        time: i64::try_from(at).unwrap_or(i64::MAX), sign,
        payload: Vec::new(), summary: Summary { rows: 1, length: 0, sums: Vec::new() },
    }
}

#[test]
fn an_exact_fork_cap_keeps_the_earlier_sign_at_a_shared_commit_time() {
    let earlier = SignedEntry { time: 20, ..entry(b"row", 1, 2, Sign::Plus) };
    let later = SignedEntry { at: 3, sign: Sign::Minus, ..earlier.clone() };
    let section = Section::new(vec![earlier.clone(), later]);
    let cap = ForkCap { at: 3, position: 2, system_time: Timestamp(20), valid_time: None };
    assert_eq!(capped(section, Some(cap)).entries(), &[earlier]);
}

#[test]
fn inherited_occupancy_keeps_only_puts_starting_by_the_fork_cut() {
    use rtdb_index::occupancy;

    let key = occupancy::key(TableRef::new("app", "places"));
    let post = |place: &[u8], at, from| {
        let version = VersionId { iid: [1; 16], system_from: 20, version: at, ordinal: 0 };
        occupancy::posting(place, version, at, from, [])
    };
    let cap = ForkCap { at: 5, position: 3, system_time: Timestamp(20), valid_time: Some(Timestamp(100)) };
    let before = post(b"a", 1, -7);
    let boundary = post(b"b", 2, 100);
    let future = post(b"c", 3, 101);
    let bytes = Section::new(vec![before.clone(), boundary.clone(), future.clone(), post(b"d", 4, 0)]).encode();
    let inherited = cap_run(Section::decode(&bytes).unwrap(), &key, Some(cap)).unwrap();
    assert_eq!(inherited.entries(), &[before, boundary]);
    let unbounded = ForkCap { valid_time: None, ..cap };
    let all = cap_run(Section::decode(&bytes).unwrap(), &key, Some(unbounded)).unwrap();
    assert_eq!(all.entries().last(), Some(&future));
    let broken = SignedEntry { payload: Vec::new(), ..future };
    assert!(cap_run(Section::new(vec![broken]), &key, Some(cap)).is_err());
}

#[test]
fn a_bitemporal_fork_cap_filters_temporal_index_entries_on_both_axes() {
    use rtdb_index::section::ValidSlice;

    let temporal = |iid: u8, at: u64, sys: i64, vt_from: i64, vt_to: i64| {
        let version = VersionId { iid: [iid; 16], system_from: sys, version: at, ordinal: 0 };
        let mut key = b"idx".to_vec();
        version.encode(&mut key);
        ValidSlice { from: vt_from, to: vt_to }.append(&mut key);
        SignedEntry {
            key,
            version,
            at,
            time: sys,
            sign: Sign::Plus,
            payload: 0i64.to_be_bytes().to_vec(),
            summary: Summary { rows: 1, length: 0, sums: Vec::new() },
        }
    };
    let kept = temporal(1, 2, 20, 10, 50);
    let past_valid = temporal(2, 2, 20, 101, 200);
    let past_sys = temporal(3, 4, 25, 10, 50);
    let section = Section::new(vec![kept.clone(), past_valid, past_sys]);
    let cap = ForkCap { at: 5, position: 3, system_time: Timestamp(20), valid_time: Some(Timestamp(100)) };
    assert_eq!(capped(section, Some(cap)).entries(), &[kept]);

    let inherited = temporal(4, 1, 10, 70, 130);
    let retraction = SignedEntry { at: 2, time: 20, sign: Sign::Minus, ..inherited.clone() };
    let section = capped(Section::new(vec![inherited, retraction]), Some(cap));
    let sections = [section];
    let mask = rtdb_index::section::EraseMask::default();
    let range = (Vec::new(), Vec::new());
    let at = |from| ValidSlice { from, to: from + 1 };
    let read = |cut| rtdb_index::section::IndexRead::new(&sections, cut, &mask);
    assert_eq!(read(1).scan_valid(&range, at(100), -1).count(), 1);
    assert_eq!(read(1).scan_valid(&range, at(101), -1).count(), 0);
    assert_eq!(read(2).scan_valid(&range, at(100), -1).count(), 0);
    assert_eq!(read(2).summary_valid(&range, at(101), -1).rows, 0);
    for entry in sections[0].entries() {
        assert_eq!(entry.temporal_bounds(), Some((ValidSlice { from: 70, to: 101 }, 0)));
    }
}

#[tokio::test]
async fn a_unit_mask_excludes_both_signs_of_only_the_matching_version() {
    use crate::live::{IndexBatch, LiveIndex, LiveTable, TableWrite};
    use rtdb_format::{event::StoredOperation, trie::TrieConfig};
    use rtdb_storage_encoding::{position::{TransactionKey, TxId}, key_id::KeyId};
    use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

    let memory = MemoryBudget::new(1 << 24);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let table = TableRef::new("app", "rows");
    let put = |at, unit: &[u8]| StoredEvent {
        position: None, origin: None, entity_key: None, commit_position: 0, iid: Iid([1; 16]), system_from: Timestamp(at),
        valid_time: Interval::ALL, recency: None, operation: StoredOperation::Put(StructFields::from([
            (rtdb_schema::model::UNITS.into(), Value::list(vec![Value::Binary(unit.to_vec())])),
        ])),
    };
    let closed = put(1, b"closed");
    let kept = put(2, b"kept");
    let mut segment = LiveTable::new(table.clone(), TrieConfig::default());
    for event in [&closed, &kept] {
        let rows = IndexBatch::copy_events(std::slice::from_ref(event), &StructFields::new(), &memory).unwrap();
        segment = segment.append(&TableWrite::new(StructFields::new(), Some(rows)), event.system_from).unwrap();
    }
    let snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(LiveIndex::new(None, TrieConfig::default())),
        rtdb_keys::memory::lineage_keys()).with_transaction_segments(
            TransactionKey { tx_id: TxId(3), system_time: Timestamp(3) },
            &BTreeMap::from([(table.clone(), Arc::new(segment))]),
        ).unwrap();
    let mut masks = LineageErasures::default();
    masks.close_units([KeyId::of(b"closed").0], Timestamp(40));
    let snapshot = snapshot.with_lineage_erasures(Arc::new(masks));
    let hidden = derive::version_of(&closed);
    let redacted = SignedEntry { version: hidden, ..entry(b"hidden", 1, 1, Sign::Plus) };
    let retraction = SignedEntry { version: hidden, ..entry(b"hidden", 1, 3, Sign::Minus) };
    let mut assertion = entry(b"kept", 1, 2, Sign::Plus);
    assertion.version = derive::version_of(&kept);
    let sections = [Section::new(vec![redacted, assertion.clone()]), Section::new(vec![retraction])];
    let files = SectionFiles { hot: snapshot.trie_entries(&table).unwrap(), cold: Vec::new() };
    for cut in [2, 3] {
        let mask = section_mask(&snapshot, &storage, &table, &files, &sections, cut, &memory, &mut Admission::read(&memory).unwrap())
            .await.unwrap();
        assert!(mask.hides(&hidden));
        let found = IndexRead::new(&sections, cut, &mask).entries(&(Vec::new(), Vec::new()), rtdb_index::section::ScanDirection::Forward)
            .cloned().collect::<Vec<_>>();
        assert_eq!(found, [assertion.clone()]);
    }
}

#[test]
fn a_head_section_keeps_entries_in_key_order_and_cuts_to_a_range() {
    let head = HeadSection::default()
        .applied(&[entry(b"b1", 1, 3, Sign::Plus), entry(b"a1", 2, 3, Sign::Plus)])
        .applied(&[entry(b"b1", 1, 4, Sign::Minus), entry(b"b2", 3, 4, Sign::Plus)]);
    assert_eq!(head.len(), 4);
    let keys = |section: Section| section.entries().iter().map(|entry| entry.key.clone()).collect::<Vec<_>>();
    assert_eq!(keys(head.section()), [b"a1".to_vec(), b"b1".to_vec(), b"b1".to_vec(), b"b2".to_vec()]);
    assert_eq!(keys(head.within(&prefix_range(b"b".to_vec()))), [b"b1".to_vec(), b"b1".to_vec(), b"b2".to_vec()]);
    assert!(head.within(&prefix_range(b"c".to_vec())).is_empty());
    let mask = EraseMask::default();
    let sections = [head.section()];
    let read = IndexRead::new(&sections, 4, &mask);
    assert_eq!(read.scan(&prefix_range(b"b".to_vec())).len(), 1, "the retracted version nets out at its retraction");
    assert_eq!(IndexRead::new(&sections, 3, &mask).scan(&prefix_range(b"b".to_vec())).len(), 1);
}

fn place_key(place: &[u8], suffix: &[u8]) -> Vec<u8> { [rtdb_storage_encoding::index_key::ordered_component(place), suffix.to_vec()].concat() }

fn held(entries: Vec<SignedEntry>) -> IndexSections {
    let node = MemoryBudget::new(1 << 20);
    IndexSections {
        sections: vec![Section::new(entries)].into(), mask: Arc::new(EraseMask::default()), cut: 9,
        _memory: vec![Arc::new(Admission::read(&node).unwrap())], _resident: Vec::new(),
    }
}

/// Two owners each hold an `i128::MAX` sum: each partial fits, their exact combination does not, and the policy acts once.
/// (Unrun.)
#[test]
fn owner_totals_combine_exactly_and_overflow_only_in_the_total() {
        use rtdb_index::total::{self, Overflow};
    let summed = |key: Vec<u8>, iid: u8| SignedEntry {
        summary: Summary { rows: 1, length: 0, sums: vec![i128::MAX] }, ..entry(&key, iid, 3, Sign::Plus)
    };
    let giver = held(vec![summed(place_key(b"a", b"1"), 1)]);
    let receiver = held(vec![summed(place_key(b"b", b"1"), 2)]);
    let whole = (Vec::new(), Vec::new());
    let partials = [giver.read().summary(&whole, 1), receiver.read().summary(&whole, 1)];
    for partial in &partials {
        assert_eq!(total::finish(partial.clone(), Overflow::Refuse).unwrap(), total::Total { count: 1, sums: vec![i128::MAX] });
    }
    let combined = total::combine(&partials, 1);
    assert!(total::finish(combined.clone(), Overflow::Refuse).is_err(), "refused once, in the total");
    assert_eq!(total::finish(combined.clone(), Overflow::Clamp).unwrap(), total::Total { count: 2, sums: vec![i128::MAX] });
}

#[tokio::test]
async fn cached_persisted_section_reuses_decoded_run_accounts_budget_and_purges_on_erasure() {
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_blob::object::ExpectedObject;
    use rtdb_catalog::PublishedObject;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::object::PhysicalObjectName;

    let memory = MemoryBudget::new(16 << 20);
    let store = rtdb_unit_store::memory::writer();
    let storage = Arc::new(BufferPool::new(Arc::clone(&store), 16 << 20, rtdb_effects::system::monotonic()));
    let key = SectionKey { table: TableRef::new("app", "orders"), identity: [0x55; 32], generation: 1 };
    let entries: Vec<_> = (0..64u8)
        .map(|i| entry(&place_key(b"us", &[i]), i, 2, Sign::Plus))
        .collect();
    let expected_section = Section::new(entries);
    let encoded = expected_section.encode();

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000042/00".parse().unwrap();
    let sec_name = PhysicalObjectName { sequence: 1, ..producer };
    let sec_key = ObjectKey::new(sec_name.to_string()).unwrap();
    let stored = store
        .put_unit(&UnitName::new(sec_key.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, encoded.into())
        .await
        .unwrap();
    let object = PublishedObject {
        name: sec_name.history_name(),
        key: sec_key.clone(),
        view: None,
        expected: Some(ExpectedObject {
            sha256: stored.sha256,
            length: Some(stored.length),
        }),
    };

    let unbound = PublishedObject { expected: None, ..object.clone() };
    assert!(read_section_cached(&storage, &unbound, &key, None, &memory, None).await.unwrap().is_none());
    assert!(read_section(&store, &unbound, &key, None, &memory).await.unwrap().is_none());

    let cold = read_section_cached(&storage, &object, &key, None, &memory, None)
        .await
        .unwrap()
        .expect("section decodes on cold miss");
    assert_eq!(cold.section, expected_section);
    assert_eq!(storage.budget().section_decodes(), 1);
    let stats_cold = storage.budget().decoded_cache_stats();
    assert_eq!(stats_cold.entry_count, 1);
    assert!(stats_cold.resident_bytes > 0);
    let misses_after_cold = storage.budget().misses();

    let warm = read_section_cached(&storage, &object, &key, None, &memory, None)
        .await
        .unwrap()
        .expect("section serves from decoded cache");
    assert_eq!(warm.section, expected_section);
    assert_eq!(storage.budget().section_decodes(), 1, "warm hit must not re-decode");
    assert_eq!(storage.budget().misses(), misses_after_cold, "warm hit must not read blob");
    assert_eq!(storage.budget().decoded_cache_stats().hits, 1);

    let purged = storage.budget().invalidate_decoded_unit(&sec_key);
    assert_eq!(purged, 1);
    let stats_purged = storage.budget().decoded_cache_stats();
    assert_eq!(stats_purged.entry_count, 0);
    assert_eq!(stats_purged.resident_bytes, 0);

    let reloaded = read_section_cached(&storage, &object, &key, None, &memory, None)
        .await
        .unwrap()
        .expect("section reloads cleanly after invalidation");
    assert_eq!(reloaded.section, expected_section);
    assert_eq!(storage.budget().section_decodes(), 2);
}

/// A narrow read holds its range whether or not the cache kept the run, and a run in use stays charged. (Unrun.)
#[tokio::test]
async fn a_ranged_read_never_exposes_the_rest_of_its_run_and_holds_the_credit_of_a_cached_one() {
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_blob::object::ExpectedObject;
    use rtdb_catalog::PublishedObject;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::object::PhysicalObjectName;

    let store = rtdb_unit_store::memory::writer();
    let key = SectionKey { table: TableRef::new("app", "orders"), identity: [0x56; 32], generation: 1 };
    let entries: Vec<_> = [b"eu", b"us"].into_iter().flat_map(|place| (0..64u8).map(move |i| (place, i)))
        .map(|(place, i)| entry(&place_key(place, &[i]), i, 2, Sign::Plus))
        .collect();
    let whole = Section::new(entries);
    let encoded = whole.encode();
    let mut expansion = 0;
    Section::decode_charging(&encoded, |extra| { expansion += extra; Ok(()) }).unwrap();

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000043/00".parse().unwrap();
    let name = PhysicalObjectName { sequence: 1, ..producer };
    let object_key = ObjectKey::new(name.to_string()).unwrap();
    let stored = store
        .put_unit(&UnitName::new(object_key.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, encoded.into())
        .await
        .unwrap();
    let object = PublishedObject {
        name: name.history_name(), key: object_key.clone(), view: None,
        expected: Some(ExpectedObject { sha256: stored.sha256, length: Some(stored.length) }),
    };
    let range = prefix_range(rtdb_storage_encoding::index_key::ordered_component(b"us"));
    let selected = whole.within(&range);
    let range = KeyRanges::from(&range);
    let several = KeyRanges::of(&[
        prefix_range(place_key(b"eu", &[0])), prefix_range(place_key(b"eu", &[63])), prefix_range(place_key(b"us", &[7])),
    ]);
    let apart = whole.selecting(&several);
    assert_eq!(apart.entries().len(), 3);
    // The decoded cache may hold half of a pool's bytes.
    let pool = |decoded_limit: usize| Arc::new(BufferPool::new(
        Arc::clone(&store), 2 * decoded_limit, rtdb_effects::system::monotonic(),
    ));
    let memory = MemoryBudget::new(16 << 20);

    // Cached: the cold read and the warm read both view the range, and each holds the run's credit.
    let storage = pool(8 << 20);
    for _ in 0..2 {
        let run = read_section_cached(&storage, &object, &key, None, &memory, Some(&range)).await.unwrap().unwrap();
        assert_eq!(run.section, selected);
        assert!(run.resident.is_some());
        assert_eq!(storage.budget().section_decodes(), 1);
    }
    let held = read_section_cached(&storage, &object, &key, None, &memory, Some(&range)).await.unwrap().unwrap();
    let copied = read_section_cached(&storage, &object, &key, None, &memory, Some(&several)).await.unwrap().unwrap();
    assert_eq!(copied.section, apart);
    assert!(copied.resident.is_none(), "several ranges are a copy, which needs the run no longer");
    drop(copied);
    let credit = held.resident.as_ref().unwrap().bytes();
    assert!(credit as u64 >= whole.read_bytes());
    assert_eq!(storage.budget().invalidate_decoded_unit(&object_key), 1);
    let while_held = storage.budget().retained_bytes();
    drop(held);
    assert_eq!(while_held - storage.budget().retained_bytes(), credit, "an erased unit's run stays charged while a read holds it");

    // Decoded whole but too large to cache: the read keeps a copy of its range alone.
    let storage = pool(usize::try_from(stored.length).unwrap());
    let run = read_section_cached(&storage, &object, &key, None, &memory, Some(&range)).await.unwrap().unwrap();
    assert_eq!(run.section, selected);
    assert!(run.resident.is_none());
    assert_eq!(storage.budget().decoded_cache_stats().entry_count, 0);
    let run = read_section_cached(&storage, &object, &key, None, &memory, Some(&several)).await.unwrap().unwrap();
    assert_eq!(run.section, apart);

    // A run larger than the cache is decoded in the ranges alone.
    let storage = pool(usize::try_from(stored.length / 2).unwrap());
    let run = read_section_cached(&storage, &object, &key, None, &memory, Some(&several)).await.unwrap().unwrap();
    assert_eq!(run.section, apart);

    // A budget for the stored run and its expansion alone admits a whole read, which cannot also fund a cacheable copy.
    let storage = pool(8 << 20);
    let tight = MemoryBudget::new(usize::try_from(stored.length + expansion).unwrap());
    let run = read_section_cached(&storage, &object, &key, None, &tight, None).await.unwrap().unwrap();
    assert_eq!(run.section, whole);
    assert!(run.resident.is_none());
    assert_eq!(tight.used_bytes(), 0);
}

/// Three ranges of a large run cost a few pages, later reads of them cost less, and a run that is read often enters the cache.
#[tokio::test]
async fn a_large_run_is_read_by_the_pages_of_its_ranges() {
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_blob::object::ExpectedObject;
    use rtdb_catalog::PublishedObject;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::object::PhysicalObjectName;

    let store = rtdb_unit_store::memory::writer();
    let key = SectionKey { table: TableRef::new("app", "orders"), identity: [0x56; 32], generation: 1 };
    let place = |number: u32| place_key(&number.to_be_bytes(), b"row");
    let mut state = 1u64;
    let whole = Section::new((0..24_000u32).map(|number| {
        let mut entry = entry(&place(number), (number % 251) as u8, 2, Sign::Plus);
        entry.payload = (0..25).flat_map(|_| {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (state >> 16).to_le_bytes()
        }).collect();
        entry
    }).collect());
    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000044/00".parse().unwrap();
    let name = PhysicalObjectName { sequence: 1, ..producer };
    let object_key = ObjectKey::new(name.to_string()).unwrap();
    let stored = store.put_unit(&UnitName::new(object_key.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, whole.encode().into()).await.unwrap();
    assert!(stored.length > 4 << 20);
    let object = PublishedObject {
        name: name.history_name(), key: object_key, view: None,
        expected: Some(ExpectedObject { sha256: stored.sha256, length: Some(stored.length) }),
    };
    let ranges = KeyRanges::of(&[prefix_range(place(70)), prefix_range(place(12_000)), prefix_range(place(23_999))]);
    let memory = MemoryBudget::new(256 << 20);
    let read = async |storage: &BufferPool, ranges: &KeyRanges| {
        let (observed, io) = storage.observe_io();
        let run = read_section_cached(&observed, &object, &key, None, &memory, Some(ranges)).await.unwrap().unwrap();
        assert_eq!(run.section, whole.selecting(ranges));
        (io.transferred_bytes(), run.resident.is_some())
    };

    let small = BufferPool::new(Arc::clone(&store), 8 << 20, rtdb_effects::system::monotonic());
    let (cold, resident) = read(&small, &ranges).await;
    assert!(cold < stored.length / 4 && !resident, "{cold} of {}", stored.length);
    let (warm, _) = read(&small, &ranges).await;
    assert!(warm < cold, "{warm} after {cold}");
    let outside = KeyRanges::from(&prefix_range(place(u32::MAX)));
    assert_eq!(read(&small, &outside).await.0, 0, "the bounds of the run answer");
    assert_eq!(memory.used_bytes(), 0);

    let large = BufferPool::new(Arc::clone(&store), 1 << 30, rtdb_effects::system::monotonic());
    let narrow = KeyRanges::from(&prefix_range(place(12_000)));
    let mut entered = false;
    for _ in 0..100 { entered |= read(&large, &narrow).await.1; }
    assert!(entered, "a run that is read again and again is held decoded");
}

async fn stored_run(store: &UnitStore, producer: &str, section: &Section) -> PublishedObject {
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_blob::object::ExpectedObject;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::object::PhysicalObjectName;

    let producer: PhysicalObjectName = producer.parse().unwrap();
    let name = PhysicalObjectName { sequence: 1, ..producer };
    let key = ObjectKey::new(name.to_string()).unwrap();
    let stored = store.put_unit(&UnitName::new(key.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, section.encode().into()).await.unwrap();
    assert!(stored.length > 4 << 20, "the run is read by pages");
    PublishedObject {
        name: name.history_name(), key, view: None,
        expected: Some(ExpectedObject { sha256: stored.sha256, length: Some(stored.length) }),
    }
}

/// Random histories of rows with valid slices, under no fork, under one by system time and under one that also clips the
/// valid time. The fronts of a range, one after another, show the keys that the whole range shows.
#[tokio::test]
async fn the_fronts_of_a_run_show_the_keys_of_its_range_under_every_fork() {
    use rtdb_index::{derive::ordered_keys, section::ValidSlice};
    use rtdb_storage_encoding::index_key::successor;

    const COMMITS: u64 = 400;
    let mut state = 11u64;
    let mut next = move |below: u64| {
        state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % below
    };
    let row = |number: u8| place_key(b"home", &[number]);
    let mut entries = Vec::new();
    for number in 0..100u8 {
        let mut stands: Option<SignedEntry> = None;
        let mut at = 0;
        loop {
            at += 1 + next(40);
            if at > COMMITS { break; }
            let time = i64::try_from(at).unwrap();
            if let Some(held) = stands.take() { entries.push(SignedEntry { at, time, sign: Sign::Minus, ..held }); }
            if next(4) == 0 { continue; }
            let version = VersionId { iid: [number; 16], system_from: time, version: at, ordinal: 0 };
            let from = i64::try_from(next(100)).unwrap();
            let mut key = row(number);
            version.encode(&mut key);
            ValidSlice { from, to: from + 1 + i64::try_from(next(100)).unwrap() }.append(&mut key);
            let mut payload: Vec<u8> = (0..500).flat_map(|_| next(1 << 31).to_le_bytes()).collect();
            payload.extend(i64::MAX.to_be_bytes());
            let put = SignedEntry { version, time, payload, ..entry(&key, number, at, Sign::Plus) };
            entries.push(put.clone());
            stands = Some(put);
        }
    }
    let whole = Section::new(entries);
    let store = rtdb_unit_store::memory::writer();
    let key = SectionKey { table: TableRef::new("app", "leases"), identity: [0x58; 32], generation: 1 };
    let object = stored_run(&store, "~objects/00000000000040008000000000000046/00", &whole).await;
    let storage = BufferPool::new(Arc::clone(&store), 8 << 20, rtdb_effects::system::monotonic());
    let memory = MemoryBudget::new(256 << 20);

    let system = ForkCap { at: COMMITS + 1, position: 250, system_time: Timestamp(250), valid_time: None };
    let window = Some((ValidSlice { from: 0, to: i64::MAX }, 0));
    let mask = EraseMask::default();
    let keys_in = |section: &Section, range: &KeyRange, direction, cut| -> Vec<Vec<u8>> {
        let sections = [section.clone()];
        let read = IndexRead::new(&sections, cut, &mask);
        let keys = ordered_keys(&read, range, direction, window).map(<[u8]>::to_vec).collect();
        keys
    };
    for cap in [None, Some(system), Some(ForkCap { valid_time: Some(Timestamp(60)), ..system })] {
        let shown = capped(whole.clone(), cap);
        for (direction, cut, keys) in [
            (ScanDirection::Forward, COMMITS, 1), (ScanDirection::Forward, 120, 7), (ScanDirection::Reverse, COMMITS, 7),
            (ScanDirection::Reverse, 120, 1), (ScanDirection::Forward, COMMITS, 500),
        ] {
            // A fork by valid time reads the whole run for each step.
            if keys == 1 && cap.is_some_and(|cap| cap.valid_time.is_some()) { continue; }
            let range = (row(3), row(95));
            let expected = keys_in(&shown, &range, direction, cut);
            let (mut rest, mut found, mut steps) = (range, Vec::new(), 0);
            loop {
                let reading = Reading { direction, keys, sliced: true };
                let fronts = run_fronts(&storage, &object, &key, cap, &memory, std::slice::from_ref(&rest), cut, reading).await;
                let front = fronts.unwrap().unwrap().pop().unwrap();
                steps += 1;
                let (looked_at, left) = match (&front.stop, direction) {
                    (None, _) => (rest, None),
                    (Some(stop), ScanDirection::Forward) => ((rest.0, successor(stop)), Some((successor(stop), rest.1))),
                    (Some(stop), ScanDirection::Reverse) => ((stop.clone(), rest.1), Some((rest.0, stop.clone()))),
                };
                found.extend(keys_in(&front.held, &looked_at, direction, cut));
                match left {
                    Some(left) if left.0 < left.1 => rest = left,
                    _ => break,
                }
            }
            assert!(!expected.is_empty());
            assert_eq!(found, expected, "{cap:?} {direction:?} at {cut} with {keys} keys");
            assert_eq!(steps == 1, keys == 500);
        }
    }
    assert_eq!(memory.used_bytes(), 0);
}

/// One row was written 60,000 times, and the rows after it once. The front of the range passes over the ended versions in
/// parts, within a budget that the whole range would exceed.
#[tokio::test]
async fn the_front_of_a_range_passes_over_a_row_that_was_written_again_and_again() {
    const WRITES: u64 = 60_000;
    let store = rtdb_unit_store::memory::writer();
    let key = SectionKey { table: TableRef::new("app", "leases"), identity: [0x57; 32], generation: 1 };
    let row = |number: u32| place_key(b"home", &number.to_be_bytes());
    let version = |number, at| VersionId { iid: [number; 16], system_from: i64::try_from(at).unwrap(), version: at, ordinal: 0 };
    let hot = (1..=WRITES).flat_map(|at| {
        let put = SignedEntry { version: version(1, at), ..entry(&row(1), 1, at, Sign::Plus) };
        let end = SignedEntry { version: version(1, at), ..entry(&row(1), 1, at + 1, Sign::Minus) };
        [Some(put), (at < WRITES).then_some(end)].into_iter().flatten()
    });
    let later = (2..200).map(|number| entry(&row(u32::from(number)), number, 2, Sign::Plus));
    let whole = Section::new(hot.chain(later).collect());
    let object = stored_run(&store, "~objects/00000000000040008000000000000045/00", &whole).await;

    let ranges = [prefix_range(rtdb_storage_encoding::index_key::ordered_component(b"home"))];
    let storage = BufferPool::new(Arc::clone(&store), 8 << 20, rtdb_effects::system::monotonic());
    let memory = MemoryBudget::new(12 << 20);
    for (direction, cut) in [(ScanDirection::Forward, WRITES), (ScanDirection::Forward, 1_000), (ScanDirection::Reverse, WRITES)] {
        let reading = Reading { direction, keys: 3, sliced: false };
        let fronts = run_fronts(&storage, &object, &key, None, &memory, &ranges, cut, reading).await.unwrap().unwrap();
        let [front] = fronts.as_slice() else { panic!("one range") };
        let expected = whole.front(&ranges[0], cut, reading);
        assert_eq!((front.held.entries().len(), &front.held, &front.stop), (3, &expected.held, &expected.stop));
    }
    assert_eq!(memory.used_bytes(), 0);
}
