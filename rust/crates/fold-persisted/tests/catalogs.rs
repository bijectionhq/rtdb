use rtdb_value::ordered::StructFields;
use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::catalog::entry::TableEntry;
use rtdb_columnar::object_keys::TableSlug;
use rtdb_fold_persisted::inventory::{CatalogTrie, Shard, TrieCatalog, TrieState};
use rtdb_fold_persisted::table_catalog::{TableCatalog, TableMeta};
use rtdb_format::relation_types::merge_column_types;
use rtdb_value::{coord::Version, logical::{LogicalType, ScalarType}, id::TableRef, timestamp::Timestamp};

fn table() -> TableRef { TableRef::new("public", "foo") }
fn notification(key: &str, size: i64) -> CatalogTrie { CatalogTrie::notification(key.parse().unwrap(), size, None).unwrap() }
fn apply(messages: &[(&str, i64)]) -> TrieCatalog {
    TrieCatalog::new(20).unwrap().with_tries(table(), messages.iter().map(|(key, size)| notification(key, *size)), Timestamp(100)).unwrap()
}
fn current(catalog: &TrieCatalog) -> BTreeSet<String> { catalog.current_tries(&table()).iter().map(|trie| trie.key.to_string()).collect() }
fn names(keys: &[&str]) -> BTreeSet<String> { keys.iter().map(|key| (*key).to_owned()).collect() }

#[test]
fn historical_l1_waits_for_current_file_and_covered_l0_stays_in_source_inventory() {
    let initial = apply(&[("l00-rc-b00", 10), ("l00-rc-b01", 10), ("l00-rc-b02", 10), ("l01-r20200101-b01", 5), ("l01-r20200102-b01", 5)]);
    assert_eq!(current(&initial), names(&["l00-rc-b00", "l00-rc-b01", "l00-rc-b02"]));
    let next = initial.with_tries(table(), [notification("l01-rc-b01", 15)], Timestamp(100)).unwrap();
    assert_eq!(current(&next), names(&["l00-rc-b02", "l01-r20200101-b01", "l01-r20200102-b01", "l01-rc-b01"]));
    let sources: Vec<_> = next.l0_source(&table(), Version(0), Version(2))
        .map(|trie| (trie.key.through(), trie.state)).collect();
    assert_eq!(sources, [
        (Version(1), TrieState::Garbage { as_of: () }),
        (Version(2), TrieState::Live),
    ]);
    assert_eq!(next.l0_max_through(&table()), Some(Version(2)));
}



#[test]
fn levelled_current_files_supersede_only_partial_files() {
    let catalog = apply(&[("l01-rc-b00", 10), ("l01-r20200101-b01", 15), ("l01-rc-b01", 5), ("l01-rc-b02", 20), ("l01-rc-b03", 5)]);
    assert_eq!(current(&catalog), names(&["l01-r20200101-b01", "l01-rc-b02", "l01-rc-b03"]));
    let garbage: Vec<_> = catalog.all_tries(&table()).into_iter()
        .filter(|trie| matches!(trie.state, TrieState::Garbage { .. }))
        .collect();
    assert_eq!(garbage.len(), 2);
}

#[test]
fn four_iid_parts_promote_together_and_garbage_deletion_keeps_watermark_4946() {
    let initial = apply(&[
        ("l01-rc-b00", 2), ("l02-rc-p0-b00", 10), ("l02-rc-p1-b00", 10), ("l02-rc-p2-b00", 10),
    ]);
    assert_eq!(current(&initial), names(&["l01-rc-b00"]));
    let complete = initial.with_tries(table(), [notification("l02-rc-p3-b00", 10)], Timestamp(101)).unwrap();
    assert_eq!(current(&complete), names(&["l02-rc-p0-b00", "l02-rc-p1-b00", "l02-rc-p2-b00", "l02-rc-p3-b00"]));
    let garbage = complete.all_tries(&table()).into_iter()
        .filter(|trie| trie.key.level() != 0 && matches!(trie.state, TrieState::Garbage { .. }))
        .map(|trie| trie.key.clone())
        .collect();
    let deleted = complete.without_tries(&table(), &garbage);
    let replayed = deleted.with_tries(table(), [notification("l01-rc-b00", 50)], Timestamp(102)).unwrap();
    assert_eq!(current(&deleted), current(&replayed));
    assert_eq!(replayed.max_through(&table(), &Shard { level: 1, recency: None, part: vec![] }), Some(Version(0)));
}

#[test]
fn historical_l2_supersession_is_scoped_by_recency() {
    let catalog = apply(&[("l01-r20200101-b01", 5), ("l01-r20200102-b01", 5), ("l01-rc-b01", 15), ("l01-r20200102-b00", 5), ("l02-r20200101-b01", 5), ("l02-r20200102-b00", 5)]);
    assert_eq!(current(&catalog), names(&["l02-r20200102-b00", "l02-r20200101-b01", "l01-r20200102-b01", "l01-rc-b01"]));
}

#[test]
fn l1_current_before_historical_and_replayed_l0_are_idempotent_4301_4545() {
    let catalog = apply(&[("l00-rc-b00", 10), ("l01-rc-b00", 10), ("l01-r20200101-b00", 10), ("l00-rc-b00", 0)]);
    assert_eq!(current(&catalog), names(&["l01-rc-b00", "l01-r20200101-b00"]));
}





#[test]
fn reset_relocates_the_compacted_primary_from_a_checkpoint() {
    let before = apply(&[("l00-rc-b01", 10), ("l01-rc-b01", 10)]);
    let primary = apply(&[("l01-rc-b01", 10)]);
    let (reset, files_epoch) = before.reset_from_primary(primary, Version(1), Timestamp(101)).unwrap();
    assert_eq!(current(&reset), BTreeSet::from([notification("l01-rc-b01", 10).key.with_epoch(files_epoch).to_string()]));
    assert_eq!(reset.naming_epoch(), 1);
    assert_eq!(reset.l0_source(&table(), Version(0), Version(1)).count(), 1);
}



#[test]
fn absent_columns_widen_only_when_the_other_side_has_put_data_5911() {
    let old = StructFields::from([("a".into(), LogicalType::Scalar(ScalarType::I64))]);
    let declared = StructFields::from([("b".into(), LogicalType::Nothing)]);
    let merged = merge_column_types(&old, &declared);
    assert_eq!(merged["a"], LogicalType::Scalar(ScalarType::I64));
    assert_eq!(merged["b"], LogicalType::Null);
    assert_eq!(merge_column_types(&old, &StructFields::new()), old);
    let rows = StructFields::from([("b".into(), LogicalType::Scalar(ScalarType::Utf8))]);
    assert_eq!(merge_column_types(&old, &rows)["a"], LogicalType::Scalar(ScalarType::I64).maybe());
}



#[test]
fn a_tables_objects_are_keyed_by_its_first_oid_and_never_by_its_name() {
    let dollar = TableRef::new("public", "a$b");
    let dotted = TableRef::new("public", "a.b");
    let catalog = TableCatalog::default().with_entries_for([dollar.clone(), dotted.clone()]).unwrap();
    for table in [&dollar, &dotted] {
        let entry = catalog.entry(table).unwrap();
        assert_eq!(entry.slug.as_str(), entry.oid.to_string());
    }
    let renewed = catalog.with_renewed_oids([&dotted]).unwrap();
    assert_ne!(renewed.entry(&dotted).unwrap().oid, catalog.entry(&dotted).unwrap().oid);
    assert_eq!(renewed.entry(&dotted).unwrap().slug, catalog.entry(&dotted).unwrap().slug, "a renewed oid keeps the table's objects where they are");
}

const BODY: u32 = 16_390;

fn artefact(ordinal: u32, version: i64, stats: u8) -> rtdb_format::log::proto::ArtefactRecord {
    rtdb_format::log::proto::ArtefactRecord { kind: Some("search".into()), definition_ordinal: Some(ordinal), encoding: Some("f16".into()), definition_version: Some(version), stats: Some(vec![stats]), ..Default::default() }
}

#[test]
fn a_trie_keeps_the_first_artefact_per_definition_version_and_unknown_tries_take_none() {
    let catalog = apply(&[("l01-rc-b00", 30)]);
    let key = "l01-rc-b00".parse().unwrap();
    let recorded = catalog.with_artefacts(&table(), [
        (key, artefact(BODY, 1, 1)),
        ("l01-rc-b00".parse().unwrap(), artefact(BODY, 1, 2)),
        ("l01-rc-b00".parse().unwrap(), artefact(BODY, 2, 3)),
        ("l01-rc-b07".parse().unwrap(), artefact(BODY, 1, 4)),
    ]);
    let tries = recorded.all_tries(&table());
    let [trie] = tries.as_slice() else { panic!("one trie expected, got {tries:?}") };
    assert_eq!(trie.artefacts, vec![artefact(BODY, 1, 1), artefact(BODY, 2, 3)]);
    assert_eq!(trie.artefact("search", &rtdb_columnar::object_keys::ArtefactId::new(BODY, "f16"), 2), Some(&artefact(BODY, 2, 3)));
    assert!(trie.artefact("search", &rtdb_columnar::object_keys::ArtefactId::new(BODY + 1, "f16"), 1).is_none(),
        "an index recreated under a fresh ordinal does not read the dropped one's files, whatever its version");
    assert!(recorded.with_artefacts(&TableRef::new("public", "other"), [("l01-rc-b00".parse().unwrap(), artefact(BODY, 1, 1))]).all_tries(&TableRef::new("public", "other")).is_empty());
}

#[test]
fn removing_an_artefact_drops_its_record_whatever_its_stats_and_leaves_the_rest() {
    let key: rtdb_columnar::object_keys::TrieKey = "l01-rc-b00".parse().unwrap();
    let recorded = apply(&[("l01-rc-b00", 30)]).with_artefacts(&table(), [(key.clone(), artefact(BODY, 1, 1)), (key.clone(), artefact(BODY, 2, 2))]);
    let removed = recorded.without_artefacts(&table(), [(key.clone(), artefact(BODY, 1, 7)), (key.clone(), artefact(BODY + 1, 1, 1)), ("l01-rc-b07".parse().unwrap(), artefact(BODY, 2, 2))]);
    assert_eq!(removed.all_tries(&table())[0].artefacts, vec![artefact(BODY, 2, 2)]);
    assert_eq!(removed.without_artefacts(&table(), [(key, artefact(BODY, 1, 1))]).all_tries(&table()), removed.all_tries(&table()), "removing an absent record changes nothing");
}


#[test]
fn a_partition_groups_members_are_looked_up_by_key_whatever_their_state() {
    let complete = apply(&[("l01-rc-b00", 2), ("l02-rc-p0-b00", 10), ("l02-rc-p1-b00", 10), ("l02-rc-p2-b00", 10), ("l02-rc-p3-b00", 10)]);
    let member: rtdb_columnar::object_keys::TrieKey = "l02-rc-p2-b00".parse().unwrap();
    let group = member.part_group().unwrap();
    let members = complete.group_members(&table(), &group);
    assert_eq!(members.iter().map(|trie| trie.key.to_string()).collect::<Vec<_>>(), ["l02-rc-p0-b00", "l02-rc-p1-b00", "l02-rc-p2-b00", "l02-rc-p3-b00"]);
    assert!(members.iter().all(|trie| trie.state == TrieState::Live));
    assert_eq!(complete.trie(&table(), &member).map(|trie| trie.data_file_size), Some(10));
    assert!(complete.trie(&table(), &"l02-rc-p2-b01".parse().unwrap()).is_none());
    let partial = apply(&[("l02-rc-p0-b00", 10), ("l02-rc-p3-b00", 10)]);
    assert_eq!(partial.group_members(&table(), &group).iter().map(|trie| (trie.key.to_string(), trie.state)).collect::<Vec<_>>(),
        [("l02-rc-p0-b00".to_string(), TrieState::Nascent), ("l02-rc-p3-b00".to_string(), TrieState::Nascent)]);
}

#[test]
fn a_newer_nascent_sibling_cannot_complete_an_older_group() {
    let catalog = apply(&[
        ("l01-rc-b00", 2),
        ("l02-rc-p2-b01", 10),
        ("l02-rc-p0-b00", 10),
        ("l02-rc-p1-b00", 10),
        ("l02-rc-p3-b00", 10),
        ("l02-rc-p2-b00", 10),
    ]);
    let keys = |catalog: &TrieCatalog| {
        catalog.current_tries(&table()).iter().map(|trie| trie.key.to_string()).collect::<Vec<_>>()
    };
    assert_eq!(keys(&catalog), ["l01-rc-b00"], "the parent covers every bucket until a complete group can replace it");

    let complete = catalog.with_tries(table(), [
        notification("l02-rc-p0-b01", 10),
        notification("l02-rc-p1-b01", 10),
        notification("l02-rc-p3-b01", 10),
    ], Timestamp(101)).unwrap();
    assert_eq!(keys(&complete), [
        "l02-rc-p0-b01", "l02-rc-p1-b01", "l02-rc-p2-b01", "l02-rc-p3-b01",
    ]);
}


#[test]
fn table_oid_allocation_is_sorted_and_recorded_slugs_stay_frozen() {
    let alpha = TableRef::new("public", "alpha");
    let zeta = TableRef::new("public", "zeta");
    let custom = TableEntry { oid: 20_000, table: alpha.clone(), slug: TableSlug::recorded("historical-location").unwrap() };
    let catalog = TableCatalog::from_schema([custom], BTreeMap::from([(alpha.clone(), TableMeta::default())])).unwrap();
    let next = catalog.with_entries_for([zeta.clone(), table()]).unwrap();
    assert_eq!(next.entry(&alpha).unwrap().slug.as_str(), "historical-location");
    assert_eq!(next.entry(&table()).unwrap().oid, 20_001);
    assert_eq!(next.entry(&zeta).unwrap().oid, 20_002);
}

#[test]
fn a_redeclared_table_takes_a_fresh_oid_and_no_later_table_takes_its_old_one() {
    let (docs, other, later) = (TableRef::new("public", "docs"), TableRef::new("public", "other"), TableRef::new("public", "later"));
    let catalog = TableCatalog::default().with_entries_for([docs.clone(), other.clone()]).unwrap();
    let old = catalog.entry(&other).unwrap().oid;
    assert!(old > catalog.entry(&docs).unwrap().oid, "the dropped table held the highest oid");
    let renewed = catalog.with_renewed_oids([&other]).unwrap();
    let fresh = renewed.entry(&other).unwrap().oid;
    assert!(fresh > old);
    assert_eq!(renewed.table_of(old), None);
    assert_eq!(renewed.entry(&docs), catalog.entry(&docs), "a table not redeclared keeps its oid");
    let next = renewed.with_entries_for([later.clone()]).unwrap();
    assert_eq!(next.entry(&later).unwrap().oid, fresh + 1);
    assert!(next.entries().all(|entry| entry.oid != old));
}

#[test]
fn a_catalog_adopts_the_oids_its_transactions_allocated_and_refuses_to_move_one_back() {
    let (docs, other) = (TableRef::new("public", "docs"), TableRef::new("public", "other"));
    let folded = TableCatalog::default().with_entries_for([docs.clone()]).unwrap();
    let staged = folded.with_entries_for([other.clone()]).unwrap().with_renewed_oids([&docs]).unwrap();
    let adopted = folded.with_allocations_of(&staged).unwrap();
    assert_eq!(adopted.entry(&docs), staged.entry(&docs));
    assert_eq!(adopted.entry(&other), staged.entry(&other));
    assert!(staged.with_allocations_of(&folded).is_err(), "an oid never moves back to an older one");
}

#[test]
fn a_frozen_registry_takes_the_statistics_folded_since_and_no_later_table() {
    let (docs, later) = (TableRef::new("public", "docs"), TableRef::new("public", "later"));
    let frozen = TableCatalog::default().with_entries_for([docs.clone()]).unwrap();
    let stats = TableMeta { row_count: 3, ..TableMeta::default() };
    let folded = frozen.fold(&BTreeMap::from([(docs.clone(), stats.clone()), (later.clone(), stats.clone())])).unwrap();
    let root_published = frozen.with_statistics_of(&folded);
    assert_eq!(root_published.metadata(&docs), Some(&stats));
    assert!(root_published.entry(&later).is_none() && root_published.metadata(&later).is_none());
}

#[test]
fn a_catalog_refuses_to_adopt_an_oid_another_table_holds() {
    let (batches, docs) = (TableRef::new("rtdb", "batches"), TableRef::new("public", "docs"));
    let held = TableCatalog::default().with_entries_for([batches]).unwrap();
    let elsewhere = TableCatalog::default().with_entries_for([docs]).unwrap();
    assert!(held.with_allocations_of(&elsewhere).is_err(), "two tables never share an oid");
}
