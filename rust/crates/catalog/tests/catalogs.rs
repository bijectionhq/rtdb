use rtdb_storage_encoding::ordered::StructFields;
use std::collections::BTreeMap;

use rtdb_format::catalog::entry::TableEntry;
use rtdb_format_keys::table_keys::TableSlug;
use rtdb_catalog::{CatalogTrie, TrieCatalog};
use rtdb_catalog::{TableCatalog, TableMeta};
use rtdb_schema_vocab::relation_types::merge_column_types;
use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, id::TableRef};

fn table() -> TableRef { TableRef::new("public", "foo") }
fn published(key: &str, sequence: u64) -> CatalogTrie {
    use rtdb_catalog::proto::publication;
    use rtdb_storage_encoding::object::PhysicalObjectName;

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
    let object = |sequence| Some(publication::PhysicalObject {
        name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
        length: Some(8),
        ..Default::default()
    });
    CatalogTrie::published(&publication::File {
        trie_key: Some(key.to_owned()),
        data: object(sequence),
        metadata: object(sequence + 1),
        ..Default::default()
    }).unwrap()
}

#[test]
fn replacing_a_tables_live_descriptors_leaves_earlier_views_and_other_tables_intact() {
    let old = published("l00-rc-b01", 1);
    let current = published("l01-rc-b01", 3);
    let historical = published("l01-r20200101-b01", 5);
    let other = TableRef::new("public", "other");
    let initial = TrieCatalog::default()
        .with_live_tries(other.clone(), [old.clone()]).unwrap()
        .with_live_tries(table(), [old.clone()]).unwrap();
    let next = initial.with_live_tries(table(), [current.clone(), historical.clone()]).unwrap();

    assert_eq!(next.current_tries(&table()), [&historical, &current]);
    assert!(next.trie(&table(), &old.key).is_none());
    assert_eq!(initial.current_tries(&table()), [&old]);
    assert_eq!(next.current_tries(&other), [&old]);
}

#[test]
fn two_published_descriptors_at_one_trie_position_are_refused_even_across_naming_epochs() {
    let first = published("l00-rc-b01", 1);
    let later_key = first.key.renewed().unwrap();
    let second = published(&later_key.to_string(), 3);
    let catalog = TrieCatalog::default().with_live_tries(table(), [first.clone()]).unwrap();

    assert!(catalog.with_live_tries(table(), [first.clone(), second]).is_err());
    assert_eq!(catalog.trie(&table(), &first.key), Some(&first));
    assert!(catalog.trie(&table(), &later_key).is_none());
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
