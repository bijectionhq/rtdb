//! Where a typed row lies (SHARD-v2): the one placer, table-aware.
//!
//! A typed row's key carries its logical place (`rtdb_storage_encoding::row_key::row_key`), and a table declared with `partition_by` is
//! placed by that place: the catalog holds `Declaration::Place(PartitionBy { column: KEY_PREFIX_COLUMN })` for it and for each of its
//! index tables, the same declaration SQL `PARTITION BY` makes, and a row's physical [`Place`] is the one
//! `LineageKeys::place_of` gives that class for the logical place's bytes. A table with no declaration stays at `Home`,
//! whatever its rows' logical places are, so every shard locates its rows exactly as it did before placement.
//!
//! **The cell** (SHARD-v2 R57 §1). Ownership is decided by a row's cell, `iid[0..4] ‖ iid[4..8]`: its place, then the first four
//! bytes of its own keyed digest. A derived entry (an index entry, a deadline slot, a witness row) lies at its
//! base row's cell, never at the hash of its own key, so a write after a split is not an Xact merely because of its derived
//! entries: every consumer asks [`Locator::cell`] or [`declared_cell`], the one placer, for the base row's key. A derived
//! row that has an iid of its own builds it with [`rtdb_storage_encoding::id::Iid::derived`], the base row's `iid[0..8]` then eight
//! bytes of its own digest, so routing by the iid reaches the base row's owner.
//!
//! Every consumer that follows a typed row's logical place across ownership moves locates it here: the routers, the
//! source-place holds, the kept-total carries, the deadline slots a handoff moves, the expiry sweep's `owns` filter, the
//! text statistics epochs and the ranked reads. A name is located by its table, never by its bytes alone.

use rtdb_keys::lineage::LineageKeys;
use rtdb_fold_persisted::live::sql_place;
use rtdb_storage_encoding::id::{Iid, Place, PlacementClass};
use rtdb_storage_encoding::index_key::{skip_ordered_component, split_ordered_component_cow};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::{EntityId, TableRef}};
use rtdb_domain::cell::Cell;

use rtdb_fold_persisted::head::HeadState;

#[path = "placer_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placer_step;
use placer_step as step;

/// Locates the logical place `name` of `table` at a [`Place`], at `head`'s catalog: [`declared_place`] in every database.
/// A writer holds it as the one function its tests replace, with the same signature, to put a place on another owner
/// without hashing one.
pub type TypedPlaces = fn(&HeadState, &TableRef, &[u8]) -> Place;

/// The place the logical place `name` lies at in a table of placement class `class`: `Home` for a table not placed.
pub fn place_in(keys: &LineageKeys, class: &PlacementClass, name: &[u8]) -> Place {
    keys.place_of(class, &EntityId::Binary(name.to_vec()))
}

/// The place the logical place `name` of `table` lies at under `head`'s catalog: the one placer. A typed table's names
/// are the places its keys carry; any other table is a SQL table, whose names are [`rtdb_fold_persisted::live::sql_place_key`]'s.
pub fn declared_place(head: &HeadState, table: &TableRef, name: &[u8]) -> Place {
    let snapshot = head.snapshot();
    if rtdb_schema::model::typed_table(&table.schema, &table.table) {
        place_in(snapshot.lineage_keys(), snapshot.placement(table), name)
    } else {
        sql_place(snapshot.lineage_keys(), snapshot.placement(table), name)
    }
}

fn key_place(keys: &LineageKeys, class: &PlacementClass, key: &[u8]) -> Option<Place> {
    let (name, _) = split_ordered_component_cow(key)?;
    Some(keys.place_binary(class, &name))
}

/// The cell of a well-formed storage key under the publication's placement declaration.
pub(crate) fn cell_for_key(keys: &LineageKeys, class: &PlacementClass, table: &TableRef, key: &[u8]) -> Option<Cell> {
    if class.is_home() { return skip_ordered_component(key).map(|_| Cell::Home); }
    Some(cell_in(keys, table, key_place(keys, class, key)?, key))
}

/// The cell of the typed row stored at `key` of `table` lying at `place`: `Home` at `Home`, otherwise `place` and the row's
/// coordinate. The one placer's cell, whichever function located `place`.
pub fn cell_in(keys: &LineageKeys, table: &TableRef, place: Place, key: &[u8]) -> Cell {
    match place {
        Place::Home => Cell::Home,
        Place::At(_) => Cell::in_place(place, keys.row_coordinate(table, key)),
    }
}

/// The cell of the typed row stored at `key` of `table` under `head`'s catalog: [`declared_place`] of its key's place, and its
/// coordinate. A key that names no place lies at `Home`. A derived entry of the row lies at this cell too.
pub fn declared_cell(head: &HeadState, table: &TableRef, key: &[u8]) -> Cell {
    let snapshot = head.snapshot();
    match rtdb_storage_encoding::row_key::split_key(key) {
        Some((name, _)) => cell_in(snapshot.lineage_keys(), table, declared_place(head, table, &name), key),
        None => Cell::Home,
    }
}

/// A typed base row's cell at the captured catalog.
/// This derives a route for the storage key even if the row has never been written.
pub fn place_row(head: &HeadState, table: &rtdb_schema::model::TableName, key: &[u8]) -> Result<Cell> {
    use rtdb_schema::model::MAX_KEY_BYTES;
    if !step::key_fits(rtdb_storage_encoding::row_key::split_key(key).map(|(place, id)| (place.len(), id.len())), MAX_KEY_BYTES) {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY, "A typed storage key requires a place and an id"));
    }
    let table = table.table_ref();
    if !step::table_known(
        head.snapshot().contains_table(&table), rtdb_domain::typed_tables::is_parent_table(&table),
        || head.meta.definition(&table, head.meta.head().basis).is_some(),
    ) {
        return Err(Anomaly::from_code(rtdb_schema::errors::UNKNOWN_TABLE, format!("The catalog has no table {table}")).with_table(&table));
    }
    Ok(declared_cell(head, &table, key))
}

/// The iid of the typed row stored at `key` of `table`, whose placement class is `class`: its 16-byte iid at `Home`, and
/// for a table placed by its key's place, the iid at the place [`place_in`] gives that place, so a row is read where it
/// is written.
/// Refuses [`PLACEMENT_LOCALITY`](rtdb_fold_persisted::errors::PLACEMENT_LOCALITY) a placed table's key that names no place.
pub fn row_iid(keys: &LineageKeys, class: &PlacementClass, table: &TableRef, key: &[u8]) -> Result<Iid> {
    match class.placed_by() {
        rtdb_storage_encoding::id::PlacedBy::Home => Ok(keys.binary_iid(table, key)),
        rtdb_storage_encoding::id::PlacedBy::Id => {
            let place = keys.place_binary(class, key);
            Ok(keys.binary_iid_at(table, place, key))
        }
        rtdb_storage_encoding::id::PlacedBy::Column => {
            let place = key_place(keys, class, key).ok_or_else(|| Anomaly::from_code(
                rtdb_fold_persisted::errors::PLACEMENT_LOCALITY, format!("A row of {table} keyed without a place cannot be located"),
            ))?;
            Ok(keys.binary_iid_at(table, place, key))
        }
    }
}

/// A [`TypedPlaces`] bound to the head it locates at: the placer a handoff, a sweep or a read holds while it runs.
#[derive(Clone)]
pub struct Locator {
    head: HeadState,
    places: TypedPlaces,
}

impl Locator {
    pub fn new(head: &HeadState, places: TypedPlaces) -> Self { Self { head: head.clone(), places } }

    /// The place the logical place `name` of `table` lies at.
    pub fn place(&self, table: &TableRef, name: &[u8]) -> Place { (self.places)(&self.head, table, name) }

    /// The cell of the row stored at `key` of `table`, at the place this placer gives its key's logical place: the cell its
    /// derived entries lie at too (SHARD-v2 R57 §1). A key that names no place lies at `Home`.
    pub fn cell(&self, table: &TableRef, key: &[u8]) -> Cell {
        match split_ordered_component_cow(key) {
            Some((name, _)) => cell_in(self.head.snapshot().lineage_keys(), table, self.place(table, &name), key),
            None => Cell::Home,
        }
    }
}

impl std::fmt::Debug for Locator {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("Locator(..)") }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::live::sql_place_key;

    use rtdb_storage_encoding::{id::KEY_PREFIX_COLUMN, ordered::StructFields, value::Value};

    const KEYS_SECRET: [u8; 32] = [0x5a; 32];

    #[test]
    fn a_hint_needs_both_key_parts_and_a_table_known_at_the_head() {
        assert!(!step::key_fits(None, 4));
        assert!(!step::key_fits(Some((0, 4)), 4));
        assert!(!step::key_fits(Some((4, 5)), 4));
        assert!(step::key_fits(Some((4, 4)), 4));
        assert!(!step::table_known(false, false, || false));
        assert!(step::table_known(false, false, || true));
        let mut consulted = false;
        assert!(step::table_known(true, false, || { consulted = true; false }));
        assert!(step::table_known(false, true, || { consulted = true; false }));
        assert!(!consulted);
    }

    #[test]
    fn a_table_not_placed_locates_every_name_at_home_and_a_placed_one_at_the_hash_of_the_name() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        assert_eq!(place_in(&keys, &PlacementClass::Home, b"alpha"), Place::Home);
        let class = PlacementClass::PartitionBy { column: KEY_PREFIX_COLUMN.into() };
        let alpha = place_in(&keys, &class, b"alpha");
        assert!(matches!(alpha, Place::At(_)));
        assert_eq!(alpha, place_in(&keys, &class, b"alpha"));
        assert_ne!(alpha, place_in(&keys, &class, b"beta"));
        assert_eq!(alpha, keys.place_of(&class, &EntityId::Binary(b"alpha".to_vec())), "the placer is the lineage's, with no second rule");
    }

    #[test]
    fn a_typed_row_is_keyed_at_the_iid_prefix_of_the_place_its_key_carries() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let table = TableRef::new("app", "items");
        let class = PlacementClass::PartitionBy { column: KEY_PREFIX_COLUMN.into() };
        let key = rtdb_storage_encoding::row_key::row_key(b"alpha", b"r1");
        let iid = row_iid(&keys, &class, &table, &key).unwrap();
        let Place::At(prefix) = place_in(&keys, &class, b"alpha") else { panic!("a placed table lies at a prefix") };
        assert_eq!(iid.0[..4], prefix);
        assert_eq!(row_iid(&keys, &PlacementClass::Home, &table, &key).unwrap(), keys.table(&table).of(&EntityId::Binary(key.clone())));
        let other = rtdb_storage_encoding::row_key::row_key(b"beta", b"r1");
        assert_ne!(row_iid(&keys, &class, &table, &other).unwrap().0[..4], prefix);
    }

    #[test]
    fn a_sql_place_key_is_empty_at_home_and_locates_the_place_the_row_iid_takes() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let table = TableRef::new("public", "orders");
        let class = PlacementClass::PartitionBy { column: "region".into() };
        let id = EntityId::Integer(7);
        let row = |region: &str| StructFields::from([("_id".into(), Value::I64(7)), ("region".into(), Value::Utf8(region.into()))]);
        assert!(sql_place_key(&table, &PlacementClass::Home, &id, Some(&row("eu"))).unwrap().is_empty());
        let key = sql_place_key(&table, &class, &id, Some(&row("eu"))).unwrap();
        assert!(!key.is_empty());
        let iid = rtdb_fold_persisted::live::row_iid(&keys, &table, &class, &id, Some(&row("eu"))).unwrap();
        let Place::At(prefix) = sql_place(&keys, &class, &key) else { panic!("a placed table lies at a prefix") };
        assert_eq!(iid.0[..4], prefix, "the key locates where the row is keyed");
        assert_ne!(key, sql_place_key(&table, &class, &id, Some(&row("us"))).unwrap());
    }

    #[test]
    fn a_sql_row_s_place_key_and_cell_come_from_one_derivation_and_agree_with_its_iid() {
        use rtdb_fold_persisted::live::{row_iid, sql_cell, sql_placed};
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let table = TableRef::new("public", "orders");
        let class = PlacementClass::PartitionBy { column: "region".into() };
        let id = EntityId::Integer(7);
        let row = StructFields::from([("_id".into(), Value::I64(7)), ("region".into(), Value::Utf8("eu".into()))]);
        let (key, cell) = sql_placed(&keys, &table, &class, &id, Some(&row)).unwrap();
        assert_eq!(key, sql_place_key(&table, &class, &id, Some(&row)).unwrap());
        assert_eq!(cell, sql_cell(&keys, &table, &class, &id, Some(&row)).unwrap());
        let iid = row_iid(&keys, &table, &class, &id, Some(&row)).unwrap();
        assert_eq!(cell, Cell::At(iid.cell()), "the cell is the row's iid's first eight bytes");
        assert_eq!(cell.place(), sql_place(&keys, &class, &key), "the cell lies in the place its key locates");
        assert_eq!(sql_placed(&keys, &table, &PlacementClass::Home, &id, Some(&row)).unwrap(), (Vec::new(), Cell::Home), "a home row has no cell");
        let refused = sql_placed(&keys, &table, &class, &id, None).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY);
    }

    #[test]
    fn a_sql_place_key_is_equal_on_both_sides_of_a_split_and_a_rebuild() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let table = TableRef::new("public", "orders");
        let class = PlacementClass::PartitionBy { column: "region".into() };
        let cells = StructFields::from([("_id".into(), Value::I64(1)), ("region".into(), Value::Utf8("eu".into()))]);
        let kept = sql_place_key(&table, &class, &EntityId::Integer(1), Some(&cells)).unwrap();
        let adopted = sql_place_key(&table, &class, &EntityId::Integer(2), Some(&cells)).unwrap();
        assert_eq!(kept, adopted, "two rows of one locality value share one key");
        assert_eq!(sql_place(&keys, &class, &kept), sql_place(&keys, &class, &adopted));
        let by_id = PlacementClass::PartitionBy { column: "_id".into() };
        assert_eq!(sql_place_key(&table, &by_id, &EntityId::Integer(1), None).unwrap(), EntityId::Integer(1).handle_bytes());
        let refused = sql_place_key(&table, &class, &EntityId::Integer(1), None).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY);
    }

    #[test]
    fn a_typed_row_s_cell_is_its_iid_s_first_eight_bytes_and_a_derived_row_takes_its_base_row_s() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let table = TableRef::new("app", "items");
        let class = PlacementClass::PartitionBy { column: KEY_PREFIX_COLUMN.into() };
        let key = rtdb_storage_encoding::row_key::row_key(b"alpha", b"r1");
        let iid = row_iid(&keys, &class, &table, &key).unwrap();
        let place = place_in(&keys, &class, b"alpha");
        assert_eq!(cell_in(&keys, &table, place, &key), Cell::At(iid.cell()), "the cell is the iid's first eight bytes");
        assert_eq!(Cell::of(place, &iid), cell_in(&keys, &table, place, &key));
        assert_eq!(cell_in(&keys, &table, Place::Home, &key), Cell::Home);
        let other = rtdb_storage_encoding::row_key::row_key(b"alpha", b"r2");
        assert_eq!(cell_in(&keys, &table, place, &other).place(), place, "two rows of a place lie in its cells");
        assert_ne!(cell_in(&keys, &table, place, &other), cell_in(&keys, &table, place, &key), "and, by their digests, at their own");
        let held = Iid::derived(&iid, &[7; 12]);
        assert_eq!(Cell::of(place, &held), Cell::of(place, &iid), "a derived row routes to its base row's owner");
    }

    #[test]
    fn row_and_publication_agree_for_borrowed_and_escaped_places() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let table = TableRef::new("app", "items");
        let class = PlacementClass::PartitionBy { column: KEY_PREFIX_COLUMN.into() };
        for prefix in [b"alpha".as_slice(), b"a\0b\0", b""] {
            let key = rtdb_storage_encoding::row_key::row_key(prefix, b"row\0id");
            let place = place_in(&keys, &class, prefix);
            let iid = keys.table(&table).at(place, &EntityId::Binary(key.clone()));
            assert_eq!(row_iid(&keys, &class, &table, &key).unwrap(), iid);
            assert_eq!(cell_for_key(&keys, &class, &table, &key), Some(Cell::At(iid.cell())));
            assert_eq!(cell_for_key(&keys, &PlacementClass::Home, &table, &key), Some(Cell::Home));
        }
        assert_eq!(cell_for_key(&keys, &class, &table, b"a\0\x02"), None);
        assert_eq!(cell_for_key(&keys, &PlacementClass::Home, &table, b"a\0\x02"), None);
        assert!(row_iid(&keys, &class, &table, b"a\0\x02").is_err());
    }

    #[test]
    fn a_placed_table_refuses_a_key_that_names_no_place() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let class = PlacementClass::PartitionBy { column: KEY_PREFIX_COLUMN.into() };
        let refused = row_iid(&keys, &class, &TableRef::new("app", "items"), &[0]).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY);
    }


}
