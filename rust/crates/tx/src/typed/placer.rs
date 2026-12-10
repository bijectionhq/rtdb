//! Where a typed row lies (SHARD-v2): the one placer, table-aware.
//!
//! A typed row's key carries its logical place (`rtdb_value::place::row_key`), and a table declared with `place_by` is
//! placed by that place: the catalog holds `Declaration::Place(PlaceBy { column: KEY_PLACE_COLUMN })` for it and for each of its
//! index tables, the same declaration SQL `PLACE BY` makes, and a row's physical [`Place`] is the one
//! `LineageKeys::place_of` gives that class for the logical place's bytes. A table with no declaration stays at `Home`,
//! whatever its rows' logical places are, so every shard locates its rows exactly as it did before placement.
//!
//! Every consumer that follows a typed row's logical place across ownership moves locates it here: the routers, the
//! source-place holds, the kept-total carries, the deadline slots a handoff moves, the expiry sweep's `owns` filter, the
//! text statistics epochs and the ranked reads. A name is located by its table, never by its bytes alone.

use rtdb_keys::lineage::{LineageKeys, RowIids};
use rtdb_value::{
    error::{Anomaly, Result},
    id::{EntityId, Iid, KEY_PLACE_COLUMN, Place, PlacementClass, TableRef},
    ordered::StructFields,
    value::Value,
};

use crate::transact::HeadState;

/// Locates the logical place `name` of `table` at a [`Place`], at `head`'s catalog: [`declared_place`] in every database.
/// A writer holds it as the one function its tests replace, with the same signature, to put a place on another owner
/// without hashing one.
pub type TypedPlaces = fn(&HeadState, &TableRef, &[u8]) -> Place;

/// The place the logical place `name` lies at in a table of placement class `class`: `Home` for a table not placed.
pub fn place_in(keys: &LineageKeys, class: &PlacementClass, name: &[u8]) -> Place {
    keys.place_of(class, &EntityId::Binary(name.to_vec()))
}

/// A logical place's canonical bytes: what a router scope, a held copy, a carry or a signed entry's prefix names. A typed
/// row's are the place its key carries; a SQL row's are [`sql_place_key`]'s, empty at `Home`.
pub type PlaceBytes = Vec<u8>;

/// The canonical place bytes of the SQL row `id` of `table`, placed by `class`, whose put carries `document`: empty at
/// `Home`, otherwise the typed handle of the row's locality value ([`EntityId::handle_bytes`]).
/// This is the one SQL place key. It takes the locality value from the derivation `Snapshot::row_iid` keys the row under
/// (`rtdb_fold_persisted::live::locality_value`) and [`sql_place`] locates it by the placer
/// `ResolvedTransact::retaining_places_and_routers` follows, so a row, its signed entries, its repair and backfill, its
/// text checkpoint keys, its router scope and its capture selection name one place before and after a split, a merge or a
/// handoff, and an owner that adopts or erases the place rebuilds the same bytes from the row.
/// Refuses [`PLACEMENT_LOCALITY`](rtdb_fold_persisted::errors::PLACEMENT_LOCALITY) as `row_iid` does.
pub fn sql_place_key(
    table: &TableRef, class: &PlacementClass, id: &EntityId, document: Option<&StructFields<Value>>,
) -> Result<PlaceBytes> {
    Ok(rtdb_fold_persisted::live::locality_value(table, class, id, document)?
        .map_or_else(PlaceBytes::new, |locality| locality.handle_bytes()))
}

/// The [`Place`] a SQL place key `key` lies at under `class`: `Home` for the empty key of a table not placed, otherwise
/// the place `row_iid` takes for the locality value the key's handle names.
/// A key that is no handle (which [`sql_place_key`] never produces) is located as the typed placer locates a name.
pub fn sql_place(keys: &LineageKeys, class: &PlacementClass, key: &[u8]) -> Place {
    match EntityId::from_handle_bytes(key) {
        Ok(locality) if !key.is_empty() => keys.place_of(class, &locality),
        _ => place_in(keys, class, key),
    }
}

/// The place the logical place `name` of `table` lies at under `head`'s catalog: the one placer. A typed table's names
/// are the places its keys carry; any other table is a SQL table, whose names are [`sql_place_key`]'s.
pub fn declared_place(head: &HeadState, table: &TableRef, name: &[u8]) -> Place {
    let snapshot = head.snapshot();
    if rtdb_typed::model::typed_table(&table.schema, &table.table) {
        place_in(snapshot.lineage_keys(), snapshot.placement(table), name)
    } else {
        sql_place(snapshot.lineage_keys(), snapshot.placement(table), name)
    }
}

/// The iid of the typed row stored at `key` of `table`, whose placement class is `class`: its 16-byte iid at `Home`, and
/// for a table placed by its key's place, the iid at the place [`place_in`] gives that place, so a row is read where it
/// is written.
/// Refuses [`PLACEMENT_LOCALITY`](rtdb_fold_persisted::errors::PLACEMENT_LOCALITY) a placed table's key that names no place.
pub fn row_iid(keys: &LineageKeys, class: &PlacementClass, table: &TableRef, key: &[u8]) -> Result<Iid> {
    let id = EntityId::Binary(key.to_vec());
    let locality = rtdb_value::place::split_key(key).map(|(place, _)| EntityId::Binary(place.to_vec()));
    RowIids::new(keys.table(table), class.clone()).of(&id, locality.as_ref()).ok_or_else(|| Anomaly::from_code(
        rtdb_fold_persisted::errors::PLACEMENT_LOCALITY, format!("A row of {table} keyed without a place cannot be located"),
    ))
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
}

impl std::fmt::Debug for Locator {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("Locator(..)") }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEYS_SECRET: [u8; 32] = [0x5a; 32];

    #[test]
    fn a_table_not_placed_locates_every_name_at_home_and_a_placed_one_at_the_hash_of_the_name() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        assert_eq!(place_in(&keys, &PlacementClass::Home, b"alpha"), Place::Home);
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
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
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let key = rtdb_value::place::row_key(b"alpha", b"r1");
        let iid = row_iid(&keys, &class, &table, &key).unwrap();
        let Place::At(prefix) = place_in(&keys, &class, b"alpha") else { panic!("a placed table lies at a prefix") };
        assert_eq!(iid.0[..4], prefix);
        assert_eq!(row_iid(&keys, &PlacementClass::Home, &table, &key).unwrap(), keys.table(&table).of(&EntityId::Binary(key.clone())));
        let other = rtdb_value::place::row_key(b"beta", b"r1");
        assert_ne!(row_iid(&keys, &class, &table, &other).unwrap().0[..4], prefix);
    }

    #[test]
    fn a_sql_place_key_is_empty_at_home_and_locates_the_place_the_row_iid_takes() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let table = TableRef::new("public", "orders");
        let class = PlacementClass::PlaceBy { column: "region".into() };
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
    fn a_sql_place_key_is_equal_on_both_sides_of_a_split_and_a_rebuild() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let table = TableRef::new("public", "orders");
        let class = PlacementClass::PlaceBy { column: "region".into() };
        let cells = StructFields::from([("_id".into(), Value::I64(1)), ("region".into(), Value::Utf8("eu".into()))]);
        let kept = sql_place_key(&table, &class, &EntityId::Integer(1), Some(&cells)).unwrap();
        let adopted = sql_place_key(&table, &class, &EntityId::Integer(2), Some(&cells)).unwrap();
        assert_eq!(kept, adopted, "two rows of one locality value share one key");
        assert_eq!(sql_place(&keys, &class, &kept), sql_place(&keys, &class, &adopted));
        let by_id = PlacementClass::PlaceBy { column: "_id".into() };
        assert_eq!(sql_place_key(&table, &by_id, &EntityId::Integer(1), None).unwrap(), EntityId::Integer(1).handle_bytes());
        let refused = sql_place_key(&table, &class, &EntityId::Integer(1), None).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY);
    }

    #[test]
    fn a_placed_table_refuses_a_key_that_names_no_place() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let refused = row_iid(&keys, &class, &TableRef::new("app", "items"), &[0]).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY);
    }
}
