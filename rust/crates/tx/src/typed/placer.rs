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
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, Iid, KEY_PLACE_COLUMN, Place, PlacementClass, TableRef}};

use crate::transact::HeadState;

/// Locates the logical place `name` of `table` at a [`Place`], at `head`'s catalog: [`declared_place`] in every database.
/// A writer holds it as the one function its tests replace, with the same signature, to put a place on another owner
/// without hashing one.
pub type TypedPlaces = fn(&HeadState, &TableRef, &[u8]) -> Place;

/// The place the logical place `name` lies at in a table of placement class `class`: `Home` for a table not placed.
pub fn place_in(keys: &LineageKeys, class: &PlacementClass, name: &[u8]) -> Place {
    keys.place_of(class, &EntityId::Binary(name.to_vec()))
}

/// The place the logical place `name` of `table` lies at under `head`'s catalog: the one placer.
pub fn declared_place(head: &HeadState, table: &TableRef, name: &[u8]) -> Place {
    let snapshot = head.snapshot();
    place_in(snapshot.lineage_keys(), snapshot.placement(table), name)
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
    fn a_placed_table_refuses_a_key_that_names_no_place() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let refused = row_iid(&keys, &class, &TableRef::new("app", "items"), &[0]).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY);
    }
}
