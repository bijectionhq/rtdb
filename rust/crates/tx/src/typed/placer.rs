//! Where a typed row lies (SHARD-v2): the one placer, table-aware.
//!
//! A typed row's key carries its logical place (`rtdb_value::place::row_key`), and a table declared with `place_by` is
//! placed by that place: the catalog holds `Declaration::Place(PlaceBy { column: KEY_PLACE_COLUMN })` for it and for each of its
//! index tables, the same declaration SQL `PLACE BY` makes, and a row's physical [`Place`] is the one
//! `LineageKeys::place_of` gives that class for the logical place's bytes. A table with no declaration stays at `Home`,
//! whatever its rows' logical places are, so every shard locates its rows exactly as it did before placement.
//!
//! **The cell** (SHARD-v2 R57 §1). Ownership is decided by a row's cell, `iid[0..4] ‖ iid[4..8]`: its place, then the first four
//! bytes of its own keyed digest. A derived entry (an index entry, a deadline slot, a held copy, a witness row) lies at its
//! base row's cell, never at the hash of its own key, so a write after a split is not an Xact merely because of its derived
//! entries: every consumer asks [`Locator::cell`] or [`declared_cell`], the one placer, for the base row's key. A derived
//! row that has an iid of its own builds it with [`rtdb_value::id::Iid::derived`], the base row's `iid[0..8]` then eight
//! bytes of its own digest, so routing by the iid reaches the base row's owner.
//!
//! Every consumer that follows a typed row's logical place across ownership moves locates it here: the routers, the
//! source-place holds, the kept-total carries, the deadline slots a handoff moves, the expiry sweep's `owns` filter, the
//! text statistics epochs and the ranked reads. A name is located by its table, never by its bytes alone.

use rtdb_keys::lineage::LineageKeys;
use rtdb_typed::fence::FenceNamespace;
use rtdb_fold_persisted::live::sql_place;
use rtdb_value::{
    cell::Cell,
    error::{Anomaly, Result},
    id::{EntityId, Iid, KEY_PLACE_COLUMN, Place, PlacementClass, RowIids, TableRef},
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

/// The place the logical place `name` of `table` lies at under `head`'s catalog: the one placer. A typed table's names
/// are the places its keys carry; any other table is a SQL table, whose names are [`rtdb_fold_persisted::live::sql_place_key`]'s.
pub fn declared_place(head: &HeadState, table: &TableRef, name: &[u8]) -> Place {
    let snapshot = head.snapshot();
    if rtdb_typed::model::typed_table(&table.schema, &table.table) {
        family_place(snapshot.lineage_keys(), snapshot.placement(table), snapshot.tenancy_namespace(table), name)
    } else {
        sql_place(snapshot.lineage_keys(), snapshot.placement(table), name)
    }
}

/// The prefix of a declared typed place, including the namespace for a sliced family.
pub(crate) fn family_place(keys: &LineageKeys, class: &PlacementClass, namespace: Option<FenceNamespace>, name: &[u8]) -> Place {
    match namespace {
        Some(namespace) => Place::At(keys.slice_place(class.group(), &namespace.0, rtdb_value::place::family_of(name))),
        None => place_in(keys, class, name),
    }
}

/// The cell of a typed storage key under an explicitly chosen placement declaration.
pub(crate) fn cell_for_key(
    keys: &LineageKeys, class: &PlacementClass, namespace: Option<FenceNamespace>, table: &TableRef, key: &[u8],
) -> Result<Cell> {
    if let Some(namespace) = namespace {
        let (iid, _) = sliced_address(keys, class, namespace, table, key)?;
        return Ok(Cell::At(iid.cell()));
    }
    let Some((name, _)) = rtdb_value::place::split_key(key) else { return Ok(Cell::Home); };
    Ok(cell_in(keys, table, place_in(keys, class, name), key))
}

/// The declared row coordinate within its physical place.
/// A sliced row requires the coordinate in its member name; a row of any other table uses the keyed digest.
pub fn coordinate_of(keys: &LineageKeys, table: &TableRef, key: &[u8], sliced: bool) -> Result<u32> {
    if sliced {
        return rtdb_value::place::split_key(key).and_then(|(name, _)| rtdb_value::place::member_coordinate(name))
            .ok_or_else(malformed_member);
    }
    Ok(keys.row_coordinate(table, key))
}

fn malformed_member() -> Anomaly {
    Anomaly::from_code(crate::errors::SLICE_COORDINATE_MALFORMED,
        "A sliced place requires a member beginning with eight lowercase hexadecimal digits")
}

/// The cell of the typed row stored at `key` of `table` lying at `place`: `Home` at `Home`, otherwise `place` and the row's
/// coordinate. The one placer's cell, whichever function located `place`.
pub fn cell_in(keys: &LineageKeys, table: &TableRef, place: Place, key: &[u8]) -> Cell {
    match place {
        Place::Home => Cell::Home,
        Place::At(_) => Cell::in_place(place, coordinate_of(keys, table, key, false).expect("ordinary keys always have a digest coordinate")),
    }
}

/// The cell of the typed row stored at `key` of `table` under `head`'s catalog: [`declared_place`] of its key's place, and its
/// coordinate. A key that names no place lies at `Home`. A derived entry of the row lies at this cell too.
pub fn declared_cell(head: &HeadState, table: &TableRef, key: &[u8]) -> Cell {
    let snapshot = head.snapshot();
    if let Some(namespace) = snapshot.tenancy_namespace(table) {
        return cell_for_key(snapshot.lineage_keys(), snapshot.placement(table), Some(namespace), table, key)
            .unwrap_or(Cell::Home);
    }
    match rtdb_value::place::split_key(key) {
        Some((name, _)) => cell_in(snapshot.lineage_keys(), table, declared_place(head, table, name), key),
        None => Cell::Home,
    }
}

/// A typed base row's cell and advisory owner at the same captured catalog (R87 §5).
/// This derives a route for the storage key even if the row has never been written.
pub fn place_row(head: &HeadState, table: &rtdb_typed::model::TableName, key: &[u8]) -> Result<(Cell, rtdb_format::log_record::shard::ShardId)> {
    use rtdb_typed::model::MAX_KEY_BYTES;
    if !rtdb_value::place::split_key(key).is_some_and(|(place, id)| {
        (1..=MAX_KEY_BYTES).contains(&place.len()) && (1..=MAX_KEY_BYTES).contains(&id.len())
    }) {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY, "A typed storage key requires a place and an id"));
    }
    let table = table.table_ref();
    if !head.snapshot().contains_table(&table)
        && head.meta.definition(&table, head.meta.head().basis).is_none()
        && !rtdb_typed::bound::is_parent_table(&table)
    {
        return Err(Anomaly::from_code(crate::errors::UNKNOWN_TABLE, format!("The catalog has no table {table}")));
    }
    let cell = sliced_cell(head, &table, key)?.unwrap_or_else(|| declared_cell(head, &table, key));
    Ok((cell, head.meta.shard_placement().owner(cell).shard))
}

/// A sliced row's cell at the captured head, or `None` for a table with ordinary placement.
pub fn sliced_cell(head: &HeadState, table: &TableRef, key: &[u8]) -> Result<Option<Cell>> {
    let Some(namespace) = head.meta.index().tenancy_namespace(table, head.meta.head().basis) else {
        return Ok(None);
    };
    let snapshot = head.snapshot();
    let (iid, _) = sliced_address(snapshot.lineage_keys(), snapshot.placement(table), namespace, table, key)?;
    Ok(Some(Cell::At(iid.cell())))
}

/// The checked physical address of a sliced typed row. The placement declaration remains separate from the TxBatch class.
pub(crate) fn sliced_address(
    keys: &LineageKeys, class: &PlacementClass, namespace: FenceNamespace, table: &TableRef, key: &[u8],
) -> Result<(Iid, [u8; rtdb_format::event::KEY_CHECK_WIDTH])> {
    if table.table.contains('$') {
        let place = rtdb_typed::seek::posting_place(table, key).ok_or_else(malformed_member)?;
        return keys.sliced_address_in(class.group(), &namespace.0, table, &place, key).ok_or_else(malformed_member);
    }
    keys.sliced_row_address(class.group(), &namespace.0, table, key).ok_or_else(malformed_member)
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

    /// The cell of the row stored at `key` of `table`, at the place this placer gives its key's logical place: the cell its
    /// derived entries lie at too (SHARD-v2 R57 §1). A key that names no place lies at `Home`.
    pub fn cell(&self, table: &TableRef, key: &[u8]) -> Cell {
        if self.head.snapshot().tenancy_namespace(table).is_some() {
            return declared_cell(&self.head, table, key);
        }
        match rtdb_value::place::split_key(key) {
            Some((name, _)) => cell_in(self.head.snapshot().lineage_keys(), table, self.place(table, name), key),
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

    #[test]
    fn each_sliced_posting_uses_its_source_cell_and_its_own_digest() -> Result<()> {
        use rtdb_typed::{model::TableName, seek::{self, Index}};

        let keyring = rtdb_keys::memory::lineage_keys();
        let table = TableName::new("app", "custody").unwrap();
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let namespace = FenceNamespace([5; 32]);
        let place = b"custody\0deadbeef";
        let id = b"member";
        let key = rtdb_value::place::row_key(place, id);
        let (base, base_check) = sliced_address(&keyring, &class, namespace, &table.table_ref(), &key)?;
        for (index, key) in [
            (Index::Places, seek::places_key(place)),
            (Index::Changes, seek::changes_key(place, 1, id)),
            (Index::Expires, seek::expires_key(place, 41, id)),
            (Index::Units, seek::units_key(b"unit", &key)),
        ] {
            let (posting, check) = sliced_address(&keyring, &class, namespace, &index.of(&table), &key)?;
            assert_eq!(posting.cell(), base.cell());
            assert_ne!(posting, base);
            assert_ne!(check, base_check);
        }
        Ok(())
    }
    use rtdb_value::{ordered::StructFields, value::Value};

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
    fn a_sql_row_s_place_key_and_cell_come_from_one_derivation_and_agree_with_its_iid() {
        use rtdb_fold_persisted::live::{row_iid, sql_cell, sql_placed};
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let table = TableRef::new("public", "orders");
        let class = PlacementClass::PlaceBy { column: "region".into() };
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
    fn a_typed_row_s_cell_is_its_iid_s_first_eight_bytes_and_a_derived_row_takes_its_base_row_s() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let table = TableRef::new("app", "items");
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let key = rtdb_value::place::row_key(b"alpha", b"r1");
        let iid = row_iid(&keys, &class, &table, &key).unwrap();
        let place = place_in(&keys, &class, b"alpha");
        assert_eq!(cell_in(&keys, &table, place, &key), Cell::At(iid.cell()), "the cell is the iid's first eight bytes");
        assert_eq!(Cell::of(place, &iid), cell_in(&keys, &table, place, &key));
        assert_eq!(cell_in(&keys, &table, Place::Home, &key), Cell::Home);
        let other = rtdb_value::place::row_key(b"alpha", b"r2");
        assert_eq!(cell_in(&keys, &table, place, &other).place(), place, "two rows of a place lie in its cells");
        assert_ne!(cell_in(&keys, &table, place, &other), cell_in(&keys, &table, place, &key), "and, by their digests, at their own");
        let held = Iid::derived(&iid, &[7; 12]);
        assert_eq!(Cell::of(place, &held), Cell::of(place, &iid), "a derived row routes to its base row's owner");
    }

    #[test]
    fn a_placed_table_refuses_a_key_that_names_no_place() {
        let keys = LineageKeys::derive(&KEYS_SECRET).unwrap();
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let refused = row_iid(&keys, &class, &TableRef::new("app", "items"), &[0]).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY);
    }

    #[test]
    fn a_place_hint_follows_handoff_while_a_base_rows_cell_stays_the_same() {
        use rtdb_fold_persisted::{catalog::PageCache, history::DbHead};
        use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
        let store = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let table = rtdb_typed::bound::bounds_table().table;
        let before = HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
            PageCache::new(budget), rtdb_format::trie::TrieConfig::default(), LineageKeys::derive(&KEYS_SECRET).unwrap());
        let key = rtdb_value::place::row_key(b"bound", b"unwritten-parent");
        let (Cell::At(cell), ShardId::HOME) = place_row(&before, &table, &key).unwrap() else { panic!("a placed key at home's range") };
        let moved = before.meta.fold_shard_record(&ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: cell.to_be_bytes(), end: cell.checked_add(1).map(u64::to_be_bytes) }],
            shard: ShardId(1), epoch: 1, seat: None,
        }, 1).unwrap();
        let after = before.with_meta(std::sync::Arc::new(moved));
        assert_eq!(place_row(&after, &table, &key).unwrap(), (Cell::At(cell), ShardId(1)));
        assert_eq!(place_row(&after, &table, b"bad").unwrap_err().code, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY);
    }

    #[test]
    fn a_sliced_place_hint_uses_the_member_cell_even_for_an_unwritten_row() -> Result<()> {
        use rtdb_fold_persisted::{catalog::{PageCache, roots::host_inventory}, history::{DbHead, SlicedDefinitions}, meta::BranchTable};
        use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
        use rtdb_typed::{fence::FenceNamespace, model::TableName};
        use rtdb_value::coord::{Cut, SpaceId, TimedCut};
        use rtdb_value::timestamp::Timestamp;

        let store = rtdb_unit_store::memory::writer();
        let keys = LineageKeys::derive(&KEYS_SECRET)?;
        let table = TableName::new("app", "custody").unwrap();
        let table_ref = table.table_ref();
        let inventory = host_inventory();
        let meta = DbHead::genesis([1; 16]);
        let admission = meta.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let sliced = SlicedDefinitions::new([(0, FenceNamespace([5; 32]))].into()).unwrap();
        let meta = meta.admit_schemas(admission, &inventory)?
            .advance(TimedCut { basis: Cut::new([1; 16], 1), system_time: Timestamp(10) })?
            .with_table_definitions(&[(table_ref.clone(), BranchTable::default())], Some(&sliced), Timestamp::MIN)?;
        let head = HeadState::empty(SpaceId([3; 32]), meta, &store,
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)), rtdb_format::trie::TrieConfig::default(), keys.clone())
            .with_declared_placements(&[(table_ref, PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() })].into())?;
        let key = rtdb_value::place::row_key(b"custody\0deadbeef~member", b"unwritten");
        let expected = Cell::in_place(Place::At(keys.slice_place("", &[5; 32], b"custody")), 0xdead_beef);
        let Cell::At(cell) = expected else { unreachable!() };
        assert_eq!(place_row(&head, &table, &key)?, (expected, ShardId::HOME));
        assert_eq!(declared_cell(&head, &table.table_ref(), &key), expected);
        assert_eq!(Locator::new(&head, declared_place).cell(&table.table_ref(), &key), expected);
        assert_eq!(declared_place(&head, &table.table_ref(), b"custody\0deadbeef"), expected.place());
        let put = rtdb_typed::submit::Mutation::Put {
            table: table.clone(),
            row: rtdb_typed::submit::PutRow {
                place: b"custody\0deadbeef~member".to_vec(), id: b"unwritten".to_vec(),
                columns: Default::default(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            },
        };
        let submit = rtdb_typed::submit::Submit {
            database_id: [0; 32], retry_key: vec![1; 16], guards: vec![], ops: vec![put.clone()], alternative: None, within: None,
        };
        assert_eq!(crate::typed::spread::reach(head.snapshot(), &submit).cells(), &std::collections::BTreeSet::from([expected]));
        let part = crate::publication::Part::new(vec![], vec![put], None).unwrap();
        assert!(part.validate_stage(head.snapshot(), crate::publication::PartCell::at(expected)).is_ok());
        assert!(part.validate_stage(head.snapshot(), crate::publication::PartCell::at(Cell::At(cell - 1))).is_err());
        let moved = head.meta.fold_shard_record(&ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: cell.to_be_bytes(), end: cell.checked_add(1).map(u64::to_be_bytes) }],
            shard: ShardId(1), epoch: 1, seat: None,
        }, 2)?;
        let head = head.with_meta(std::sync::Arc::new(moved));
        assert_eq!(place_row(&head, &table, &key)?, (expected, ShardId(1)));
        let malformed = rtdb_value::place::row_key(b"custody\0DEADBEEF", b"row");
        assert_eq!(place_row(&head, &table, &malformed).unwrap_err().code, crate::errors::SLICE_COORDINATE_MALFORMED);
        Ok(())
    }
}
