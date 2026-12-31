use super::*;

use rtdb_storage_encoding::id::{Locality, PlacedBy, locality};
use std::borrow::Cow;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placement_step;
use placement_step::LocalityKey;

/// The iid a row of `table`, placed by `class`, is keyed under (SHARD-v1 §7): its 16-byte iid at `Home`, otherwise
/// its place, taken from its locality value, then twelve bytes of its entity digest. A row placed by `_id` takes its
/// locality value from `id`; any other row from its put's `document`.
/// Refuses [`PLACEMENT_LOCALITY`] for a delete or erase by id of a table placed by another column, which names no
/// locality value, and for a put whose locality value is absent, null or of a type no id takes.
pub fn row_iid(
    keys: &rtdb_keys::lineage::LineageKeys, table: &TableRef, class: &PlacementClass, id: &EntityId, document: Option<&StructFields<Value>>,
) -> Result<Iid> {
    Ok(match locality_value(table, class, id, document)? {
        None => keys.row_iid(table, id),
        Some(locality) => keys.row_iid_at(table, keys.place_of(class, &locality), id),
    })
}

fn column_locality_id(value: &Value) -> Result<Option<EntityId>> {
    placement_step::stated(matches!(value, Value::Null | Value::Undefined), value).map(Value::owned_entity_id).transpose()
}

/// The locality value that places a row of `table` under `class` (SHARD-v1 §7), the one derivation [`row_iid`] and
/// [`sql_place_key`] share: `None` at `Home`, the row's `id` where it is placed by
/// `_id`, otherwise the value its put's `document` holds in the locality column.
/// Refuses [`PLACEMENT_LOCALITY`] as [`row_iid`] does.
pub(super) fn locality_value(
    table: &TableRef, class: &PlacementClass, id: &EntityId, document: Option<&StructFields<Value>>,
) -> Result<Option<EntityId>> {
    let by = class.placed_by();
    let column = class.column().unwrap_or_default();
    let held = document.filter(|_| matches!(by, PlacedBy::Column)).and_then(|document| document.get(column))
        .map(column_locality_id).transpose()
        .map_err(|_| Anomaly::from_code(crate::errors::PLACEMENT_LOCALITY,
            format!("The locality column {column} of {table} holds a value no id takes")))?
        .flatten().map(Cow::Owned);
    match locality(by, Cow::Borrowed(id), held) {
        Locality::Home => Ok(None),
        Locality::At(value) => Ok(Some(value.into_owned())),
        Locality::Missing => Err(Anomaly::from_code(crate::errors::PLACEMENT_LOCALITY,
            format!("A write to {table} needs its locality column {column}"))),
    }
}

/// A SQL row's canonical place key: empty at Home, otherwise the handle of the same locality value its IID uses.
pub fn sql_place_key(
    table: &TableRef, class: &PlacementClass, id: &EntityId, document: Option<&StructFields<Value>>,
) -> Result<Vec<u8>> {
    Ok(locality_value(table, class, id, document)?.map_or_else(Vec::new, |locality| locality.handle_bytes()))
}

/// A SQL row's cell (SHARD-v2 R57 §1): `Cell::Home` at `Home`, otherwise the first eight bytes of the iid [`row_iid`] gives
/// it. It is the placer's other answer beside [`sql_place_key`]: the key names the place, and the cell names the owner
/// within it, from the one derivation the iid uses. Refuses [`PLACEMENT_LOCALITY`] as [`row_iid`] does.
pub fn sql_cell(
    keys: &rtdb_keys::lineage::LineageKeys, table: &TableRef, class: &PlacementClass, id: &EntityId, document: Option<&StructFields<Value>>,
) -> Result<rtdb_domain::cell::Cell> {
    if class.is_home() {
        return Ok(rtdb_domain::cell::Cell::Home);
    }
    Ok(rtdb_domain::cell::Cell::At(row_iid(keys, table, class, id, document)?.cell()))
}

/// A SQL row's canonical place key and its cell, from the one derivation of its locality value (SHARD-v2 R57 §1): what
/// [`sql_place_key`] and [`sql_cell`] answer, together. A derived entry of the row (an index entry, a deadline slot, a held
/// copy) lies at the cell this gives, so its place key and its owner never disagree.
pub fn sql_placed(
    keys: &rtdb_keys::lineage::LineageKeys, table: &TableRef, class: &PlacementClass, id: &EntityId, document: Option<&StructFields<Value>>,
) -> Result<(Vec<u8>, rtdb_domain::cell::Cell)> {
    let placed = locality_value(table, class, id, document)?.map(|locality| {
        let place = keys.place_of(class, &locality);
        let iid = keys.row_iid_at(table, place, id);
        (locality.handle_bytes(), rtdb_domain::cell::Cell::of(place, &iid))
    });
    Ok(placement_step::placed_or_home(placed, rtdb_domain::cell::Cell::Home))
}

/// Locates the row IID place named by a canonical SQL place key.
pub fn sql_place(keys: &rtdb_keys::lineage::LineageKeys, class: &PlacementClass, key: &[u8]) -> Place {
    let locality = match placement_step::locality_key(key, EntityId::from_handle_bytes(key)) {
        LocalityKey::Typed(id) => id,
        LocalityKey::Binary(bytes) => EntityId::Binary(bytes.to_vec()),
    };
    keys.place_of(class, &locality)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_keys_place_the_decoded_value_and_unreadable_keys_place_all_the_bytes() {
        let keys = rtdb_keys::lineage::LineageKeys::derive(&[7; 32]).unwrap();
        let class = PlacementClass::PartitionBy { column: "region".into() };
        for id in [EntityId::Integer(i64::MIN), EntityId::String(String::new()), EntityId::Binary(vec![0, 1])] {
            let key = id.handle_bytes();
            assert_eq!(sql_place(&keys, &class, &key), keys.place_of(&class, &id));
            assert_eq!(sql_place(&keys, &PlacementClass::Home, &key), Place::Home);
        }
        for key in [vec![], vec![2, 1], vec![0, 0xff], vec![0xff, 9]] {
            let expected = keys.place_of(&class, &EntityId::Binary(key.clone()));
            assert_eq!(sql_place(&keys, &class, &key), expected);
        }
    }
}
