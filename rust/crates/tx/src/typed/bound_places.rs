//! Where an escrowed bound's rows lie (SHARD-v2 R59): the parent row (`sys.bounds`) at the owner of its unplaced key's cell, `Home`'s,
//! and each block row (`sys.bound_blocks`) at the shard its key's place names, shard-local and routed by no placement.
//!
//! A decision that moves a row lying at a shard other than the one deciding it is an `Xact` with that shard: a borrow or a refill
//! writes the parent, a reclaim writes every other owner's block. A spend within its owner's headroom writes only its own block,
//! so it stays the owner's single-shard write. At N = 1 every row lies at `Home` and none of this reaches another shard.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_typed::{bound::{block_owner_of_key, bound_blocks_table, bounds_table, read_parent, read_parent_key}, model::{Defined, ID, Row, TableDef}};
use rtdb_value::{cell::Cell, error::{Anomaly, Result}, id::EntityId, value::Value as Stored};

use crate::transact::Effect;

/// The shard the block row `effect` writes lies at, `None` for any other effect.
pub fn block_shard(effect: &Effect) -> Option<ShardId> {
    let (table, id) = match effect {
        Effect::Put { table, cells, .. } => (table, cells.get("_id")?.owned_entity_id().ok()?),
        Effect::Delete { table, id, .. } | Effect::Erase { table, id } => (table, id.clone()),
        _ => return None,
    };
    if *table != bound_blocks_table().table.table_ref() {
        return None;
    }
    let EntityId::Binary(key) = id else { return None };
    Some(ShardId(u32::try_from(block_owner_of_key(&key)?).ok()?))
}

/// A pending merge of an owner that gave every range to home. This is derived from the durable placement (R87 §2.7.3).
pub fn merging_giver(placement: &ShardPlacement, owner: ShardId) -> bool {
    placement.stream_of(owner).and_then(|stream| placement.merged_stream(stream.database()))
        .is_some_and(|merge| merge.ended().is_none())
}

/// A bound that still lists a giver cannot lend or reclaim while the giver's block is being carried or folded.
pub(crate) fn folding_owner(placement: &ShardPlacement, owner: ShardId) -> bool {
    merging_giver(placement, owner) || (placement.epoch(owner).is_none()
        && placement.merged_streams().any(|(_, merge)| merge.shard() == owner && merge.ended().is_some()))
}

/// The shard responsible for the block rows `owner`'s key names. A merge carries these rows to home before they can be used there.
/// A fork or restore can also inherit blocks of owners its placement no longer names (SHARD-v2 R59, R87 §2.7.3–§2.7.4).
pub fn block_holder(placement: &ShardPlacement, owner: ShardId) -> ShardId {
    if placement.epoch(owner).is_some() && !merging_giver(placement, owner) { owner } else { ShardId::HOME }
}

/// Whether `effect` writes a bound's parent row.
pub fn writes_parent(effect: &Effect) -> bool {
    matches!(effect, Effect::Put { table, .. } | Effect::Delete { table, .. } if *table == bounds_table().table.table_ref())
}

/// The shards other than `own` that the bound rows of `effects` lie at by `placement`: the parent's owner for a borrow, a refill
/// or a reclaim, and each other owner whose block a reclaim folded. Empty for a spend within its owner's own block.
pub fn bound_shards(effects: &[Effect], placement: &ShardPlacement, own: ShardId) -> BTreeSet<ShardId> {
    let mut shards: BTreeSet<ShardId> = effects.iter().filter_map(block_shard).map(|owner| block_holder(placement, owner)).collect();
    if effects.iter().any(writes_parent) {
        shards.insert(placement.owner(Cell::Home).shard);
    }
    shards.remove(&own);
    shards
}

/// The rows a range read of `sys.bounds` or `sys.bound_blocks` (`table`) holds, each row's newest put, as the shard that holds them
/// reads its own: the blocks a handoff, a restore or a fork folds, and the parents a fork's child finds (SHARD-v2 R59).
pub fn stored_bound_rows(table: &TableDef, rows: &[Vec<StoredEvent>]) -> Result<Vec<Row>> {
    let defined = Defined::fresh(table.clone());
    rows.iter().filter_map(|history| history.first()).filter_map(|event| match &event.operation {
        StoredOperation::Put(cells) => Some((event, cells)),
        _ => None,
    }).map(|(event, cells)| {
        let Some(Stored::Binary(key)) = cells.get(ID) else {
            return Err(Anomaly::from_code(crate::errors::STORED_ROW, format!("A row of {} has no binary _id", table.table)));
        };
        super::cells::row(&defined, key, event.valid_time, cells)
    }).collect()
}

/// The owners the parent rows `parents` list (a block or an ask) that `live` does not name, each with the ids of the bounds that list
/// it, ascending (SHARD-v2 R59): a fork's child or a declared loss inherits the rows of owners that do not exist there, and whoever
/// opens over them folds each into its own, by one system `Xact` per owner, before it admits a write. `live` is the owners the
/// opening still has: home alone while the database is unplaced, home and the shards its placement names above.
pub fn absent_owners(parents: &[Row], live: impl Fn(u64) -> bool) -> BTreeMap<u64, Vec<[u8; 32]>> {
    let mut absent: BTreeMap<u64, Vec<[u8; 32]>> = BTreeMap::new();
    for row in parents {
        let (Some(key), Some(parent)) = (read_parent_key(row), read_parent(row)) else { continue };
        for owner in parent.owners().chain(parent.asked.iter().copied()) {
            if !live(owner) {
                absent.entry(owner).or_default().push(key.id());
            }
        }
    }
    for bounds in absent.values_mut() {
        bounds.sort();
        bounds.dedup();
    }
    absent
}

#[cfg(test)]
mod tests {
    use rtdb_typed::{bound::BoundKey, model::TableName};
    use rtdb_value::{ordered::StructFields, time::Interval, value::Value};

    use super::*;
    use crate::transact::{ByPlace, Owns, OwnedBy};

    fn key() -> BoundKey { BoundKey { table: TableName::new("app", "seats").unwrap(), index: "charges".into(), scope: b"[]".to_vec() } }

    fn put(table: &rtdb_typed::model::TableDef, key: Vec<u8>) -> Effect {
        Effect::Put { table: table.table.table_ref(), valid: Interval::ALL, cells: StructFields::from([("_id".to_owned(), Value::Binary(key))]) }
    }

    /// Shards 3 and 5 placed, each on its own range.
    fn placed() -> ShardPlacement {
        use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
        [(3u32, 0x40u8), (5, 0x80)].into_iter().enumerate().fold(ShardPlacement::default(), |placement, (n, (shard, start))| {
            let place = PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([start + 0x20, 0, 0, 0]) };
            let record = ShardRecord::Place { places: vec![place], shard: ShardId(shard), epoch: 1, seat: None };
            placement.fold_record(&record, 1 + n as u64).expect("a Place folds")
        })
    }

    #[test]
    fn a_block_lies_at_the_shard_its_key_names_and_the_parent_at_homes_owner() {
        let placement = placed();
        let own_block = put(&bound_blocks_table(), key().block_key(3));
        assert_eq!(block_shard(&own_block), Some(ShardId(3)));
        assert!(bound_shards(std::slice::from_ref(&own_block), &placement, ShardId(3)).is_empty(), "a spend within its own block stays local");
        let borrow = [own_block.clone(), put(&bounds_table(), key().parent_key())];
        assert_eq!(bound_shards(&borrow, &placement, ShardId(3)), BTreeSet::from([ShardId::HOME]), "a borrow is an Xact with the parent's owner");
        let reclaim = [own_block, put(&bound_blocks_table(), key().block_key(5))];
        assert_eq!(bound_shards(&reclaim, &placement, ShardId(3)), BTreeSet::from([ShardId(5)]), "a reclaim writes the other owner's block");
    }

    #[test]
    fn each_shard_keeps_its_own_block_of_a_shared_decision() {
        let placement = placed();
        let block = put(&bound_blocks_table(), key().block_key(5));
        let shard = |id| block_shard(&block).is_some_and(|owner| OwnedBy { placement: &placement, shard: ShardId(id) }.shard_local(owner));
        assert!(shard(5) && !shard(3) && !shard(0), "only the shard the block's key names keeps it");
        assert!(ByPlace::new(|_| true).shard_local(ShardId(5)), "one owner of every place holds every block");
    }

    #[test]
    fn a_block_of_an_owner_the_placement_does_not_name_lies_at_home() {
        let unplaced = ShardPlacement::default();
        assert_eq!(block_holder(&unplaced, ShardId(7)), ShardId::HOME, "a fork's child inherits blocks of owners that do not exist there");
        let inherited = put(&bound_blocks_table(), key().block_key(7));
        assert!(bound_shards(&[inherited, put(&bounds_table(), key().parent_key())], &unplaced, ShardId::HOME).is_empty(),
            "home folds an absent owner's block by its own write");
        assert_eq!(block_holder(&placed(), ShardId(5)), ShardId(5));
    }

    /// Fixtures are guesses (unrun): `parent_row` builds the `sys.bounds` row a parent holds.
    #[test]
    fn the_owners_an_opening_does_not_have_are_listed_with_the_bounds_that_list_them() {
        use rtdb_budget::escrow::bound::BoundRow;
        let mut parent = BoundRow::new(8);
        parent.blocks.extend([(0, 2), (3, 2), (7, 1)]);
        parent.asked.insert(9);
        let rows = [rtdb_typed::bound::parent_row(&key(), &parent)];
        let absent = absent_owners(&rows, |owner| owner == 0);
        assert_eq!(absent.keys().copied().collect::<Vec<_>>(), [3, 7, 9], "home is live; a block and an ask of another owner are absent");
        assert!(absent.values().all(|bounds| bounds == &vec![key().id()]));
        assert!(absent_owners(&rows, |_| true).is_empty(), "an opening that has every owner folds nothing");
    }
}
