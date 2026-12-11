//! Where an escrowed bound's rows lie (SHARD-v2 R59, R87 §2.7.1): the parent row (`sys.bounds`) at the owner of its key's cell,
//! and each block row (`sys.bound_blocks`) at the shard its key's place names, shard-local and routed by no placement.
//!
//! A decision that moves a row lying at a shard other than the one deciding it is an `Xact` with that shard: a borrow or a refill
//! writes the parent, a reclaim writes every other owner's block. A spend within its owner's headroom writes only its own block,
//! so it stays the owner's single-shard write. At N = 1 every row lies at `Home` and none of this reaches another shard.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::{head::HeadState, history::ShardPlacement};
use rtdb_format::log_record::shard::ShardId;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_typed::{bound::{BOUND_PLACE, block_owner_of_key, bound_blocks_table, bounds_table, read_parent, read_parent_key}, model::{Defined, ID, Row, TableDef}};
use rtdb_value::{cell::Cell, error::{Anomaly, Result}, id::{EntityId, Place, TableRef}, value::Value as Stored};

use crate::transact::{Effect, ResolvedTransact};

pub(crate) fn legacy_unplaced_bounds() -> Anomaly {
    Anomaly::from_code(crate::errors::FORMAT_UNSUPPORTED, "The database contains legacy unplaced sys.bounds rows")
        .with_context("reason", "legacy-unplaced-bounds".into())
}

/// A durable parent row must already carry its placed IID. Opening never rekeys a legacy checkpoint (R87 §2.7.2).
pub async fn check_opening_bounds(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<()> {
    use rtdb_fold_persisted::{catalog::Admission, persisted::{ReadKey, prefetch}};
    let table = bounds_table().table.table_ref();
    if !head.snapshot().contains_table(&table) { return Ok(()); }
    let keys = BTreeSet::from([ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }]);
    let mut admission = Admission::read(memory)?;
    let rows = prefetch(head, buffers, &keys, head.cut(), &mut admission).await?;
    for (_, events) in rows.range(&table, &[], &[])? {
        for event in events {
            check_parent_event(head, &table, event)?;
        }
    }
    Ok(())
}

fn check_parent_event(head: &HeadState, table: &TableRef, event: &StoredEvent) -> Result<()> {
    let expected = match &event.operation {
        StoredOperation::Put(cells) => match cells.get(ID) {
            Some(Stored::Binary(key)) => Some(super::placer::row_iid(head.snapshot().lineage_keys(), head.snapshot().placement(table), table, key)?),
            _ => return Err(legacy_unplaced_bounds()),
        },
        _ => None,
    };
    let Place::At(prefix) = super::placer::declared_place(head, table, BOUND_PLACE) else {
        return Err(legacy_unplaced_bounds());
    };
    if expected.is_some_and(|iid| iid != event.iid) || event.iid.0[..4] != prefix {
        return Err(legacy_unplaced_bounds());
    }
    Ok(())
}

/// A retained transaction encodes the logical put but records the authored IID in its row addresses (R87 §2.7.2).
pub fn check_replay_bounds(head: &HeadState, tx: &ResolvedTransact) -> Result<()> {
    for effect in tx.effects() {
        let Effect::Put { table, cells, .. } = effect else { continue };
        if !rtdb_typed::bound::is_parent_table(table) { continue; }
        let Some(Stored::Binary(key)) = cells.get(ID) else { return Err(legacy_unplaced_bounds()); };
        let iid = super::placer::row_iid(head.snapshot().lineage_keys(), head.snapshot().placement(table), table, key)?;
        if !tx.row_addresses().is_some_and(|addresses| addresses.has_keyed_iid(table, iid)) {
            return Err(legacy_unplaced_bounds());
        }
    }
    Ok(())
}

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
    match effect {
        Effect::Put { table, .. } | Effect::Delete { table, .. } | Effect::DeletePlaced { table, .. } => rtdb_typed::bound::is_parent_table(table),
        _ => false,
    }
}

fn parent_cell(head: &HeadState, effect: &Effect) -> Option<Cell> {
    if !writes_parent(effect) { return None; }
    let (table, key) = match effect {
        Effect::Put { table, cells, .. } => match cells.get(ID)? {
            Stored::Binary(key) => (table, key.as_slice()),
            _ => return None,
        },
        Effect::Delete { table, id: EntityId::Binary(key), .. }
        | Effect::DeletePlaced { table, id: EntityId::Binary(key), .. } => (table, key.as_slice()),
        _ => return None,
    };
    Some(super::placer::declared_cell(head, table, key))
}

pub(crate) fn effect_owner(head: &HeadState, effect: &Effect) -> Option<ShardId> {
    let placement = head.meta.shard_placement();
    match block_shard(effect) {
        Some(owner) => Some(block_holder(placement, owner)),
        None => parent_cell(head, effect).map(|cell| placement.owner(cell).shard),
    }
}

/// A definition's single global record carries every ended bound delete; each owner applies only its own deletes.
pub(crate) fn definition_delete(head: &HeadState, effect: &Effect) -> Option<ShardId> {
    match effect {
        Effect::Delete { .. } | Effect::DeletePlaced { .. } => effect_owner(head, effect),
        _ => None,
    }
}

/// The shards other than `own` that the bound rows of `effects` lie at by `placement`: the parent's owner for a borrow, a refill
/// or a reclaim, and each other owner whose block a reclaim folded. Empty for a spend within its owner's own block.
pub fn bound_shards<'a>(effects: impl IntoIterator<Item = &'a Effect>, head: &HeadState, own: ShardId) -> BTreeSet<ShardId> {
    effects.into_iter().filter_map(|effect| effect_owner(head, effect)).filter(|&owner| owner != own).collect()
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

    fn head(placement: ShardPlacement) -> HeadState {
        use rtdb_fold_persisted::{catalog::PageCache, history::DbHead};
        let store = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]).with_shard_placement(placement),
            &store, PageCache::new(budget), rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())
    }

    #[test]
    fn a_block_lies_at_the_shard_its_key_names_and_a_borrow_follows_the_parents_cell() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
        let before = head(placed());
        let own_block = put(&bound_blocks_table(), key().block_key(3));
        let parent = put(&bounds_table(), key().parent_key());
        let Some(Cell::At(cell)) = parent_cell(&before, &parent) else { panic!("a bound parent has a key cell") };
        let placement = before.meta.shard_placement().fold_record(&ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: cell.to_be_bytes(), end: cell.checked_add(1).map(u64::to_be_bytes) }],
            shard: ShardId(6), epoch: 1, seat: None,
        }, 3).unwrap();
        let after = head(placement);
        assert_eq!(block_shard(&own_block), Some(ShardId(3)));
        assert!(bound_shards(std::slice::from_ref(&own_block), &after, ShardId(3)).is_empty());
        let borrow = [own_block.clone(), parent];
        assert_eq!(bound_shards(&borrow, &after, ShardId(3)), BTreeSet::from([ShardId(6)]));
        let reclaim = [own_block, put(&bound_blocks_table(), key().block_key(5))];
        assert_eq!(bound_shards(&reclaim, &after, ShardId(3)), BTreeSet::from([ShardId(5)]));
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
        assert!(bound_shards(&[inherited, put(&bounds_table(), key().parent_key())], &head(unplaced), ShardId::HOME).is_empty(),
            "home folds an absent owner's block by its own write");
        assert_eq!(block_holder(&placed(), ShardId(5)), ShardId(5));
    }

    #[test]
    fn an_opening_refuses_an_unplaced_escrow_parent_and_accepts_the_placed_iid() {
        let head = head(ShardPlacement::default());
        let table = bounds_table().table.table_ref();
        let key = key().parent_key();
        let keys = head.snapshot().lineage_keys();
        let placed = super::super::placer::row_iid(keys, head.snapshot().placement(&table), &table, &key).unwrap();
        let legacy = keys.table(&table).of(&EntityId::Binary(key.clone()));
        let event = StoredEvent { position: None, origin: None, key_check: None, entity_key: None, iid: legacy, system_from: rtdb_value::timestamp::Timestamp(1),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([(ID.to_owned(), Value::Binary(key))])),
        };
        assert_eq!(check_parent_event(&head, &table, &event).unwrap_err().code, crate::errors::FORMAT_UNSUPPORTED);
        check_parent_event(&head, &table, &StoredEvent { iid: placed, ..event }).unwrap();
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
