//! Where an escrowed bound's rows lie (SHARD-v2 R59, R87 §2.7.1): the parent row (`sys.bounds`) at the owner of its key's cell,
//! and each block row (`sys.bound_blocks`) at the shard its key's place names, shard-local and routed by no placement.
//!
//! A decision that moves a row lying at a shard other than the one deciding it is an `Xact` with that shard: a borrow or a refill
//! writes the parent, a reclaim writes every other owner's block. A spend within its owner's headroom writes only its own block,
//! so it stays the owner's single-shard write. At N = 1 every row lies at `Home` and none of this reaches another shard.

use rtdb_value::coord::HOME_OWNER;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::head::HeadState;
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
pub fn block_shard(effect: &Effect) -> Option<u32> {
    let (table, id) = match effect {
        Effect::Put { table, cells, .. } => (table, cells.get("_id")?.owned_entity_id().ok()?),
        Effect::Delete { table, id, .. } | Effect::Erase { table, id } => (table, id.clone()),
        _ => return None,
    };
    if *table != bound_blocks_table().table.table_ref() {
        return None;
    }
    let EntityId::Binary(key) = id else { return None };
    Some(u32::try_from(block_owner_of_key(&key)?).ok()?)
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

pub(crate) fn effect_owner(head: &HeadState, effect: &Effect) -> Option<u32> {
    match block_shard(effect) {
        Some(_) => Some(rtdb_value::coord::HOME_OWNER),
        None => parent_cell(head, effect).map(|_| rtdb_value::coord::HOME_OWNER),
    }
}

/// A definition's single global record carries every ended bound delete; each owner applies only its own deletes.
pub(crate) fn definition_delete(head: &HeadState, effect: &Effect) -> Option<u32> {
    match effect {
        Effect::Delete { .. } | Effect::DeletePlaced { .. } => effect_owner(head, effect),
        _ => None,
    }
}

/// The shards other than `own` that the bound rows of `effects` lie at by `placement`: the parent's owner for a borrow, a refill
/// or a reclaim, and each other owner whose block a reclaim folded. Empty for a spend within its owner's own block.
pub fn bound_shards<'a>(effects: impl IntoIterator<Item = &'a Effect>, head: &HeadState, own: u32) -> BTreeSet<u32> {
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
