//! The commit judge of escrowed bounds (SHARD-v2 R59, R45): a write that changes a bounded total spends against the bound at the
//! commit, in the same batch.
//!
//! Every row the batch puts, deletes or erases contributes its signed change of the bounded quantity (the row count, or the bound's
//! `Int64` sum) to the bound its scope columns name, charged to the owner of the row ([`Predecessor::bound_owner`]). Each owner's net
//! change of each bound is then judged by [`rtdb_budget::escrow::bound::judge`] over the rows at the batch's cut:
//!
//! - within the owner's live headroom, the block row alone changes: a local add;
//! - past it, the parent row lends, and the batch writes the parent and the block: at N = 1 both lie at `Home` and it stays a local
//!   write, at N > 1 it is an `Xact` between the block's owner and the parent's;
//! - past what is free, every other owner's headroom is folded back at the same cut, and the batch writes every block it moved;
//! - only then, where the spend still does not fit, the batch is refused [`Refusal::CapacityExceeded`], naming the bound and
//!   carrying the one fit/full bit ([`Capacity`]).
//!
//! A bound on a governed table is an R45 constraint over the labels its scope fixes (every label, where its scope fixes none). The
//! writer's clearance decides which of two paths a spend past the reclaim takes, never whether it is judged: a writer whose
//! clearance dominates the bound's domain is refused as above; a writer the bound is above is never refused on fit, so it learns
//! nothing of whether the spend fits ([`OnFull::Owe`]): the batch commits, and what free could not cover is owed as the parent's
//! `debt`, against which every later spend of a cleared writer is judged (`max + debt`, as after a lowering).
//!
//! A bound lives as long as the definition declaring it ([`ended`]): a batch that drops its table, or redefines it without the bound
//! (lifted, or its index dropped), deletes its parent and every block its parent lists, in the same commit, and a table the batch
//! drops or defines anew spends against every bound unlent, reading no row of the generation before. A block the judge empties is
//! deleted, never written empty, so a parent lists every block row there is. A redefine that moves only the maximum rewrites no row:
//! the next movement of the bound sets it ([`BoundRow::set_max`]), and a lowering binds at once, since headroom lent under a higher
//! maximum is not spendable ([`BlockRow::live_headroom`]).
//!
//! A row the judge needs and the predecessor has not read answers [`Refusal::BoundUnread`]: the resolver reads it and judges the
//! whole batch again at the same cut, so the outcome is the one serial execution gives. A refund or a credit is never refused.
//!
//! What a block has spent is what its owner's stored rows hold of the quantity, expired or not: an expired row's quantity is refunded
//! when the sweep removes it, and an erase refunds nothing from a total that keeps what is erased.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_budget::escrow::bound::{self as ledger, BlockRow, Borrowed, BoundRow, Judged, OnFull};

use super::{AtCommit, Overlay};
use crate::{
    bound::{self, BoundKey},
    model::{IndexKind, PLACE, Row, TableDef, TableName, TotalBound, Value},
    submit::{Capacity, DeleteValidTime, Predecessor, Refusal, SystemOrigin, Write},
};

/// A bounded total of a table.
struct Bounded<'d> {
    index: &'d str,
    bound: &'d TotalBound,
    /// An erase keeps the row's contribution in the total.
    keeps_erased: bool,
}

fn bounded(def: &TableDef) -> Vec<Bounded<'_>> {
    def.indexes.iter().filter_map(|index| match &index.kind {
        IndexKind::Total { bound: Some(bound), keeps_erased, .. } => Some(Bounded { index: &index.name, bound, keeps_erased: *keeps_erased }),
        _ => None,
    }).collect()
}

/// What `row` adds to the bounded quantity: one row, or its sum column.
fn quantity(bound: &TotalBound, row: &Row) -> i128 {
    if bound.sum.is_empty() {
        return 1;
    }
    match row.columns.get(&bound.sum) {
        Some(Value::Int64(value)) => i128::from(*value),
        _ => 0,
    }
}

/// A row the predecessor holds, or one it has not read.
enum Read {
    Row(Option<Row>),
    Unread,
}

fn read<V: Predecessor>(view: &AtCommit<'_, V>, table: &TableName, key: &[u8]) -> Result<Read, Refusal> {
    match view.view.versions(table, key) {
        Ok(rows) => Ok(Read::Row(rows.iter().find(|row| row.valid.contains(view.time)).cloned())),
        Err(Refusal::EvidenceUnavailable) => Ok(Read::Unread),
        Err(refusal) => Err(refusal),
    }
}

/// Why a bound could not be judged yet: rows still to read, or a refusal.
enum Unread {
    Keys(Vec<(TableName, Vec<u8>)>),
    Refused(Refusal),
}

impl From<Refusal> for Unread {
    fn from(refusal: Refusal) -> Self { Self::Refused(refusal) }
}

/// The domain an R45 constraint covers (SHARD-v2 R59, R45): for a bound on a governed table, the label its scope fixes, or every
/// label where the scope holds no label column. A writer whose clearance dominates it is cleared for the bound.
struct Domain {
    governed: bool,
    label: Option<Vec<u8>>,
}

impl Domain {
    /// The domain of a runtime bound, which no table declares and no label governs.
    const RUNTIME: Self = Self { governed: false, label: None };

    /// The domain of a bound over `scope`, judged on a table whose label column is `column` (`None`: an ungoverned table), for a
    /// row of its scope group.
    fn of(column: Option<&str>, scope: &[String], row: &Row) -> Self {
        let label = column.filter(|column| scope.iter().any(|scoped| scoped == column)).and_then(|column| match column {
            PLACE => Some(row.place.clone()),
            column => match row.columns.get(column) {
                Some(Value::Binary(label)) => Some(label.clone()),
                _ => None,
            },
        }).filter(|label| !label.is_empty());
        Self { governed: column.is_some(), label }
    }

    /// Whether the writer `view` judges for is cleared for the bound: may learn its fit/full bit, and be refused on it.
    fn cleared<V: Predecessor>(&self, view: &AtCommit<'_, V>) -> bool { view.visibility.require(self.governed, self.label.as_deref()).is_ok() }
}

/// What one bound holds at the cut as the judge has read and moved it.
struct Held {
    max: u64,
    /// The values of the bound's scope columns, its identity in a refusal: what the batch's own rows hold.
    scope: Vec<Value>,
    /// The writer is cleared for the bound's domain ([`Domain::cleared`]): a spend that does not fit is refused, else owed as debt.
    cleared: bool,
    /// The batch drops or defines its table anew: every bound starts unlent, and no row of the table's earlier generation is read.
    fresh: bool,
    /// Each owner's signed net change of the bound in this batch.
    spends: BTreeMap<u64, i128>,
    parent: Option<BoundRow>,
    blocks: BTreeMap<u64, BlockRow>,
    moved_parent: bool,
    moved: BTreeSet<u64>,
}

impl Held {
    fn new(max: u64, scope: Vec<Value>, cleared: bool, fresh: bool) -> Self {
        Self {
            max, scope, cleared, fresh, spends: BTreeMap::new(), parent: None, blocks: BTreeMap::new(), moved_parent: false,
            moved: BTreeSet::new(),
        }
    }

    /// What a spend of this bound that does not fit after the reclaim does: the writer's clearance decides (R45).
    const fn on_full(&self) -> OnFull { if self.cleared { OnFull::Refuse } else { OnFull::Owe } }

    /// `owner`'s block, read once. A block row is written whenever a parent lists its owner, so a listed owner whose block reads as
    /// absent lies where this read did not reach, and is unread.
    fn block<V: Predecessor>(&mut self, view: &AtCommit<'_, V>, key: &BoundKey, owner: u64, listed: bool) -> Result<BlockRow, Unread> {
        if let Some(block) = self.blocks.get(&owner) {
            return Ok(*block);
        }
        if self.fresh {
            self.blocks.insert(owner, BlockRow::default());
            return Ok(BlockRow::default());
        }
        let table = bound::bound_blocks_table().table;
        let storage = key.block_key(owner);
        let block = match read(view, &table, &storage)? {
            Read::Row(Some(row)) => bound::read_block(&row).ok_or(Refusal::EvidenceUnavailable)?,
            Read::Row(None) if !listed => BlockRow::default(),
            Read::Row(None) | Read::Unread => return Err(Unread::Keys(vec![(table, storage)])),
        };
        self.blocks.insert(owner, block);
        Ok(block)
    }

    /// The bound's parent, read once; a bound never lent is all free.
    fn parent<V: Predecessor>(&mut self, view: &AtCommit<'_, V>, key: &BoundKey) -> Result<BoundRow, Unread> {
        if let Some(parent) = &self.parent {
            return Ok(parent.clone());
        }
        if self.fresh {
            self.parent = Some(BoundRow::new(self.max));
            return Ok(BoundRow::new(self.max));
        }
        let table = bound::bounds_table().table;
        let storage = key.parent_key();
        let parent = match read(view, &table, &storage)? {
            Read::Row(Some(row)) => bound::read_parent(&row).ok_or(Refusal::EvidenceUnavailable)?,
            Read::Row(None) => BoundRow::new(self.max),
            Read::Unread => return Err(Unread::Keys(vec![(table, storage)])),
        };
        self.parent = Some(parent.clone());
        Ok(parent)
    }

    /// Every block `parent` lists but `owner`'s: the reclaim at one cut reads all of them, or none is judged.
    fn others<V: Predecessor>(&mut self, view: &AtCommit<'_, V>, key: &BoundKey, parent: &BoundRow, owner: u64) -> Result<BTreeMap<u64, BlockRow>, Unread> {
        let mut others = BTreeMap::new();
        let mut unread = Vec::new();
        for other in parent.owners().filter(|other| *other != owner) {
            match self.block(view, key, other, true) {
                Ok(block) => { others.insert(other, block); }
                Err(Unread::Keys(keys)) => unread.extend(keys),
                Err(refused) => return Err(refused),
            }
        }
        if unread.is_empty() { Ok(others) } else { Err(Unread::Keys(unread)) }
    }
}

/// The bound rows the batch's `writes` move, judged at the commit's time: the writes to append, or the refusal.
pub(super) fn spend<V: Predecessor>(view: &AtCommit<'_, V>, overlay: &Overlay<'_, V>, writes: &[Write]) -> Result<Vec<Write>, Refusal> {
    let time = view.time;
    // Each row the batch changed, once, with whether only an erase changed it.
    let mut changed: BTreeMap<(TableName, Vec<u8>), bool> = BTreeMap::new();
    for write in writes {
        match write {
            Write::Put { table, row } => { changed.insert((table.clone(), row.key()), false); }
            Write::Delete { table, key, .. } => { changed.insert((table.clone(), key.clone()), false); }
            Write::Erase { table, key, .. } => { changed.entry((table.clone(), key.clone())).or_insert(true); }
            Write::Define { .. } | Write::Drop(_) | Write::EndExpiries { .. } | Write::FoldExpired { .. } => {}
        }
    }
    let mut held: BTreeMap<BoundKey, Held> = BTreeMap::new();
    for ((table, key), erase_only) in &changed {
        if bound::is_bound_table(table) { continue; }
        let Some(def) = overlay.definition(table)? else { continue };
        let totals = bounded(&def);
        if totals.is_empty() { continue; }
        let before = if overlay.fresh.contains(table) {
            None
        } else {
            view.view.versions(table, key)?.iter().find(|row| row.valid.contains(time)).cloned()
        };
        let after = overlay.stored(table, key)?;
        let owner = view.view.bound_owner(table, key);
        let label = overlay.label_column(table);
        let fresh = overlay.fresh.contains(table);
        for total in totals.iter().filter(|total| !(*erase_only && total.keeps_erased)) {
            for (row, sign) in [(before.as_ref(), -1i128), (after.as_ref(), 1)] {
                let Some(row) = row else { continue };
                let entry = held.entry(BoundKey::of(table, total.index, total.bound, row)).or_insert_with(|| {
                    let cleared = Domain::of(label, &total.bound.scope, row).cleared(view);
                    Held::new(total.bound.max, bound::scope_values(total.bound, row), cleared, fresh)
                });
                *entry.spends.entry(owner).or_insert(0) += sign * quantity(total.bound, row);
            }
        }
    }
    let mut unread = Vec::new();
    for (key, state) in &mut held {
        match judge_bound(view, key, state) {
            Ok(()) => {}
            Err(Unread::Keys(keys)) => unread.extend(keys),
            Err(Unread::Refused(refusal)) => return Err(refusal),
        }
    }
    if !unread.is_empty() {
        return Err(Refusal::BoundUnread { keys: unread });
    }
    let mut moved = Vec::new();
    for (key, state) in held {
        if state.moved_parent && let Some(parent) = &state.parent {
            moved.push(Write::Put { table: bound::bounds_table().table, row: bound::parent_row(&key, parent) });
        }
        for owner in &state.moved {
            let block = &state.blocks[owner];
            // An emptied block is deleted: its parent no longer lists its owner, and a parent lists every block row there is.
            moved.push(if block.granted() == 0 {
                delete(bound::bound_blocks_table().table, key.block_key(*owner))
            } else {
                Write::Put { table: bound::bound_blocks_table().table, row: bound::block_row(&key, *owner, block) }
            });
        }
    }
    Ok(moved)
}

fn delete(table: TableName, key: Vec<u8>) -> Write { Write::Delete { table, key, valid: DeleteValidTime::FromCommit } }

/// The bound rows the batch's definitions end (SHARD-v2 R59): for each table it drops or defines anew, every bound of its committed
/// definition, and for each table it redefines, every bound the new definition no longer declares ([`bound::ending`]). Each ended
/// bound's parent, read whole at `Home` through its table's key range ([`bound::parents_of`]), is deleted, and so is every block the
/// parent lists: each lies at the shard its key names, which deletes it as it folds this definition. Appended before the batch's
/// spends, so a bound the batch starts afresh writes over them.
pub(super) fn ended<V: Predecessor>(view: &AtCommit<'_, V>, overlay: &Overlay<'_, V>, writes: &[Write]) -> Result<Vec<Write>, Refusal> {
    let defined: BTreeSet<&TableName> = writes.iter().filter_map(|write| match write {
        Write::Define { def, .. } => Some(&def.table),
        Write::Drop(table) => Some(table),
        Write::Put { .. } | Write::Delete { .. } | Write::Erase { .. } | Write::EndExpiries { .. } | Write::FoldExpired { .. } => None,
    }).collect();
    let mut deletes = Vec::new();
    for table in defined {
        let Some(committed) = view.definition(table)? else { continue };
        let next = if overlay.fresh.contains(table) { None } else { overlay.definition(table)? };
        let ending: BTreeSet<&str> = bound::ending(&committed.def, next.as_ref()).collect();
        if ending.is_empty() {
            continue;
        }
        for row in view.view.visible(&bound::bounds_table().table, &bound::parents_of(table))? {
            if !row.valid.contains(view.time) { continue; }
            let Some(key) = bound::read_parent_key(row).filter(|key| key.table == *table && row.key() == key.parent_key()) else { continue };
            if !ending.contains(key.index.as_str()) { continue; }
            let parent = bound::read_parent(row).ok_or(Refusal::EvidenceUnavailable)?;
            deletes.push(delete(bound::bounds_table().table, key.parent_key()));
            deletes.extend(parent.owners().map(|owner| delete(bound::bound_blocks_table().table, key.block_key(owner))));
        }
    }
    Ok(deletes)
}

/// Every owner's net change of one bound, refunds first (they never refuse, and what they return a reclaim folds back), each judged
/// over the rows as the earlier ones left them.
fn judge_bound<V: Predecessor>(view: &AtCommit<'_, V>, key: &BoundKey, bound: &mut Held) -> Result<(), Unread> {
    let mut spends: Vec<(u64, i128)> = bound.spends.iter().map(|(owner, delta)| (*owner, *delta)).filter(|(_, delta)| *delta != 0).collect();
    spends.sort_by_key(|(_, delta)| *delta);
    for (owner, delta) in spends {
        let delta = i64::try_from(delta).unwrap_or(if delta > 0 { i64::MAX } else { i64::MIN });
        let block = bound.block(view, key, owner, false)?;
        let (mut parent, mut others) = (None, None);
        loop {
            match ledger::judge(owner, block, delta, bound.max, view.time, parent.as_ref(), others.as_ref(), bound.on_full()) {
                Judged::Local(after) => {
                    if after != block {
                        bound.moved.insert(owner);
                    }
                    bound.blocks.insert(owner, after);
                    break;
                }
                Judged::Borrowed { bound: lent, block } => {
                    bound.parent = Some(lent);
                    bound.moved_parent = true;
                    bound.blocks.insert(owner, block);
                    bound.moved.insert(owner);
                    break;
                }
                // A spend owed as debt by a writer the bound is above moves the rows as a reclaim does: it commits.
                Judged::Reclaimed { bound: lent, block, others: folded } | Judged::Owed { bound: lent, block, others: folded } => {
                    bound.parent = Some(lent);
                    bound.moved_parent = true;
                    bound.blocks.insert(owner, block);
                    bound.moved.insert(owner);
                    for (other, folded) in folded {
                        if bound.blocks.get(&other) != Some(&folded) {
                            bound.moved.insert(other);
                        }
                        bound.blocks.insert(other, folded);
                    }
                    break;
                }
                Judged::Refused(refused) => {
                    let capacity = Capacity::refused(key.table.clone(), key.index.clone(), bound.scope.clone(), bound.cleared, refused.full());
                    return Err(Unread::Refused(capacity));
                }
                Judged::NeedsParent => parent = Some(bound.parent(view, key)?),
                Judged::NeedsBlocks(_) => {
                    let read = parent.clone().unwrap_or_else(|| BoundRow::new(bound.max));
                    others = Some(bound.others(view, key, &read, owner)?);
                }
            }
        }
    }
    Ok(())
}

fn refusal(unread: Unread) -> Refusal {
    match unread {
        Unread::Keys(keys) => Refusal::BoundUnread { keys },
        Unread::Refused(refusal) => refusal,
    }
}

/// The rows a system `Xact` moves (SHARD-v2 R59): the runtime's own movement of escrowed bounds, decided alone in its submission and
/// judged at its commit over the rows read at one cut, as a client's spend is. It writes `sys.bounds` and `sys.bound_blocks` and
/// nothing else. A borrow that does not fit once no other owner holds any headroom is refused [`Refusal::CapacityExceeded`]: a
/// runtime bound's domain is no label's, so the runtime moving it is cleared for it.
pub(super) fn system<V: Predecessor>(view: &AtCommit<'_, V>, origin: &SystemOrigin) -> Result<Vec<Write>, Refusal> {
    match origin {
        SystemOrigin::EscrowBorrow { bound, max, owner, held, need } => escrow_borrow(view, &bound.key(), *max, *owner, *held, *need),
        SystemOrigin::Reclaim { bound, max, owner, held } => give_back(view, &bound.key(), *max, *owner, *held),
        SystemOrigin::Fold { from, to, bounds } => {
            let mut writes = Vec::new();
            let mut unread = Vec::new();
            for id in bounds {
                match fold(view, id, *from, *to) {
                    Ok(moved) => writes.extend(moved),
                    Err(Unread::Keys(keys)) => unread.extend(keys),
                    Err(Unread::Refused(refusal)) => return Err(refusal),
                }
            }
            if unread.is_empty() { Ok(writes) } else { Err(Refusal::BoundUnread { keys: unread }) }
        }
    }
}

/// The parent's and the blocks' rows a movement of `key` leaves: the parent, then each owner's block in `moved` that changed, an
/// emptied one deleted, so a parent lists every block row there is.
fn moved_rows(key: &BoundKey, parent: &BoundRow, read: &BTreeMap<u64, BlockRow>, moved: &BTreeMap<u64, BlockRow>) -> Vec<Write> {
    let mut writes = vec![Write::Put { table: bound::bounds_table().table, row: bound::parent_row(key, parent) }];
    for (owner, block) in moved.iter().filter(|(owner, block)| read.get(owner) != Some(block)) {
        if block.granted() == 0 {
            writes.push(delete(bound::bound_blocks_table().table, key.block_key(*owner)));
            continue;
        }
        writes.push(Write::Put { table: bound::bound_blocks_table().table, row: bound::block_row(key, *owner, block) });
    }
    writes
}

/// An owner's borrow (or renewal) of its block of the runtime bound `key`, stating that it holds `held`
/// ([`ledger::borrow`]).
fn escrow_borrow<V: Predecessor>(view: &AtCommit<'_, V>, key: &BoundKey, max: u64, owner: u64, held: u64, need: u64) -> Result<Vec<Write>, Refusal> {
    let mut state = Held::new(max, Vec::new(), Domain::RUNTIME.cleared(view), false);
    let parent = state.parent(view, key).map_err(refusal)?;
    let block = state.block(view, key, owner, parent.blocks.contains_key(&owner)).map_err(refusal)?;
    let mut others = None;
    loop {
        match ledger::borrow(owner, block, held, need, max, view.time, &parent, others.as_ref()) {
            Borrowed::Lent { bound: lent, block: after, others: folded } | Borrowed::Waiting { bound: lent, block: after, others: folded } => {
                let mut read = others.unwrap_or_default();
                read.insert(owner, block);
                let mut moved = folded;
                moved.insert(owner, after);
                return Ok(moved_rows(key, &lent, &read, &moved));
            }
            Borrowed::Refused(refused) => {
                return Err(Capacity::refused(key.table.clone(), key.index.clone(), Vec::new(), state.cleared, refused.full()));
            }
            Borrowed::NeedsBlocks(_) => others = Some(state.others(view, key, &parent, owner).map_err(refusal)?),
        }
    }
}

/// An owner gives its block of the runtime bound `key` back at `held` ([`BoundRow::give_back`]). Nothing moves for an owner the
/// parent neither lists nor asked, holding nothing.
fn give_back<V: Predecessor>(view: &AtCommit<'_, V>, key: &BoundKey, max: u64, owner: u64, held: u64) -> Result<Vec<Write>, Refusal> {
    let mut state = Held::new(max, Vec::new(), Domain::RUNTIME.cleared(view), false);
    let mut parent = state.parent(view, key).map_err(refusal)?;
    let listed = parent.blocks.contains_key(&owner);
    if !listed && !parent.asked.contains(&owner) && held == 0 {
        return Ok(Vec::new());
    }
    let block = state.block(view, key, owner, listed).map_err(refusal)?;
    parent.set_max(max);
    let mut after = block;
    parent.give_back(owner, &mut after, held);
    Ok(moved_rows(key, &parent, &BTreeMap::from([(owner, block)]), &BTreeMap::from([(owner, after)])))
}

/// A row of `table` at `key` read at the cut, a row another shard holds being unread.
fn stored<V: Predecessor>(view: &AtCommit<'_, V>, table: &TableName, key: Vec<u8>) -> Result<Option<Row>, Unread> {
    match read(view, table, &key)? {
        Read::Row(row) => Ok(row),
        Read::Unread => Err(Unread::Keys(vec![(table.clone(), key)])),
    }
}

/// `from`'s block of the bound `id` folded into `to`'s ([`BoundRow::fold_into`]): its headroom back to the parent, what it spent into
/// `to`'s block, and its row deleted where `to` is another owner, so the parent lists it no more. Nothing for a bound with no parent
/// (dropped with its table) or one that does not list `from`.
fn fold<V: Predecessor>(view: &AtCommit<'_, V>, id: &[u8; 32], from: u64, to: u64) -> Result<Vec<Write>, Unread> {
    let (parents, blocks) = (bound::bounds_table().table, bound::bound_blocks_table().table);
    let Some(row) = stored(view, &parents, bound::parent_key_of(id))? else { return Ok(Vec::new()) };
    let (Some(mut parent), Some(key)) = (bound::read_parent(&row), bound::read_parent_key(&row)) else {
        return Err(Unread::Refused(Refusal::EvidenceUnavailable));
    };
    if key.id() != *id || (!parent.blocks.contains_key(&from) && !parent.asked.contains(&from)) {
        return Ok(Vec::new());
    }
    let block = |owner: u64| -> Result<BlockRow, Unread> {
        match stored(view, &blocks, bound::block_key_of(id, owner)) {
            Ok(Some(row)) => bound::read_block(&row).ok_or(Unread::Refused(Refusal::EvidenceUnavailable)),
            Ok(None) if !parent.blocks.contains_key(&owner) => Ok(BlockRow::default()),
            Ok(None) => Err(Unread::Keys(vec![(blocks.clone(), bound::block_key_of(id, owner))])),
            Err(unread) => Err(unread),
        }
    };
    let (ended, receiver) = match (block(from), block(to)) {
        (Ok(ended), Ok(receiver)) => (ended, receiver),
        (Err(Unread::Keys(mut a)), Err(Unread::Keys(b))) => {
            a.extend(b);
            return Err(Unread::Keys(a));
        }
        (Err(unread), _) | (_, Err(unread)) => return Err(unread),
    };
    let (mut ended_after, mut receiver_after) = (ended, receiver);
    if from == to {
        parent.fold(from, &mut ended_after);
        parent.asked.remove(&from);
        return Ok(moved_rows(&key, &parent, &BTreeMap::from([(from, ended)]), &BTreeMap::from([(from, ended_after)])));
    }
    parent.fold_into(from, &mut ended_after, to, &mut receiver_after);
    let mut writes = moved_rows(&key, &parent, &BTreeMap::from([(to, receiver)]), &BTreeMap::from([(to, receiver_after)]));
    writes.push(Write::Delete { table: blocks, key: bound::block_key_of(id, from), valid: DeleteValidTime::All });
    Ok(writes)
}
