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
//! - only then, where the spend still does not fit, the batch is refused [`Refusal::CapacityExceeded`].
//!
//! A bound on a governed table is an R45 constraint over the labels its scope fixes (every label, where its scope fixes none): a
//! batch that moves one its writer's clearance does not dominate is refused [`Refusal::ConstraintAboveWriter`] before any bound is
//! judged, so it learns nothing of whether a spend fits.
//!
//! A row the judge needs and the predecessor has not read answers [`Refusal::BoundUnread`]: the resolver reads it and judges the
//! whole batch again at the same cut, so the outcome is the one serial execution gives. A refund or a credit is never refused.
//!
//! What a block has spent is what its owner's stored rows hold of the quantity, expired or not: an expired row's quantity is refunded
//! when the sweep removes it, and an erase refunds nothing from a total that keeps what is erased.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_budget::escrow::bound::{self as ledger, BlockRow, BoundRow, Judged};

use super::{AtCommit, Overlay};
use crate::{
    bound::{self, BoundKey},
    model::{IndexKind, PLACE, Row, TableDef, TableName, TotalBound, Value},
    submit::{Predecessor, Refusal, Write},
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

/// The domain an R45 constraint covers, which its writer's clearance must dominate (SHARD-v2 R59, R45): for a bound on a governed
/// table, the label its scope fixes, or every label where the scope holds no label column.
struct Domain {
    governed: bool,
    label: Option<Vec<u8>>,
}

impl Domain {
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
}

/// What one bound holds at the cut as the judge has read and moved it.
struct Held {
    max: u64,
    domain: Domain,
    /// Each owner's signed net change of the bound in this batch.
    spends: BTreeMap<u64, i128>,
    parent: Option<BoundRow>,
    blocks: BTreeMap<u64, BlockRow>,
    moved_parent: bool,
    moved: BTreeSet<u64>,
}

impl Held {
    fn new(max: u64, domain: Domain) -> Self {
        Self { max, domain, spends: BTreeMap::new(), parent: None, blocks: BTreeMap::new(), moved_parent: false, moved: BTreeSet::new() }
    }

    /// `owner`'s block, read once. A block row is written whenever a parent lists its owner, so a listed owner whose block reads as
    /// absent lies where this read did not reach, and is unread.
    fn block<V: Predecessor>(&mut self, view: &AtCommit<'_, V>, key: &BoundKey, owner: u64, listed: bool) -> Result<BlockRow, Unread> {
        if let Some(block) = self.blocks.get(&owner) {
            return Ok(*block);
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
        for total in totals.iter().filter(|total| !(*erase_only && total.keeps_erased)) {
            for (row, sign) in [(before.as_ref(), -1i128), (after.as_ref(), 1)] {
                let Some(row) = row else { continue };
                let entry = held.entry(BoundKey::of(table, total.index, total.bound, row))
                    .or_insert_with(|| Held::new(total.bound.max, Domain::of(label, &total.bound.scope, row)));
                *entry.spends.entry(owner).or_insert(0) += sign * quantity(total.bound, row);
            }
        }
    }
    // R45: every bound the batch moves is cleared before any is judged, so no fit/full bit reaches a writer it is above.
    for state in held.values().filter(|state| state.spends.values().any(|delta| *delta != 0)) {
        view.visibility.require(state.domain.governed, state.domain.label.as_deref()).map_err(|_| Refusal::ConstraintAboveWriter)?;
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
            moved.push(Write::Put { table: bound::bound_blocks_table().table, row: bound::block_row(&key, *owner, &state.blocks[owner]) });
        }
    }
    Ok(moved)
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
            match ledger::judge(owner, block, delta, bound.max, view.time, parent.as_ref(), others.as_ref()) {
                Judged::Local(after) => {
                    bound.blocks.insert(owner, after);
                    bound.moved.insert(owner);
                    break;
                }
                Judged::Borrowed { bound: lent, block } => {
                    bound.parent = Some(lent);
                    bound.moved_parent = true;
                    bound.blocks.insert(owner, block);
                    bound.moved.insert(owner);
                    break;
                }
                Judged::Reclaimed { bound: lent, block, others: folded } => {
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
                Judged::Refused(_) => return Err(Unread::Refused(Refusal::CapacityExceeded)),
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
