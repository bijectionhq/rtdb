//! The commit judge of escrowed bounds (SHARD-v2 R59, R45): a write that changes a bounded total spends against the bound at the
//! commit, in the same batch.
//!
//! Every row the batch puts, deletes or erases contributes its signed change of the bounded quantity (the row count, or the bound's
//! `Int64` sum) to the bound its scope columns name, charged to the owner of the row ([`Predecessor::bound_owner`]). Each owner's net
//! change of each bound is then judged by [`crate::bound::ledger::judge`] over the rows at the batch's cut:
//!
//! - within the owner's live headroom, the block row alone changes: a local add;
//! - past it, the parent row lends, and the batch writes the parent and the block: at N = 1 both lie at `Home` and it stays a local
//!   write, at N > 1 it is an `Xact` between the block's owner and the parent's;
//! - past what is free, every other owner's headroom is folded back at the same cut, and the batch writes every block it moved;
//! - only then, where the spend still does not fit, the batch is refused [`Refusal::CapacityExceeded`], naming the bound and
//!   carrying the one fit/full bit ([`Capacity`]).
//!
//! The admitted submit scope is cleared exactly when its opaque token belongs to the selected group.
//! Clearance decides what happens past reclaim.
//! A cleared submit receives the fit/full bit in a refusal.
//! Any other submit commits without a fit verdict, and what free headroom could not cover is owed as the parent's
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

mod prefix;
use prefix::Prefix;

use crate::bound::ledger::{self, BlockRow, BoundRow, Judged, Mode, OnFull};
use rtdb_value::labels::BoundAuthority;

use super::{AtCommit, Overlay};
use crate::{
    bound::{self, BoundKey},
    model::{IndexKind, Row, TableDef, TableName, TotalBound, Value},
    submit::{
        AdmittedBoundFit, BoundContributors, BoundCrossing, BoundDebits, BoundDisposition, BoundGroup, BoundedAdd,
        Branch, Capacity, DeleteValidTime, Lineage, Mutation, Predecessor, Refusal, SubmitSite, Write,
    },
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
pub(super) fn quantity(bound: &TotalBound, row: &Row) -> i128 {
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
        Ok(rows) => {
            let mut active = rows.iter().filter(|row| row.valid.contains(view.time));
            let row = active.next();
            if active.next().is_some() || row.is_some_and(|row| row.key() != key) {
                return Err(Refusal::EvidenceUnavailable);
            }
            Ok(Read::Row(row.cloned()))
        }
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

/// What one bound holds at the cut as the judge has read and moved it.
struct Held {
    max: u64,
    /// The values of the bound's scope columns, its identity in a refusal: what the batch's own rows hold.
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
    fn new(max: u64, fresh: bool) -> Self {
        Self {
            max, fresh, spends: BTreeMap::new(),
            parent: None, blocks: BTreeMap::new(), moved_parent: false,
            moved: BTreeSet::new(),
        }
    }

    fn settle_block(&mut self, owner: u64, before: BlockRow, after: BlockRow) {
        if after != before {
            self.moved.insert(owner);
        }
        self.blocks.insert(owner, after);
    }

    /// `owner`'s block, read once. A block row is written whenever a parent lists its owner, so a listed owner whose block reads as
    /// absent contradicts the parent. Only an unopened key may request another read.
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
            Read::Row(Some(row)) => {
                if bound::block_bound(&row) != Some(key.id()) || bound::block_owner(&row) != Some(owner) {
                    return Err(Refusal::EvidenceUnavailable.into());
                }
                bound::read_block(&row).ok_or(Refusal::EvidenceUnavailable)?
            }
            Read::Row(None) if !listed => BlockRow::default(),
            Read::Row(None) => return Err(Refusal::EvidenceUnavailable.into()),
            Read::Unread => return Err(Unread::Keys(vec![(table, storage)])),
        };
        self.blocks.insert(owner, block);
        Ok(block)
    }

    /// Exact exposure at the common predecessor after folding native headroom.
    fn exposure<V: Predecessor>(&mut self, view: &AtCommit<'_, V>, key: &BoundKey) -> Result<i128, Unread> {
        let parent = self.parent(view, key)?;
        // An exact parent carries spent amounts only. Its conserved account
        // gives the full exposure without reading the individual blocks.
        if parent.mode == Mode::Exact {
            let accounts = parent.accounts().ok_or(Refusal::EvidenceUnavailable)?;
            return parent.exposure(accounts.blocks).ok_or(Refusal::EvidenceUnavailable.into());
        }
        let mut spent = 0u64;
        let mut unread = Vec::new();
        for owner in parent.owners() {
            match self.block(view, key, owner, true) {
                Ok(block) if block.spent.checked_add(block.headroom) == Some(parent.granted(owner))
                    && (block.spent == 0 || !parent.credits.contains_key(&owner)) => {
                    spent = spent.checked_add(block.spent).ok_or(Refusal::EvidenceUnavailable)?;
                }
                Ok(_) => return Err(Refusal::EvidenceUnavailable.into()),
                Err(Unread::Keys(keys)) => unread.extend(keys),
                Err(refused) => return Err(refused),
            }
        }
        if !unread.is_empty() { return Err(Unread::Keys(unread)); }
        parent.exposure(spent).ok_or(Refusal::EvidenceUnavailable.into())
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
            Read::Row(Some(row)) => {
                if bound::read_parent_key(&row).as_ref() != Some(key) {
                    return Err(Refusal::EvidenceUnavailable.into());
                }
                bound::read_parent(&row).ok_or(Refusal::EvidenceUnavailable)?
            }
            Read::Row(None) => BoundRow::new(self.max),
            Read::Unread => return Err(Unread::Keys(vec![(table, storage)])),
        };
        self.parent = Some(parent.clone());
        Ok(parent)
    }

    /// Every block `parent` lists but `owner`'s: the reclaim at one cut reads all of them, or none is judged.
    fn others<V: Predecessor>(&mut self, view: &AtCommit<'_, V>, key: &BoundKey, parent: &BoundRow, owner: u64) -> Result<BTreeMap<u64, BlockRow>, Unread> {
        self.read_blocks(view, key, parent.owners().filter(|other| *other != owner))
    }

    fn read_blocks<V: Predecessor>(
        &mut self, view: &AtCommit<'_, V>, key: &BoundKey, owners: impl Iterator<Item = u64>,
    ) -> Result<BTreeMap<u64, BlockRow>, Unread> {
        let mut others = BTreeMap::new();
        let mut unread = Vec::new();
        for other in owners {
            match self.block(view, key, other, true) {
                Ok(block) => {
                    let parent = self.parent.as_ref().ok_or(Refusal::EvidenceUnavailable)?;
                    if block.spent.checked_add(block.headroom) != Some(parent.granted(other)) {
                        return Err(Refusal::EvidenceUnavailable.into());
                    }
                    others.insert(other, block);
                }
                Err(Unread::Keys(keys)) => unread.extend(keys),
                Err(refused) => return Err(refused),
            }
        }
        if unread.is_empty() { Ok(others) } else { Err(Unread::Keys(unread)) }
    }
}

/// Only the assigned instant contributes to a bound. Keep the opening for owner settlement
/// and advance the current cell for ordered decisions, including an explicit absence after deletion.
struct Address {
    opening: Option<Row>,
    current: Option<Row>,
    erase_only: bool,
}

/// The materialized writes of each mutation, preceded by any successful condition's writes.
pub(super) struct OrderedWrites<'a> {
    pub(super) writes: &'a [Write],
    pub(super) mutation_starts: &'a [(&'a Mutation, usize)],
    pub(super) condition: &'a [BoundedAdd],
    pub(super) branch: Branch,
}

struct GroupPlan {
    key: BoundKey,
    group: BoundGroup,
    fresh: bool,
    opening_max: u64,
    prefix: Prefix,
    contributors: Vec<(SubmitSite, u32)>,
}

impl GroupPlan {
    fn first_crossing<V: Predecessor>(&self, view: &AtCommit<'_, V>) -> Result<Option<Denial>, Unread> {
        let exposure = Held::new(self.opening_max, self.fresh).exposure(view, &self.key)?;
        let Some(step) = self.prefix.first(exposure)? else { return Ok(None) };
        Ok(Some(Denial {
            order: step.order,
            full: exposure >= i128::from(step.max),
            crossing: BoundCrossing {
                site: step.site, mutation_index: step.ordinal,
                headroom: u64::try_from((i128::from(step.max) - exposure).max(0))
                    .map_err(|_| Refusal::EvidenceUnavailable)?,
            },
        }))
    }
}

struct Plan<'v, V> {
    overlay: Overlay<'v, V>,
    addresses: BTreeMap<(TableName, Vec<u8>), Address>,
    introduced: BTreeSet<TableName>,
    groups: Vec<GroupPlan>,
    active: BTreeMap<BoundKey, usize>,
    fresh: BTreeSet<(TableName, String)>,
    fit_keys: BTreeMap<BoundKey, usize>,
    authority: BoundAuthority,
}

impl<'v, V: Predecessor> Plan<'v, V> {
    fn record(
        &mut self, writes: &[Write], table: Option<&TableName>, debits: &BoundDebits,
        site: SubmitSite, ordinal: usize, order: usize,
    ) -> Result<(), Refusal> {
        let invalid = || Refusal::InvalidMutation { mutation: ordinal }.at(site);
        let entries = debits.entries();
        if self.authority != BoundAuthority::Write && entries.iter().any(|debit| debit.disposition == BoundDisposition::OweDebt) {
            return Err(Refusal::Unauthorized);
        }
        let mut dispositions = BTreeMap::new();
        for debit in entries {
            if table != Some(&debit.group.table) { return Err(invalid()); }
            let def = self.overlay.defined(&debit.group.table).map_err(|_| invalid())?;
            if !bound::valid_group(&def, &debit.group) { return Err(invalid()); }
            dispositions.insert(debit.group.bound_key(), debit.disposition);
        }
        let mut deltas = BTreeMap::new();
        for write in writes {
            match write {
                Write::Define { def, lineage, .. } => {
                    if !lineage.evolves() { self.addresses.retain(|(table, _), _| table != &def.table); }
                    self.definition(&def.table, (!matches!(lineage, Lineage::Fresh)).then_some(def))?;
                    self.overlay.record(write)?;
                    continue;
                }
                Write::Drop(table) => {
                    self.addresses.retain(|(name, _), _| name != table);
                    self.definition(table, None)?;
                    self.overlay.record(write)?;
                    continue;
                }
                _ => {}
            }
            let Some((changed, row_key)) = write.row_key() else { continue };
            if bound::is_bound_table(changed) { continue; }
            let Some(def) = self.overlay.definition(changed)? else { continue };
            let totals = bounded(&def);
            if totals.is_empty() && !self.introduced.contains(changed) { continue; }
            let view = self.overlay.view;
            let address = match self.addresses.entry((changed.clone(), row_key)) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let opening = if self.overlay.fresh.contains(changed) {
                        None
                    } else {
                        match read(view, changed, &entry.key().1)? {
                            Read::Row(row) => row,
                            Read::Unread => return Err(Refusal::EvidenceUnavailable),
                        }
                    };
                    entry.insert(Address { current: opening.clone(), opening, erase_only: true })
                }
            };
            let erase = matches!(write, Write::Erase { .. });
            address.erase_only &= erase;
            let after = match write {
                Write::Put { row, .. } if row.valid.contains(view.time) => Some(row.clone()),
                Write::Delete { valid, .. } if valid.at(view.time).contains(view.time) => None,
                Write::Erase { units, .. } if address.current.as_ref().is_some_and(|row| !row.units.is_disjoint(units)) => None,
                _ => continue,
            };
            let before = std::mem::replace(&mut address.current, after);
            if matches!(write, Write::Erase { ends_visible: false, .. }) { continue; }
            for total in totals.into_iter().filter(|total| !(erase && total.keeps_erased)) {
                for (row, sign) in [(&before, -1), (&address.current, 1)] {
                    let Some(row) = row else { continue; };
                    let key = BoundKey::of(changed, total.index, total.bound, row);
                    let index = *self.active.entry(key.clone()).or_insert_with(|| {
                        let group = BoundGroup {
                            table: changed.clone(), index: total.index.to_owned(), scope: bound::scope_values(total.bound, row),
                        };
                        let fresh = self.overlay.fresh.contains(changed)
                            || self.fresh.contains(&(changed.clone(), total.index.to_owned()));
                        self.groups.push(GroupPlan {
                            key, group, fresh, opening_max: total.bound.max, prefix: Prefix::default(), contributors: Vec::new(),
                        });
                        self.groups.len() - 1
                    });
                    let (delta, _) = deltas.entry(index).or_insert((0i128, total.bound.max));
                    *delta = delta.checked_add(sign * quantity(total.bound, row)).ok_or_else(invalid)?;
                }
            }
        }
        for (index, (delta, max)) in deltas {
            if delta == 0 { continue; }
            let group = &mut self.groups[index];
            let disposition = if delta > 0 && table.is_some() {
                let supplied = *dispositions.get(&group.key).ok_or_else(invalid)?;
                if supplied == BoundDisposition::OweDebt && self.fit_keys.contains_key(&group.key) {
                    return Err(invalid());
                }
                supplied
            } else {
                // Removing a negative cell increases exposure even without a Put or Add.
                if delta > 0 && self.authority != BoundAuthority::Write {
                    return Err(Refusal::Unauthorized);
                }
                BoundDisposition::OweDebt
            };
            let ordinal = u32::try_from(ordinal).map_err(|_| invalid())?;
            group.prefix.record(max, delta, disposition, order, site, ordinal).ok_or(Refusal::EvidenceUnavailable)?;
            if delta > 0 && !self.fit_keys.contains_key(&group.key) {
                group.contributors.push((site, ordinal));
            }
        }
        Ok(())
    }

    fn definition(&mut self, table: &TableName, next: Option<&TableDef>) -> Result<(), Refusal> {
        let previous = self.overlay.definition(table)?;
        let ending = previous.as_ref().map(|def| bound::ending(def, next).map(str::to_owned).collect::<BTreeSet<_>>())
            .unwrap_or_default();
        self.active.retain(|key, _| key.table != *table || !ending.contains(&key.index));
        self.fresh.extend(ending.into_iter().map(|index| (table.clone(), index)));
        if let Some(next) = next {
            self.fresh.extend(bound::bounded(next).filter(|(index, _)| {
                previous.as_ref().is_none_or(|old| !bound::bounded(old).any(|(name, _)| name == *index))
            }).map(|(index, _)| (table.clone(), index.to_owned())));
        }
        Ok(())
    }
}

impl OrderedWrites<'_> {
    fn plan<'v, V: Predecessor>(
        &self, view: &'v AtCommit<'v, V>, fit: Option<&AdmittedBoundFit>, authority: BoundAuthority,
    ) -> Result<Plan<'v, V>, Refusal> {
        let empty = BoundDebits::default();
        let fit_keys = match fit {
            Some(fit) => fit.positions().ok_or(Refusal::EvidenceUnavailable)?,
            None => BTreeMap::new(),
        };
        // An evolving declaration can introduce a bound after an earlier edit to the same table.
        let introduced = self.writes.iter().filter_map(|write| match write {
            Write::Define { def, lineage: Lineage::Evolves { .. }, .. } if bound::bounded(def).next().is_some() =>
                Some(def.table.clone()),
            _ => None,
        }).collect();
        let mut plan = Plan {
            overlay: Overlay::new(view), addresses: BTreeMap::new(), groups: Vec::new(), active: BTreeMap::new(), fresh: BTreeSet::new(),
            introduced, fit_keys, authority,
        };
        let first = self.mutation_starts.first().map_or(self.writes.len(), |entry| entry.1);
        let initial = self.writes.get(..first).ok_or(Refusal::EvidenceUnavailable)?;
        if self.condition.is_empty() {
            plan.record(initial, None, &empty, SubmitSite::Primary, 0, 0)?;
        } else {
            if initial.len() != self.condition.len() { return Err(Refusal::EvidenceUnavailable); }
            for (i, (write, add)) in initial.iter().zip(self.condition).enumerate() {
                plan.record(std::slice::from_ref(write), Some(&add.table), &add.bound_debits, SubmitSite::Condition, i, i)?;
            }
        }
        for (i, &(op, start)) in self.mutation_starts.iter().enumerate() {
            let end = self.mutation_starts.get(i + 1).map_or(self.writes.len(), |entry| entry.1);
            let client = match op {
                Mutation::Put { table, row } | Mutation::PutBound { table, row, .. } => Some((table, &row.bound_debits)),
                Mutation::Delta(d) => Some((&d.table, &empty)),
                Mutation::Add(add) => Some((&add.table, &add.bound_debits)),
                _ => None,
            };
            let (table, debits) = client.map_or((None, &empty), |(table, debits)| (Some(table), debits));
            let writes = self.writes.get(start..end).ok_or(Refusal::EvidenceUnavailable)?;
            plan.record(writes, table, debits, self.branch.into(), i, self.condition.len() + i)?;
        }
        Ok(plan)
    }
}

#[derive(Clone, Copy)]
struct Denial {
    order: usize,
    full: bool,
    crossing: BoundCrossing,
}

/// Escrow maintenance at the predecessor, independent of any proposed arm's changes.
#[derive(Default)]
pub(super) struct Reclaims(BTreeMap<BoundKey, ExactReclaim>);

struct ExactReclaim {
    parent: BoundRow,
    blocks: BTreeMap<u64, BlockRow>,
    writes: Vec<Write>,
}

impl Reclaims {
    fn close<V: Predecessor>(&mut self, view: &AtCommit<'_, V>, key: &BoundKey, fresh: bool) -> Result<bool, Unread> {
        if self.0.contains_key(key) {
            return Ok(true);
        }
        if fresh {
            return Ok(false);
        }
        let Some(defined) = view.definition(&key.table)? else { return Ok(false) };
        let Some((_, total)) = bound::bounded(&defined.def).find(|(index, _)| *index == key.index.as_str()) else { return Ok(false) };
        let mut predecessor = Held::new(total.max, false);
        let mut parent = predecessor.parent(view, key)?;
        if parent.mode == Mode::Exact {
            return Ok(true);
        }
        let before = predecessor.read_blocks(view, key, parent.owners())?;
        let mut blocks = before.clone();
        parent.enter_exact(&mut blocks).map_err(|_| Refusal::EvidenceUnavailable)?;
        let writes = moved_rows(key, &parent, &before, &blocks)?;
        self.0.insert(key.clone(), ExactReclaim { parent, blocks, writes });
        Ok(true)
    }

    pub(super) fn writes(&self) -> impl Iterator<Item = &Write> {
        self.0.values().flat_map(|reclaim| &reclaim.writes)
    }

    fn seed(&self, key: &BoundKey, state: &mut Held) {
        if !state.fresh && let Some(reclaim) = self.0.get(key) {
            state.parent = Some(reclaim.parent.clone());
            state.blocks.clone_from(&reclaim.blocks);
        }
    }
}

pub(super) enum Spend {
    Writes(Vec<Write>),
    DoesNotFit(Vec<BoundGroup>),
    Refused(Refusal),
}

/// The bound rows the batch moves, judged at the commit's time: the writes to append, or the refusal.
pub(super) fn spend<V: Predecessor>(
    view: &AtCommit<'_, V>, ordered: &OrderedWrites<'_>,
    fit: Option<&AdmittedBoundFit>, reclaims: &mut Reclaims,
) -> Result<Spend, Refusal> {
    let Plan { overlay, addresses, groups: plan, fit_keys: named, .. } = ordered.plan(view, fit, view.visibility.bound_authority())?;
    let mut held: BTreeMap<BoundKey, Held> = BTreeMap::new();
    for ((table, key), Address { opening: before, current: after, erase_only }) in &addresses {
        let Some(def) = overlay.definition(table)? else { continue };
        let totals = bounded(&def);
        if totals.is_empty() { continue; }
        let owner = view.view.bound_owner(table, key);
        let fresh = overlay.fresh.contains(table);
        for total in totals.iter().filter(|total| !(*erase_only && total.keeps_erased)) {
            for (row, sign) in [(before, -1), (after, 1)] {
                let Some(row) = row else { continue };
                let group = BoundKey::of(table, total.index, total.bound, row);
                let state = held.entry(group).or_insert_with(|| Held::new(total.bound.max, fresh));
                let net = state.spends.entry(owner).or_insert(0);
                *net = net.checked_add(sign * quantity(total.bound, row)).ok_or(Refusal::EvidenceUnavailable)?;
            }
        }
    }
    let mut failed = Vec::new();
    let mut unread = Vec::new();
    for group in plan.iter().filter(|group| named.contains_key(&group.key)) {
        match group.first_crossing(view) {
            Ok(Some(_)) => failed.push(group),
            Ok(None) => {}
            Err(Unread::Keys(keys)) => unread.extend(keys),
            Err(Unread::Refused(cause)) => return Err(cause),
        }
    }
    if !unread.is_empty() { return Err(Refusal::BoundUnread { keys: unread }); }
    if let Some(fit) = fit && !failed.is_empty() {
        for group in &failed {
            reclaims.close(view, &group.key, group.fresh).map_err(refusal)?;
        }
        let crossed = failed.iter().map(|group| &group.key).collect::<Vec<_>>();
        let denials = fit.denials(&named, &crossed).ok_or(Refusal::EvidenceUnavailable)?;
        return Ok(Spend::DoesNotFit(denials));
    }

    let mut earliest = None;
    for group in plan.iter().filter(|group| !named.contains_key(&group.key)) {
        match group.first_crossing(view) {
            Ok(Some(denial)) => {
                if earliest.as_ref().is_none_or(|(previous, other): &(&GroupPlan, Denial)| {
                    (denial.order, &group.key) < (other.order, &previous.key)
                }) {
                    earliest = Some((group, denial));
                }
            }
            Ok(None) => {}
            Err(Unread::Keys(keys)) => unread.extend(keys),
            Err(Unread::Refused(cause)) => return Err(cause),
        }
    }
    if !unread.is_empty() { return Err(Refusal::BoundUnread { keys: unread }); }
    if let Some((group, denial)) = earliest {
        let mut contributors = BoundContributors::default();
        for &(site, ordinal) in &group.contributors {
            match site {
                SubmitSite::Condition => { contributors.condition_adds.insert(ordinal); }
                SubmitSite::Primary | SubmitSite::Alternative => { contributors.mutations.insert(ordinal); }
            }
        }
        let exact = reclaims.close(view, &group.key, group.fresh).map_err(refusal)?;
        return Ok(Spend::Refused(Capacity::with_contributors(
            group.group.table.clone(), group.group.index.clone(), group.group.scope.clone(), true,
            denial.full, contributors, Some(denial.crossing), exact,
        )));
    }

    for (key, state) in &mut held {
        reclaims.seed(key, state);
        judge_bound(view, key, state).map_err(refusal)?;
        if let Some(parent) = &state.parent {
            if !parent.accounts().is_some_and(|a| a.conserved()) {
                return Err(Refusal::EvidenceUnavailable);
            }
            for &owner in &state.moved {
                let block = &state.blocks[&owner];
                if block.spent.checked_add(block.headroom) != Some(parent.granted(owner)) {
                    return Err(Refusal::EvidenceUnavailable);
                }
            }
        }
    }

    let parents = bound::bounds_table().table;
    let ended: BTreeSet<_> = ordered.writes.iter().filter_map(|write| match write {
        Write::Delete { table, key, .. } if *table == parents => Some(key.as_slice()),
        _ => None,
    }).collect();
    let mut moved: BTreeMap<_, _> = reclaims.0.iter()
        .filter(|(key, _)| !ended.contains(key.parent_key().as_slice()))
        .flat_map(|(_, reclaim)| &reclaim.writes)
        .cloned().map(|write| (ledger_write_key(&write), write)).collect();
    for (key, state) in held {
        if state.moved_parent && let Some(parent) = &state.parent {
            let write = Write::Put { table: bound::bounds_table().table, row: bound::parent_row(&key, parent).ok_or(Refusal::EvidenceUnavailable)? };
            moved.insert(ledger_write_key(&write), write);
        }
        for owner in &state.moved {
            let block = &state.blocks[owner];
            // An emptied block is deleted: its parent no longer lists its owner, and a parent lists every block row there is.
            let write = if block.granted() == 0 {
                delete(bound::bound_blocks_table().table, key.block_key(*owner))
            } else {
                Write::Put { table: bound::bound_blocks_table().table, row: bound::block_row(&key, *owner, block).ok_or(Refusal::EvidenceUnavailable)? }
            };
            moved.insert(ledger_write_key(&write), write);
        }
    }
    Ok(Spend::Writes(moved.into_values().collect()))
}

fn ledger_write_key(write: &Write) -> (TableName, Vec<u8>) {
    match write {
        Write::Put { table, row } => (table.clone(), row.key()),
        Write::Delete { table, key, .. } => (table.clone(), key.clone()),
        _ => unreachable!("escrow only puts or deletes its own rows"),
    }
}

fn delete(table: TableName, key: Vec<u8>) -> Write { Write::Delete { table, key, valid: DeleteValidTime::FromCommit, units: BTreeSet::new() } }

/// The bound rows the batch's definitions end (SHARD-v2 R59): for each table it drops or defines anew, every bound of its committed
/// definition, and for each table it redefines, every bound the new definition no longer declares ([`bound::ending`]). Each ended
/// bound's parent, read whole at `Home` through its table's key range ([`bound::parents_of`]), is deleted, and so is every block the
/// parent lists: each lies at the shard its key names, which deletes it as it folds this definition. Appended before the batch's
/// spends, so a bound the batch starts afresh writes over them.
pub(super) fn ended<V: Predecessor>(view: &AtCommit<'_, V>, overlay: &Overlay<'_, V>, writes: &[Write]) -> Result<Vec<Write>, Refusal> {
    let defined: BTreeSet<&TableName> = writes.iter().filter_map(|write| match write {
        Write::Define { def, .. } => Some(&def.table),
        Write::Drop(table) => Some(table),
        Write::Put { .. } | Write::Delete { .. } | Write::Erase { .. } | Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } | Write::InstantSeries(_) => None,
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
            let key = bound::read_parent_key(&row).ok_or(Refusal::EvidenceUnavailable)?;
            if key.table != *table { continue; }
            if !ending.contains(key.index.as_str()) { continue; }
            let parent = bound::read_parent(&row).ok_or(Refusal::EvidenceUnavailable)?;
            deletes.push(delete(bound::bounds_table().table, key.parent_key()));
            deletes.extend(parent.owners().map(|owner| delete(bound::bound_blocks_table().table, key.block_key(owner))));
        }
    }
    Ok(deletes)
}

/// Every owner's net change of one bound, refunds first (they never refuse, and what they return a reclaim folds back), each judged
/// over the rows as the earlier ones left them.

fn judge_bound<V: Predecessor>(
    view: &AtCommit<'_, V>, key: &BoundKey, bound: &mut Held,
) -> Result<(), Unread> {
    let mut spends: Vec<(u64, i128)> = bound.spends.iter().map(|(owner, delta)| (*owner, *delta)).filter(|(_, delta)| *delta != 0).collect();
    spends.sort_by_key(|(_, delta)| *delta);
    for (owner, delta) in spends {
        let mut account = bound.parent(view, key)?;
        let block = bound.block(view, key, owner, account.blocks.contains_key(&owner))?;
        let credit = account.credits.get(&owner).copied().unwrap_or(0);
        if block.spent.checked_add(block.headroom) != Some(account.granted(owner))
            || (account.mode == Mode::Exact && block.headroom != 0)
            || (credit != 0 && block.spent != 0)
        {
            return Err(Refusal::EvidenceUnavailable.into());
        }
        let net = (i128::from(block.spent) - i128::from(credit)).checked_add(delta)
            .ok_or(Refusal::EvidenceUnavailable)?;
        let next = i64::try_from(net).map_err(|_| Refusal::EvidenceUnavailable)?;
        let remaining = next.min(0).unsigned_abs();
        if remaining != credit {
            if remaining == 0 {
                account.credits.remove(&owner);
            } else {
                account.credits.insert(owner, remaining);
            }
            bound.moved_parent = true;
            bound.parent = Some(account.clone());
        }
        let delta = next.max(0) - i64::try_from(block.spent).map_err(|_| Refusal::EvidenceUnavailable)?;
        if delta == 0 { continue; }
        let mut others = None;
        loop {
            match ledger::judge(owner, block, delta, bound.max, view.time, Some(&account), others.as_ref(), OnFull::Owe) {
                Judged::Local(after) => {
                    bound.settle_block(owner, block, after);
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
                Judged::Refused(_) | Judged::Unrepresentable => return Err(Refusal::EvidenceUnavailable.into()),
                Judged::NeedsBlocks(_) if others.is_none() => {
                    others = Some(bound.others(view, key, &account, owner)?);
                }
                Judged::NeedsParent | Judged::NeedsBlocks(_) => return Err(Refusal::EvidenceUnavailable.into()),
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

/// The parent's and the blocks' rows a movement of `key` leaves: the parent, then each owner's block in `moved` that changed, an
/// emptied one deleted, so a parent lists every block row there is.
fn moved_rows(key: &BoundKey, parent: &BoundRow, read: &BTreeMap<u64, BlockRow>, moved: &BTreeMap<u64, BlockRow>) -> Result<Vec<Write>, Refusal> {
    let mut writes = vec![Write::Put { table: bound::bounds_table().table, row: bound::parent_row(key, parent).ok_or(Refusal::EvidenceUnavailable)? }];
    for (owner, block) in moved.iter().filter(|(owner, block)| read.get(owner) != Some(block)) {
        if block.granted() == 0 {
            writes.push(delete(bound::bound_blocks_table().table, key.block_key(*owner)));
            continue;
        }
        writes.push(Write::Put { table: bound::bound_blocks_table().table, row: bound::block_row(key, *owner, block).ok_or(Refusal::EvidenceUnavailable)? });
    }
    Ok(writes)
}
