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

use rtdb_budget::escrow::bound::{self as ledger, BlockRow, Borrowed, BoundRow, Judged, Mode, OnFull};
use rtdb_value::labels::BoundAuthority;

use super::{AtCommit, Overlay};
use crate::{
    bound::{self, BoundKey},
    escrow::{Reservation, ReservationEffect, reservation_address},
    model::{IndexKind, Row, TableDef, TableName, TotalBound, Value},
    submit::{
        AdmittedBoundFit, BoundContributors, BoundCrossing, BoundDebits, BoundDisposition, BoundGroup, BoundedAdd,
        Branch, Capacity, DeleteValidTime, Lineage, Mutation, Predecessor, Refusal, SubmitSite, SystemOrigin, Write,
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

    /// Exact exposure at the common predecessor after folding native headroom.
    fn exposure<V: Predecessor>(&mut self, view: &AtCommit<'_, V>, key: &BoundKey) -> Result<u64, Unread> {
        let parent = self.parent(view, key)?;
        let mut spent = parent.external.granted().ok_or(Refusal::EvidenceUnavailable)?;
        let mut unread = Vec::new();
        for owner in parent.owners() {
            match self.block(view, key, owner, true) {
                Ok(block) if block.spent.checked_add(block.headroom) == Some(parent.granted(owner)) => {
                    spent = spent.checked_add(block.spent).ok_or(Refusal::EvidenceUnavailable)?;
                }
                Ok(_) => return Err(Refusal::EvidenceUnavailable.into()),
                Err(Unread::Keys(keys)) => unread.extend(keys),
                Err(refused) => return Err(refused),
            }
        }
        if !unread.is_empty() { return Err(Unread::Keys(unread)); }
        Ok(spent)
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
        self.read_blocks(view, key, parent.owners().filter(|other| *other != owner))
    }

    fn read_blocks<V: Predecessor>(
        &mut self, view: &AtCommit<'_, V>, key: &BoundKey, owners: impl Iterator<Item = u64>,
    ) -> Result<BTreeMap<u64, BlockRow>, Unread> {
        let mut others = BTreeMap::new();
        let mut unread = Vec::new();
        for other in owners {
            match self.block(view, key, other, true) {
                Ok(block) => { others.insert(other, block); }
                Err(Unread::Keys(keys)) => unread.extend(keys),
                Err(refused) => return Err(refused),
            }
        }
        if unread.is_empty() { Ok(others) } else { Err(Unread::Keys(unread)) }
    }
}

/// For final settlement, record the affected row addresses and whether their only change was erasure.
#[derive(Default)]
pub(super) struct Changes(BTreeMap<(TableName, Vec<u8>), bool>);

impl Changes {
    pub(super) fn record(&mut self, write: &Write) {
        let (table, key, erase_only) = match write {
            Write::Put { table, row } => (table, row.key(), false),
            Write::Delete { table, key, .. } => (table, key.clone(), false),
            Write::Erase { table, key, .. } => (table, key.clone(), true),
            Write::Drop(table) | Write::Define { def: TableDef { table, .. }, .. } => {
                if matches!(write, Write::Drop(_) | Write::Define { lineage: Lineage::Fresh, .. }) {
                    self.0.retain(|(name, _), _| name != table);
                }
                return;
            }
            Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } => return,
        };
        *self.0.entry((table.clone(), key)).or_insert(true) &= erase_only;
    }
}

/// The materialized writes of each mutation, preceded by any successful condition's writes.
pub(super) struct OrderedWrites<'a> {
    pub(super) writes: &'a [Write],
    pub(super) initial: usize,
    pub(super) mutation_ends: &'a [usize],
    pub(super) ops: &'a [Mutation],
    pub(super) condition: &'a [BoundedAdd],
    pub(super) branch: Branch,
}

#[derive(Clone, Copy)]
struct DebitStep {
    order: usize,
    site: SubmitSite,
    ordinal: u32,
    delta: i128,
    disposition: BoundDisposition,
    max: u64,
}

struct GroupPlan {
    key: BoundKey,
    group: BoundGroup,
    fresh: bool,
    steps: Vec<DebitStep>,
}

impl GroupPlan {
    fn first_crossing<V: Predecessor>(&self, view: &AtCommit<'_, V>) -> Result<Option<Denial>, Unread> {
        if self.steps.iter().all(|step| step.delta <= 0) {
            return Ok(None);
        }
        let max = self.steps[0].max;
        let mut state = Held::new(max, self.fresh);
        let exposure = state.exposure(view, &self.key)?;
        let mut prefix = Prefix::default();
        let mut first = None;
        for step in &self.steps {
            if prefix.judge(exposure, step.max, step.delta, step.disposition).ok_or(Refusal::EvidenceUnavailable)?
                && first.is_none()
            {
                first = Some(Denial {
                    order: step.order,
                    full: exposure >= step.max,
                    crossing: BoundCrossing {
                        site: step.site, mutation_index: step.ordinal, headroom: step.max.saturating_sub(exposure),
                    },
                });
            }
        }
        Ok(first)
    }
}

struct Plan<'v, V> {
    overlay: Overlay<'v, V>,
    groups: Vec<GroupPlan>,
    active: BTreeMap<BoundKey, usize>,
    fresh: BTreeSet<(TableName, String)>,
    fit_keys: BTreeSet<BoundKey>,
    authority: BoundAuthority,
}

impl<'v, V: Predecessor> Plan<'v, V> {
    fn record(
        &mut self, writes: &[Write], table: Option<&TableName>, debits: &BoundDebits,
        site: SubmitSite, ordinal: usize, order: usize,
    ) -> Result<(), Refusal> {
        let invalid = || Refusal::InvalidMutation { mutation: ordinal }.at(site);
        let denied = || Refusal::ExternalEscrow(crate::escrow::Refusal::Unauthorized);
        let entries = debits.entries();
        if self.authority != BoundAuthority::Write && entries.iter().any(|debit| debit.disposition == BoundDisposition::OweDebt) {
            return Err(denied());
        }
        for debit in entries {
            if table != Some(&debit.group.table) { return Err(invalid()); }
            let def = self.overlay.defined(&debit.group.table).map_err(|_| invalid())?;
            if !bound::valid_group(&def, &debit.group) { return Err(invalid()); }
        }
        let mut deltas = BTreeMap::new();
        for write in writes {
            match write {
                Write::Define { def, lineage, .. } => {
                    self.definition(&def.table, (!matches!(lineage, Lineage::Fresh)).then_some(def))?;
                    self.overlay.record(write)?;
                    continue;
                }
                Write::Drop(table) => {
                    self.definition(table, None)?;
                    self.overlay.record(write)?;
                    continue;
                }
                _ => {}
            }
            let (changed, row_key, erase) = match write {
                Write::Put { table, row } => (table, row.key(), false),
                Write::Delete { table, key, .. } => (table, key.clone(), false),
                Write::Erase { table, key, ends_visible, .. } if *ends_visible => (table, key.clone(), true),
                _ => { self.overlay.record(write)?; continue; }
            };
            let Some(def) = self.overlay.definition(changed)?.filter(|_| !bound::is_bound_table(changed)) else {
                self.overlay.record(write)?;
                continue;
            };
            let before = self.overlay.stored(changed, &row_key)?;
            self.overlay.record(write)?;
            let after = self.overlay.stored(changed, &row_key)?;
            for total in bounded(&def).into_iter().filter(|total| !(erase && total.keeps_erased)) {
                for (row, sign) in [(&before, -1), (&after, 1)] {
                    let Some(row) = row else { continue; };
                    let key = BoundKey::of(changed, total.index, total.bound, row);
                    let index = *self.active.entry(key.clone()).or_insert_with(|| {
                        let group = BoundGroup {
                            table: changed.clone(), index: total.index.to_owned(), scope: bound::scope_values(total.bound, row),
                        };
                        let fresh = self.overlay.fresh.contains(changed)
                            || self.fresh.contains(&(changed.clone(), total.index.to_owned()));
                        self.groups.push(GroupPlan { key, group, fresh, steps: Vec::new() });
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
                let supplied = entries.iter().find(|debit| debit.group.bound_key() == group.key)
                    .ok_or_else(|| if self.authority == BoundAuthority::EscrowHold { denied() } else { invalid() })?;
                if supplied.disposition == BoundDisposition::OweDebt && self.fit_keys.contains(&group.key) {
                    return Err(invalid());
                }
                supplied.disposition
            } else {
                BoundDisposition::OweDebt
            };
            group.steps.push(DebitStep { order, site, ordinal: u32::try_from(ordinal).map_err(|_| invalid())?, delta, disposition, max });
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
    fn plan<V: Predecessor>(
        &self, view: &AtCommit<'_, V>, fit: Option<&AdmittedBoundFit>, authority: BoundAuthority,
    ) -> Result<Vec<GroupPlan>, Refusal> {
        let empty = BoundDebits::default();
        let fit_keys = fit.into_iter().flat_map(AdmittedBoundFit::groups).map(BoundGroup::bound_key).collect::<BTreeSet<_>>();
        let mut plan = Plan {
            overlay: Overlay::new(view), groups: Vec::new(), active: BTreeMap::new(), fresh: BTreeSet::new(),
            fit_keys, authority,
        };
        if self.condition.is_empty() {
            plan.record(&self.writes[..self.initial], None, &empty, SubmitSite::Primary, 0, 0)?;
        } else {
            for (i, (write, add)) in self.writes[..self.initial].iter().zip(self.condition).enumerate() {
                plan.record(std::slice::from_ref(write), Some(&add.table), &add.bound_debits, SubmitSite::Condition, i, i)?;
            }
        }
        let mut start = self.initial;
        for (i, (op, end)) in self.ops.iter().zip(self.mutation_ends).enumerate() {
            let client = match op {
                Mutation::Put { table, row } | Mutation::PutBound { table, row, .. } => Some((table, &row.bound_debits)),
                Mutation::Add(add) => Some((&add.table, &add.bound_debits)),
                _ => None,
            };
            let (table, debits) = client.map_or((None, &empty), |(table, debits)| (Some(table), debits));
            plan.record(&self.writes[start..*end], table, debits, self.branch.into(), i, self.condition.len() + i)?;
            start = *end;
        }
        if authority == BoundAuthority::EscrowHold && fit.is_some() {
            let positive = plan.groups.iter().filter(|group| group.steps.iter().any(|step| step.delta > 0))
                .map(|group| group.key.clone()).collect::<BTreeSet<_>>();
            if positive != plan.fit_keys {
                return Err(Refusal::ExternalEscrow(crate::escrow::Refusal::Unauthorized));
            }
        }
        Ok(plan.groups)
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
        let writes = moved_rows(key, &parent, &before, &blocks);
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
    view: &AtCommit<'_, V>, overlay: &Overlay<'_, V>, changes: &Changes, ordered: &OrderedWrites<'_>,
    fit: Option<&AdmittedBoundFit>, reclaims: &mut Reclaims,
) -> Result<Spend, Refusal> {
    let time = view.time;
    let mut held: BTreeMap<BoundKey, Held> = BTreeMap::new();
    for ((table, key), erase_only) in &changes.0 {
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
        let fresh = overlay.fresh.contains(table);
        for total in totals.iter().filter(|total| !(*erase_only && total.keeps_erased)) {
            let bound_key = |row: &Row| BoundKey::of(table, total.index, total.bound, row);
            let mut groups = BTreeMap::new();
            if let Some(row) = before.as_ref() { groups.entry(bound_key(row)).or_insert((None, None)).0 = Some(row); }
            if let Some(row) = after.as_ref() { groups.entry(bound_key(row)).or_insert((None, None)).1 = Some(row); }
            for (group, (before_in_scope, after_in_scope)) in groups {
                let entry = match held.entry(group) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let state = Held::new(total.bound.max, fresh);
                        entry.insert(state)
                    }
                };
                let delta = after_in_scope.map_or(0, |row| quantity(total.bound, row))
                    - before_in_scope.map_or(0, |row| quantity(total.bound, row));
                let net = entry.spends.entry(owner).or_insert(0);
                *net = net.checked_add(delta).ok_or(Refusal::EvidenceUnavailable)?;
            }
        }
    }
    let plan = ordered.plan(view, fit, view.visibility.bound_authority())?;
    let named = fit.into_iter().flat_map(AdmittedBoundFit::groups).map(BoundGroup::bound_key).collect::<BTreeSet<_>>();
    let mut failed = Vec::new();
    let mut unread = Vec::new();
    for group in plan.iter().filter(|group| named.contains(&group.key)) {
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
        let failed_keys = failed.into_iter().map(|group| &group.key).collect::<BTreeSet<_>>();
        let denials = fit.groups().filter(|group| failed_keys.contains(&group.bound_key())).cloned().collect();
        return Ok(Spend::DoesNotFit(denials));
    }

    let mut earliest = None;
    for group in plan.iter().filter(|group| !named.contains(&group.key)) {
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
        for step in group.steps.iter().filter(|step| step.delta > 0) {
            match step.site {
                SubmitSite::Condition => { contributors.condition_adds.insert(step.ordinal); }
                SubmitSite::Primary | SubmitSite::Alternative => { contributors.mutations.insert(step.ordinal); }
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
            let write = Write::Put { table: bound::bounds_table().table, row: bound::parent_row(&key, parent) };
            moved.insert(ledger_write_key(&write), write);
        }
        for owner in &state.moved {
            let block = &state.blocks[owner];
            // An emptied block is deleted: its parent no longer lists its owner, and a parent lists every block row there is.
            let write = if block.granted() == 0 {
                delete(bound::bound_blocks_table().table, key.block_key(*owner))
            } else {
                Write::Put { table: bound::bound_blocks_table().table, row: bound::block_row(&key, *owner, block) }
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
        Write::Put { .. } | Write::Delete { .. } | Write::Erase { .. } | Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } => None,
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
            let Some(key) = bound::read_parent_key(&row).filter(|key| key.table == *table && row.key() == key.parent_key()) else { continue };
            if !ending.contains(key.index.as_str()) { continue; }
            let parent = bound::read_parent(&row).ok_or(Refusal::EvidenceUnavailable)?;
            if parent.external.has_open_obligations() {
                return Err(Refusal::ExternalEscrow(crate::escrow::Refusal::Invalid));
            }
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
        let delta = i64::try_from(delta).map_err(|_| Refusal::EvidenceUnavailable)?;
        let block = bound.block(view, key, owner, false)?;
        let (mut parent, mut others) = (bound.parent.clone(), None);
        loop {
            match ledger::judge(owner, block, delta, bound.max, view.time, parent.as_ref(), others.as_ref(), OnFull::Owe) {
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

pub(super) fn require_reservation_fit<V: Predecessor>(
    view: &AtCommit<'_, V>, movement: &crate::escrow::Movement, fit: &BoundGroup, def: &TableDef, row: &Row,
) -> Result<ReservationEffect, Refusal> {
    let invalid = || Refusal::InvalidMutation { mutation: 1 };
    if def.valid_time || view.stored_row(&def.table, &row.key())?.is_some() {
        return Err(invalid());
    }
    let expected = fit.bound_key();
    let mut contributes = false;
    if expected == movement.bound.bound_key() { return Err(invalid()); }
    for (index, total) in bound::bounded(def) {
        let key = BoundKey::of(&def.table, index, total, row);
        let units = quantity(total, row);
        if key != expected && units != 0 {
            return Err(invalid());
        }
        contributes |= key == expected && units > 0;
    }
    if !contributes { return Err(invalid()); }
    let deadline = row.expires.filter(|deadline| *deadline > view.time).ok_or_else(invalid)?;
    Ok(ReservationEffect::Create(Reservation {
        address: reservation_address(&def.table, &row.key()), created_at: view.time, deadline,
        installation_bound: expected.id(),
    }))
}

pub(super) fn reservation_end<V: Predecessor>(
    view: &AtCommit<'_, V>, table: &TableName, key: &[u8],
) -> Result<(ReservationEffect, Option<BoundKey>), Refusal> {
    let invalid = || Refusal::InvalidMutation { mutation: 1 };
    let defined = view.definition(table)?.ok_or_else(invalid)?;
    if defined.def.valid_time { return Err(invalid()); }
    let address = reservation_address(table, key);
    let Some(row) = view.stored_row(table, key)? else {
        return Ok((ReservationEffect::End { address, stored: None }, None));
    };
    view.require_visible(table, &row)?;
    let created_at = view.view.expiry_version(table, key, view.time)?.system_from;
    let (binding, installation) = super::escrow_reservation_binding(&defined.def, &row, address, created_at).ok_or_else(invalid)?;
    Ok((ReservationEffect::End { address, stored: Some(binding) }, Some(installation)))
}

pub(super) fn external<V: Predecessor>(
    view: &AtCommit<'_, V>, principal: [u8; 32], movement: &crate::escrow::Movement, effect: ReservationEffect,
    due: Option<rtdb_value::timestamp::Timestamp>,
) -> Result<(Vec<Write>, crate::escrow::Receipt), Refusal> {
    use crate::escrow::{Action, Receipt, Refusal as Denied, ReleaseAuthority, SettlementReason};
    let key = movement.bound.bound_key();
    let invalid = || Refusal::ExternalEscrow(Denied::Invalid);
    let unauthorized = || Refusal::ExternalEscrow(Denied::Unauthorized);
    let action = movement.request.action;
    let authority = view.visibility.bound_authority();
    let may_release = authority == BoundAuthority::EscrowRelease && matches!(action, Action::Release(_));
    let current_issuer = (authority == BoundAuthority::Write || may_release)
        && view.view.escrow_issuer() == Some(principal);
    let holder = authority == BoundAuthority::EscrowHold || may_release;
    match action {
        Action::Issue { .. } | Action::SettleCapacity { .. }
            if !current_issuer || principal != movement.request.account.issuer => return Err(unauthorized()),
        Action::Redeem { .. } if !holder => return Err(unauthorized()),
        Action::Release(_) if !current_issuer && !holder && due.is_none() => return Err(unauthorized()),
        Action::AbandonCharge(_) if authority != BoundAuthority::EscrowOperator => return Err(unauthorized()),
        Action::Issue { .. } | Action::SettleCapacity { .. } | Action::Redeem { .. } | Action::Release(_) | Action::AbandonCharge(_) => {}
    }
    let selected = match action {
        Action::Issue { .. } | Action::Redeem { .. } => Some(movement.key_for_owner(
            view.view.escrow_claim().ok_or_else(invalid)?,
        )),
        Action::Release(_) | Action::SettleCapacity { .. } | Action::AbandonCharge(_) => None,
    };
    let defined = view.definition(&key.table)?.ok_or_else(invalid)?;
    if !bound::valid_group(&defined.def, &movement.bound) {
        return Err(invalid());
    }
    let (_, total) = bound::bounded(&defined.def)
        .find(|(index, total)| *index == key.index.as_str() && total.scope.len() == movement.bound.scope.len())
        .ok_or_else(invalid)?;
    let mut state = Held::new(total.max, false);
    let mut parent = state.parent(view, &key).map_err(refusal)?;
    parent.set_max(total.max);
    let (mut writes, receipt) = match action {
        Action::SettleCapacity { units } => {
            if units == 0 || parent.mode == Mode::Closed {
                return Err(invalid());
            }
            let mut writes = Vec::new();
            let was_lending = parent.mode == Mode::Lending;
            if was_lending {
                let before = state.read_blocks(view, &key, parent.owners()).map_err(refusal)?;
                let mut blocks = before.clone();
                parent.enter_exact(&mut blocks).map_err(|_| Refusal::EvidenceUnavailable)?;
                writes = moved_blocks(&key, &before, &blocks);
            }
            let fits = units <= parent.free;
            if !fits && parent.external.has_due_reservations(view.time) {
                return Err(Refusal::ExternalEscrow(Denied::SettlementRequired { reason: SettlementReason::DueCharges }));
            }
            if fits && was_lending {
                parent.mode = Mode::Lending;
            }
            (writes, Receipt::CapacitySettled { fits })
        }
        Action::Issue { holder, units, .. } => {
            let block = selected.ok_or_else(invalid)?;
            let index = Write::Put { table: bound::fence_blocks_table().table, row: bound::fence_block_row(&block, &key) };
            (vec![index], parent.issue_external(block, holder, units).map_err(Refusal::ExternalEscrow)?)
        }
        Action::Redeem { reservation, units, .. } => (Vec::new(), parent
            .redeem_external(&selected.ok_or_else(invalid)?, principal, reservation, units, view.time, effect)
            .map_err(Refusal::ExternalEscrow)?),
        Action::Release(charge) => {
            let authority = match due {
                Some(deadline) => ReleaseAuthority::Due { deadline: deadline.0 },
                None if current_issuer => ReleaseAuthority::CurrentIssuer,
                None => ReleaseAuthority::Holder(principal),
            };
            let block = movement.key_for_owner(charge.owner());
            (Vec::new(), parent.release_external(&block, charge.reservation, view.time, effect, authority)
                .map_err(Refusal::ExternalEscrow)?)
        }
        Action::AbandonCharge(reference) => {
            let abandonment = crate::escrow::StandaloneAbandonment::select(
                movement.key_for_owner(reference.owner()), reference.reservation, &parent.external,
                |principal| view.view.terminal_revocation(principal),
            ).map_err(Refusal::ExternalEscrow)?;
            let mut home = state.block(view, &key, 0, parent.granted(0) != 0).map_err(refusal)?;
            let receipt = abandonment.settle(&mut parent, &mut home, rtdb_value::timestamp::Timestamp(view.time))
                .map_err(Refusal::ExternalEscrow)?;
            let write = Write::Put { table: bound::bound_blocks_table().table, row: bound::block_row(&key, 0, &home) };
            (vec![write], receipt)
        }
    };
    writes.push(Write::Put { table: bound::bounds_table().table, row: bound::parent_row(&key, &parent) });
    Ok((writes, receipt))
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
    writes.extend(moved_blocks(key, read, moved));
    writes
}

fn moved_blocks(key: &BoundKey, read: &BTreeMap<u64, BlockRow>, moved: &BTreeMap<u64, BlockRow>) -> Vec<Write> {
    let mut writes = Vec::new();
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
    let mut state = Held::new(max, false);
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
                if lent == parent && moved == read {
                    return Ok(Vec::new());
                }
                return Ok(moved_rows(key, &lent, &read, &moved));
            }
            Borrowed::Refused(refused) => {
                return Err(Capacity::refused(key.table.clone(), key.index.clone(), Vec::new(), true, refused.full()));
            }
            Borrowed::Unrepresentable => return Err(Refusal::EvidenceUnavailable),
            Borrowed::NeedsBlocks(_) => others = Some(state.others(view, key, &parent, owner).map_err(refusal)?),
        }
    }
}

/// An owner gives its block of the runtime bound `key` back at `held` ([`BoundRow::give_back`]). Nothing moves for an owner the
/// parent neither lists nor asked, holding nothing.
fn give_back<V: Predecessor>(view: &AtCommit<'_, V>, key: &BoundKey, max: u64, owner: u64, held: u64) -> Result<Vec<Write>, Refusal> {
    let mut state = Held::new(max, false);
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
