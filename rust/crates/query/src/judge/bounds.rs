//! The commit judge of escrowed bounds (SHARD-v2 R59, R45): a write that changes a bounded total spends against the bound at the
//! commit, in the same batch.
//!
//! Every row the batch puts, deletes or erases contributes its signed change of the bounded quantity (the row count, or the bound's
//! `Int64` sum) to the bound its scope columns name. One history per bound holds those changes in submitted order ([`Charges`]). The
//! crossing check reads it, and settlement charges its total through [`crate::bound::ledger::judge`] over the rows at the batch's cut:
//!
//! - within the owner's live headroom, the block row alone changes: a local add;
//! - past it, the parent row lends, and the batch writes the parent and the block: at N = 1 both lie at `Home` and it stays a local
//!   write, at N > 1 it is an `Xact` between the block's owner and the parent's;
//! - past what is free, every other owner's headroom is folded back at the same cut, and the batch writes every block it moved;
//! - only then, where the spend still does not fit, the batch is refused [`Refusal::CapacityExceeded`], naming the bound and
//!   carrying the one fit/full bit ([`Capacity`]).
//!
//! The judge derives exposure from row changes and refuses client increases past any applicable maximum.
//! An engine write (a sweep, an erase, a stage) is never refused for want of room.
//! What free headroom cannot cover of an admitted change is the parent's `debt`, against which every later spend is judged
//! (`max + debt`, as after a lowering).
//!
//! A bound over a `Period` table is judged on its timeline ([`crate::bound::timeline`]), the quantity of the stored rows at every
//! valid instant. A write removes the quantity of each slice it cuts over exactly the part cut and adds its own over its interval.
//! These are netted by operation, so the parts of a slice a write leaves standing change nothing. A client operation
//! is refused exactly when at some instant where its net change is a rise, what the earlier operations left and the
//! rise together pass the maximum. Settlement moves the timeline by the same operations.
//!
//! A bound lives as long as the definition declaring it ([`ended`]): a batch that drops its table, or redefines it without the bound
//! (lifted, or its index dropped), records the end of the bound's generation in the same commit, and a table the batch
//! drops or defines anew spends against every bound unlent, reading no row of the generation before. A block the judge empties is
//! deleted, never written empty, so a parent lists every block row there is. An account that holds nothing is deleted whole
//! ([`BoundRow::emptied`]), and a refusal of an absent account writes none. A redefine that moves only the maximum rewrites no row:
//! the next movement of the bound sets it ([`BoundRow::set_max`]), and a lowering binds at once, since headroom lent under a higher
//! maximum is not spendable ([`BlockRow::live_headroom`]).
//!
//! A row the judge needs and the predecessor has not read answers [`Refusal::BoundUnread`]: the resolver reads it and judges the
//! whole batch again at the same cut, so the outcome is the one serial execution gives. A refund or a credit is never refused.
//! Stored rows that contradict each other answer [`Refusal::StoredContradiction`], because no other read of them helps.
//!
//! A bound a stage is seeding ([`crate::bound::SeedRow`]) is charged for the rows its ledger counts and refuses nothing. Its page adds
//! the rows it reaches at the page's own commit ([`seed`]), so the ledger is always exact for the rows it counts.
//!
//! What a block has spent is what its owner's stored rows hold of the quantity, expired or not: an expired row's quantity is refunded
//! when the sweep removes it, and an erase refunds nothing from a total that keeps what is erased.

use rtdb_bounds::{
    bound::{
        self, exposure::{self, Listed}, ledger::{BlockRow, BoundRow, Mode}, timeline::{span, At, Fault, Node, Place, Timeline},
        BoundKey, LedgerKey, SeedRow,
    },
    bound::own_write::{Ended, OwnTable},
};
use rtdb_submit::{
    submit::{
        BoundContributors, BoundCrossing, BoundSeedPage, Capacity, Head, LedgerRow, Lineage, Mutation, Refusal, Write,
    },
};
use rtdb_schema::model::{Defined, IndexKind, Row, StagedIndex, TableDef, TableName, TotalBound};
use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bounds_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod charges;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod debits;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod movement;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod moved;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prefix;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shifts;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verdict;
use bounds_step::{ClosePrecheck, CreditUpdateAction};
use debits::{Changes, Charge, Histories, Share};
use charges::signed_rows;
use movement::{Counted, Generation, Lent, Touch};
use moved::Moved;
use rows::Groups;
use shifts::Shifts;
use verdict::{Netted, earliest, gathered, netted};

use crate::bound::ledger::{self, Judged, PastFull};
use rtdb_storage_encoding::{coord::{HOME_OWNER, Version}, rows::gather, tighter_limit::tighter_limit};

use super::{AtCommit, Overlay};
use crate::submit::Predecessor;

/// A bounded total of a table.
struct Bounded<'d> {
    index: &'d str,
    bound: &'d TotalBound,
    /// An erase keeps the row's contribution in the total.
    keeps_erased: bool,
    /// The generation of a bound a stage is seeding, which no definition declares yet.
    seed: Option<u64>,
}

/// The bounds stages are seeding whose ledger counts the row of `table` at storage key `key`.
fn seeding<'d, S: StoredRows>(view: &S, table: &TableName, key: &[u8], staged: &'d [StagedIndex]) -> Result<Vec<Bounded<'d>>, Refusal> {
    let mut counting = Vec::new();
    for stage in staged {
        let (Some(generation), Some(bound)) = (stage.seed, stage.bound()) else { continue };
        if seed_row(view, table, &stage.index.name, generation)?.counts(key) {
            counting.push(Bounded { index: &stage.index.name, bound, keeps_erased: false, seed: Some(generation) });
        }
    }
    Ok(counting)
}

/// How far the bound `index` of `table` begun at `generation` has counted the table's rows.
pub(super) fn seed_row<S: StoredRows>(view: &S, table: &TableName, index: &str, generation: u64) -> Result<SeedRow, Refusal> {
    let (seeds, key) = (bound::bound_seeds_table().table, bound::seed_key(table, index, generation));
    match read(view, &seeds, &key)? {
        Read::Row(row) => row.as_ref().and_then(SeedRow::read).ok_or_else(|| contradicts(&seeds)),
        Read::Unread => Err(Refusal::BoundUnread { keys: vec![(seeds, key)] }),
    }
}

fn bounded(def: &TableDef) -> Vec<Bounded<'_>> {
    def.indexes.iter().filter_map(|index| match &index.kind {
        IndexKind::Total { bound: Some(bound), keeps_erased, .. } => Some(Bounded { index: &index.name, bound, keeps_erased: *keeps_erased, seed: None }),
        _ => None,
    }).collect()
}

/// What `row` adds to the bounded quantity: one row, or its sum column.
pub(super) fn quantity(bound: &TotalBound, row: &Row) -> i128 {
    rows::amount(bound.sum.is_empty(), row.columns.get(&bound.sum))
}

/// Whether nobody can tell what a row adds to `bound`, or to which group, where no reader decodes its columns `lacks`. A row that
/// does not tell when it was written can be of an earlier table of the name, whose ledger was another one. So it takes nothing
/// from the ledger that stands.
fn is_untold(bound: &TotalBound, lacks: &BTreeSet<String>) -> bool {
    lacks.contains(rtdb_schema::model::WRITTEN_BASIS) || lacks.contains(&bound.sum) || bound.scope.iter().any(|column| column != rtdb_schema::model::KEY_PREFIX && lacks.contains(column))
}

/// The bounds of a table that stay charged for good for a row that is erased and does not tell its columns `lacks`. Taking a
/// guessed amount from a guessed group could let that group past its maximum. A bound that admits too little is safe.
pub fn stays_charged<'d>(defined: &'d Defined, lacks: &BTreeSet<String>) -> Vec<&'d str> {
    let declared = bounded(&defined.def).into_iter()
        .filter(|total| bounds_step::stays_charged_applies(total.keeps_erased, is_untold(total.bound, lacks)))
        .map(|total| total.index);
    let staged = defined.staged.iter()
        .filter(|stage| stage.seed.is_some())
        .filter_map(|stage| Some((stage.index.name.as_str(), stage.bound()?)))
        .filter(|(_, bound)| bounds_step::stays_charged_applies(false, is_untold(bound, lacks)))
        .map(|(index, _)| index);
    declared.chain(staged).collect()
}

/// The totals over expired rows that lose a row for good, where an erase at `now` takes one that does not tell its columns `lacks`
/// and ends at `expires`. The row had to be carried into them, and no group of it is guessed. A row that does not tell its end can
/// have ended.
pub fn goes_uncounted<'d>(defined: &'d Defined, lacks: &BTreeSet<String>, expires: Option<i64>, now: i64) -> Vec<&'d str> {
    let ended = lacks.contains(rtdb_schema::model::EXPIRES) || super::removals::expired_at(expires, now).is_some();
    if !bounds_step::goes_uncounted_applicable(lacks.is_empty(), defined.def.expires, ended) { return Vec::new(); }
    rtdb_typed_index::index_projection::expiry_fold_totals(defined, now).collect()
}

/// The rows a ledger is read from: the state one decision follows, at the instant it commits.
pub trait StoredRows {
    /// Every visible version of the row at storage key `key`. One not read yet answers [`Refusal::EvidenceUnavailable`].
    fn versions(&self, table: &TableName, key: &[u8]) -> Result<Cow<'_, [Row]>, Refusal>;
    fn time(&self) -> i64;
}

impl<V: Predecessor> StoredRows for AtCommit<'_, V> {
    fn versions(&self, table: &TableName, key: &[u8]) -> Result<Cow<'_, [Row]>, Refusal> { self.view.versions(table, key) }
    fn time(&self) -> i64 { self.time }
}

/// What `table` holds contradicts itself or another row, so another read finds the same.
fn contradicts(table: &TableName) -> Refusal { Refusal::StoredContradiction { table: table.clone() } }

/// A row the predecessor holds, or one it has not read.
enum Read {
    Row(Option<Row>),
    Unread,
}

/// The one version of a row that is valid at `now`, stored under its own key.
fn current_version(rows: &[Row], table: &TableName, key: &[u8], now: i64) -> Result<Option<Row>, Refusal> {
    let row = rows::sole(rows, &|row: &Row| row.valid.contains(now)).ok_or_else(|| contradicts(table))?;
    if row.is_some_and(|row| row.key() != key) { return Err(contradicts(table)); }
    Ok(row.cloned())
}

fn read<S: StoredRows>(view: &S, table: &TableName, key: &[u8]) -> Result<Read, Refusal> {
    match view.versions(table, key) {
        Ok(rows) => current_version(&rows, table, key, view.time()).map(Read::Row),
        Err(Refusal::EvidenceUnavailable) => Ok(Read::Unread),
        Err(refusal) => Err(refusal),
    }
}

type Unread = exposure::Unread<(TableName, Vec<u8>), Refusal>;

/// What one bound holds at the cut, and its rows as the judge has read and moved them.
struct Held {
    max: u64,
    /// The batch drops or defines its table anew: every bound starts unlent, and no row of the table's earlier generation is read.
    fresh: bool,
    /// The bound's signed net change in this batch.
    spend: i128,
    rows: Moved<BoundRow>,
}

fn decode_block_row(row: &Row, key: &LedgerKey, owner: u64, table: &TableName) -> Result<BlockRow, Unread> {
    let matches = bounds_step::block_row_identity_matches(
        bound::block_bound(row) == Some(key.id()),
        bound::block_owner(row) == Some(owner),
    );
    if !matches { return Err(contradicts(table).into()); }
    bound::read_block(row).ok_or_else(|| contradicts(table).into())
}

/// The stored block of `owner`. One that its parent lists and that reads as absent contradicts the parent.
fn stored_block<S: StoredRows>(view: &S, key: &LedgerKey, owner: u64, listed: bool) -> Result<BlockRow, Unread> {
    let table = bound::bound_blocks_table().table;
    let storage = key.block_key(owner);
    Ok(match read(view, &table, &storage)? {
        Read::Row(Some(row)) => decode_block_row(&row, key, owner, &table)?,
        Read::Row(None) if !listed => BlockRow::default(),
        Read::Row(None) => return Err(contradicts(&table).into()),
        Read::Unread => return Err(Unread::Keys(vec![(table, storage)])),
    })
}

fn decode_parent_row(row: &Row, key: &LedgerKey, table: &TableName) -> Result<BoundRow, Unread> {
    if bound::read_parent_key(row).as_ref() != Some(key) { return Err(contradicts(table).into()); }
    bound::read_parent(row).ok_or_else(|| contradicts(table).into())
}

/// The stored parent of a bound. One never lent has no row and is all free under `max`.
fn stored_parent<S: StoredRows>(view: &S, key: &LedgerKey, max: u64) -> Result<BoundRow, Unread> {
    let table = bound::bounds_table().table;
    let storage = key.parent_key();
    match read(view, &table, &storage)? {
        Read::Row(Some(row)) => decode_parent_row(&row, key, &table),
        Read::Row(None) => Ok(BoundRow::new(max)),
        Read::Unread => Err(Unread::Keys(vec![(table, storage)])),
    }
}

impl Held {
    fn new(max: u64, fresh: bool) -> Self {
        Self { max, fresh, spend: 0, rows: Moved::read(None, BTreeMap::new()) }
    }

    /// `owner`'s block, read once. A block row is written whenever a parent lists its owner, so a listed owner whose block reads as
    /// absent contradicts the parent. Only an unopened key may request another read.
    fn block<S: StoredRows>(&mut self, view: &S, key: &LedgerKey, owner: u64, listed: bool) -> Result<BlockRow, Unread> {
        if let Some(block) = self.rows.blocks().get(&owner) { return Ok(*block); }
        if self.fresh {
            self.rows.read_block(owner, BlockRow::default());
            return Ok(BlockRow::default());
        }
        let block = stored_block(view, key, owner, listed)?;
        self.rows.read_block(owner, block);
        Ok(block)
    }

    /// Exact exposure at the common predecessor after folding native headroom.
    fn exposure<S: StoredRows>(&mut self, view: &S, key: &LedgerKey) -> Result<i128, Unread> {
        let parent = self.parent(view, key)?;
        // An exact parent carries spent amounts only. Its conserved account
        // gives the full exposure without reading the individual blocks.
        let spent = if parent.mode == Mode::Exact {
            parent.accounts().ok_or_else(|| contradicts(&bound::bounds_table().table))?.blocks
        } else {
            let listed = parent.owners().map(|owner| Listed {
                granted: parent.granted(owner), credited: parent.credits.contains_key(&owner),
                block: self.block(view, key, owner, true).map(|block| (block.spent, block.headroom)),
            }).collect();
            exposure::spent(listed, contradicts(&bound::bound_blocks_table().table))?
        };
        parent.exposure(spent).ok_or_else(|| contradicts(&bound::bounds_table().table).into())
    }

    /// The bound's parent, read once; a bound never lent is all free.
    fn parent<S: StoredRows>(&mut self, view: &S, key: &LedgerKey) -> Result<BoundRow, Unread> {
        if let Some(parent) = self.rows.parent() {
            return Ok(parent.clone());
        }
        if self.fresh {
            self.rows.read_parent(BoundRow::new(self.max));
            return Ok(BoundRow::new(self.max));
        }
        let parent = stored_parent(view, key, self.max)?;
        self.rows.read_parent(parent.clone());
        Ok(parent)
    }

    /// Every block `parent` lists but `owner`'s: the reclaim at one cut reads all of them, or none is judged.
    fn others<S: StoredRows>(&mut self, view: &S, key: &LedgerKey, parent: &BoundRow, owner: u64) -> Result<BTreeMap<u64, BlockRow>, Unread> {
        self.read_blocks(view, key, parent.owners().filter(|other| *other != owner))
    }

    fn read_blocks<S: StoredRows>(
        &mut self, view: &S, key: &LedgerKey, owners: impl Iterator<Item = u64>,
    ) -> Result<BTreeMap<u64, BlockRow>, Unread> {
        let read = owners.map(|other| -> Result<_, Unread> {
            let block = self.block(view, key, other, true)?;
            let parent = self.rows.parent().ok_or(Refusal::EvidenceUnavailable)?;
            parent.stores(other, &block).ok_or_else(|| contradicts(&bound::bound_blocks_table().table))?;
            Ok(Some((other, block)))
        }).collect();
        Ok(gathered(read)?.into_iter().collect())
    }
}

/// The materialized writes of each mutation, preceded by any successful condition's writes.
pub(super) struct OrderedWrites<'a> {
    pub(super) writes: &'a [Write],
    pub(super) mutation_starts: &'a [(&'a Mutation, usize)],
    pub(super) position: Version,
    /// The page whose one write advances its seed. It counts the page's rows.
    pub(super) seed: Option<&'a BoundSeedPage>,
    /// The batch is a page of the sweep, or it erases. A lease then keeps no emptied account.
    pub(super) removes_for_good: bool,
}

/// Where the submit made one debit, and its place in the judged order.
#[derive(Clone, Copy)]
struct DebitSite {
    order: usize,
    ordinal: u32,
}

/// One operation's net change of a timeline: how far the quantity moves at each instant where it moves.
struct TimedStep {
    max: u64,
    refuses: bool,
    changes: BTreeMap<At, i128>,
    at: DebitSite,
}

/// The ranges over which `changes` leave the quantity higher than it was, each with the rise there.
fn rises(changes: &BTreeMap<At, i128>) -> Option<Vec<(At, Option<At>, i128)>> {
    let ordered: Vec<(At, i128)> = changes.iter().map(|(&at, &change)| (at, change)).collect();
    movement::rises(&ordered)
}

/// The least headroom that the maximum leaves at an instant where `step` passes it. None where it passes it nowhere.
fn least_headroom<R>(
    timeline: &mut Timeline<R>, step: &TimedStep, fault: &impl Fn(Fault) -> Unread,
) -> Result<Option<u64>, Unread>
where R: Fn(Place) -> Result<Option<Option<Node>>, Fault>,
{
    let mut least: Option<u64> = None;
    if step.refuses {
        for (from, to, rise) in rises(&step.changes).ok_or(Refusal::EvidenceUnavailable)? {
            let level = timeline.highest(from, to).map_err(fault)?;
            least = tighter_limit(least, span::passes(level, rise, step.max).ok_or(Refusal::EvidenceUnavailable)?);
        }
    }
    Ok(least)
}

struct GroupPlan {
    key: BoundKey,
    ledger: LedgerKey,
    scope: Vec<rtdb_schema::model::Value>,
    /// The batch begins the bound, so no row holds anything of it.
    fresh: bool,
    opening_max: u64,
    /// Its history in the plan.
    history: usize,
    /// The operations that change its timeline, in order. `None` for a group whose quantity does not vary over valid time.
    timed: Option<Vec<TimedStep>>,
    contributors: Vec<u32>,
}

impl GroupPlan {
    fn first_crossing<S: StoredRows>(
        &self, view: &S, histories: &Histories<DebitSite>,
    ) -> Result<Option<Denial>, Unread> {
        if let Some(steps) = &self.timed { return Ok(self.timeline(view, steps)?.err()); }
        let exposure = Held::new(self.opening_max, self.fresh).exposure(view, &self.ledger)?;
        let found = histories.first(self.history, exposure).ok_or(Refusal::EvidenceUnavailable)?;
        Ok(found.map(|found| Denial {
            order: found.at.order, full: found.full,
            crossing: BoundCrossing { mutation_index: found.at.ordinal, headroom: found.headroom },
        }))
    }

    fn read_time_node<S: StoredRows>(
        &self, view: &S, table: &TableName, place: Place,
    ) -> Result<Option<Option<Node>>, Fault> {
        if self.fresh { return Ok(Some(None)); }
        match read(view, table, &self.ledger.time_key(place)).map_err(|_| Fault::Invalid)? {
            Read::Row(None) => Ok(Some(None)),
            Read::Row(Some(row)) => bound::read_time(&self.ledger, place, &row).map(|node| Some(Some(node))).ok_or(Fault::Invalid),
            Read::Unread => Ok(None),
        }
    }

    fn time_write(&self, table: &TableName, place: Place, node: Option<&Node>) -> Write {
        match node {
            Some(node) => bound::time_row(&self.ledger, place, node).into(),
            None => Write::delete_ended(Ended::Time, table.clone(), self.ledger.time_key(place)),
        }
    }

    fn unread_times(&self, table: &TableName, fault: Fault) -> Unread {
        match fault {
            Fault::Unread(places) => Unread::Keys(places.into_iter().map(|place| (table.clone(), self.ledger.time_key(place))).collect()),
            Fault::Invalid => contradicts(table).into(),
        }
    }

    /// Judges `steps` in order, each on the timeline the earlier ones left: the timeline rows they move, or the first denial.
    /// Its headroom is the least the maximum leaves at an instant the refused operation takes past it.
    fn timeline<S: StoredRows>(&self, view: &S, steps: &[TimedStep]) -> Result<Result<Vec<Write>, Denial>, Unread> {
        let table = bound::bound_times_table().table;
        let fault = |fault| self.unread_times(&table, fault);
        let mut timeline = Timeline::new(|place| self.read_time_node(view, &table, place));
        let ends: Vec<_> = steps.iter().flat_map(|step| step.changes.keys().copied()).collect();
        timeline.open(&ends).map_err(fault)?;
        for step in steps {
            if let Some(headroom) = least_headroom(&mut timeline, step, &fault)? {
                let DebitSite { order, ordinal } = step.at;
                let full = bounds_step::timeline_denial_is_full(headroom);
                return Ok(Err(Denial { order, full, crossing: BoundCrossing { mutation_index: ordinal, headroom } }));
            }
            for (&at, &change) in &step.changes { timeline.shift(at, change).map_err(fault)?; }
        }
        Ok(Ok(timeline.moved().into_iter().map(|(place, node)| self.time_write(&table, place, node)).collect()))
    }
}

/// How a submitted operation is judged on the bounds it changes.
struct Operation {
    /// Whether a client mutation must respect the maximum.
    client: bool,
    /// The bounds it changes that a stage is seeding.
    seeding: Vec<(TableName, String)>,
    at: DebitSite,
}

/// The generation each bound of a table is in.
enum Generations<'d> {
    /// This batch, at this position, defines the table anew.
    Begun(u64),
    Stored(&'d BTreeMap<String, u64>),
}

/// The table whose rows an operation moves, as its bounds see it.
struct Subject<'d> {
    table: &'d TableName,
    /// The bounded quantity varies over valid time.
    period: bool,
    generations: Generations<'d>,
}

/// One operation's changes of every bound it reaches.
struct Moves {
    flat: Changes,
    /// By group, the maximum and the change at each instant.
    timed: BTreeMap<usize, Shifts<At>>,
}

impl Moves {
    fn new() -> Self { Self { flat: Changes::new(), timed: BTreeMap::new() } }

    /// Moves a group's quantity by `quantity` over the valid time of `row`. An open end never moves it back.
    fn over(&mut self, max: u64, group: usize, row: &Row, quantity: i128) -> Option<()> {
        let shifts = self.timed.entry(group).or_insert_with(|| Shifts::new(max));
        if shifts.max != max { return None; }
        let (start, end) = movement::ends(row.valid.from, row.valid.to, quantity)?;
        let change = |(at, change)| (At::new(at), change);
        shifts.over(change(start), end.map(change))
    }
}

/// Every bound the batch changes and the ordered history of its changes. The crossing check and settlement both read it,
/// so a bound is charged exactly what it was judged on.
type Charges = charges::Charges<BoundKey, GroupPlan, DebitSite>;

/// The generation of the ledger that `total` is charged in.
fn charged_generation(of: &Subject<'_>, total: &Bounded<'_>) -> Result<Generation, Refusal> {
    let (begun, stored) = match &of.generations {
        Generations::Begun(position) => (Some(*position), None),
        Generations::Stored(bounds) => (None, bounds.get(total.index).copied()),
    };
    movement::generation(total.seed, begun, stored).ok_or(Refusal::EvidenceUnavailable)
}

impl Charges {
    /// The group `row` lies in, opened at its first use.
    fn group(&mut self, of: &Subject<'_>, total: &Bounded<'_>, row: &Row) -> Result<usize, Refusal> {
        let key = BoundKey::of(of.table, total.index, total.bound, row).ok_or(Refusal::EvidenceUnavailable)?;
        if let Some(group) = self.find(&key) { return Ok(group); }
        let Generation { number, fresh } = charged_generation(of, total)?;
        Ok(self.open(key.clone(), |history| GroupPlan {
            ledger: key.clone().begun(number), key,
            scope: bound::scope_values(total.bound, row),
            fresh, opening_max: total.bound.max, history, timed: of.period.then(Vec::new), contributors: Vec::new(),
        }))
    }

    /// Adds one write to the operation's changes of `total`: `removed` are the stored rows it takes away, each over the valid time
    /// it takes, and `put` the row it leaves. Every commit that changes a bounded quantity is charged here.
    /// The inner `None` refuses an amount no history can hold.
    fn replace(
        &mut self, moves: &mut Moves, of: &Subject<'_>, total: &Bounded<'_>, removed: &[Row], put: Option<&Row>,
    ) -> Result<Option<()>, Refusal> {
        if of.period { self.replace_over(moves, of, total, removed, put) } else { self.replace_flat(moves, of, total, removed, put) }
    }

    /// Moves the timeline of `total` by each slice, over the valid time of the slice.
    fn replace_over(
        &mut self, moves: &mut Moves, of: &Subject<'_>, total: &Bounded<'_>, removed: &[Row], put: Option<&Row>,
    ) -> Result<Option<()>, Refusal> {
        for (row, sign) in signed_rows(removed, put) {
            let group = self.group(of, total, row)?;
            if moves.over(total.bound.max, group, row, sign * quantity(total.bound, row)).is_none() { return Ok(None); }
        }
        Ok(Some(()))
    }

    /// Moves `total` from the group of the one row removed to that of the row put.
    fn replace_flat(
        &mut self, moves: &mut Moves, of: &Subject<'_>, total: &Bounded<'_>, removed: &[Row], put: Option<&Row>,
    ) -> Result<Option<()>, Refusal> {
        let max = total.bound.max;
        if removed.len() > 1 { return Err(Refusal::EvidenceUnavailable); }
        let mut shares = [None, None];
        for (row, share) in [removed.first(), put].into_iter().zip(&mut shares) {
            let Some(row) = row else { continue; };
            *share = Some(Share { group: self.group(of, total, row)?, quantity: quantity(total.bound, row) });
        }
        let [lost, gained] = shares;
        Ok(moves.flat.replace(max, lost, gained))
    }

    /// Records changes no maximum refuses, as one operation.
    fn admit(&mut self, moves: Moves) -> Result<(), Refusal> {
        let at = DebitSite { order: 0, ordinal: 0 };
        let debits = moves.flat.debits();
        self.histories.record(&debits, &vec![false; debits.len()], at).ok_or(Refusal::EvidenceUnavailable)?;
        for (group, Shifts { max, mut changes }) in moves.timed {
            changes.retain(|_, change| *change != 0);
            let steps = self.groups.get_mut(group).and_then(|group| group.timed.as_mut()).ok_or(Refusal::EvidenceUnavailable)?;
            steps.push(TimedStep { max, refuses: false, changes, at });
        }
        Ok(())
    }

    /// Each surviving bound with its net change over the whole batch, under the maximum the batch leaves it.
    fn spends(&self, maximum: impl Fn(&BoundKey) -> Result<Option<u64>, Refusal>) -> Result<BTreeMap<LedgerKey, Held>, Refusal> {
        let mut held = BTreeMap::new();
        for group in self.groups.iter().filter(|group| self.active.find(&group.key) == Some(group.history)) {
            let spend = self.histories.settled(group.history).ok_or(Refusal::EvidenceUnavailable)?;
            if spend == 0 { continue; }
            let max = maximum(&group.key)?.ok_or(Refusal::EvidenceUnavailable)?;
            held.insert(group.ledger.clone(), Held { spend, ..Held::new(max, group.fresh) });
        }
        Ok(held)
    }
}

/// The maximum of the bound `index` that `def` declares or `staged` is seeding.
fn maximum(def: Option<&TableDef>, staged: &[StagedIndex], index: &str) -> Option<u64> {
    def.and_then(|def| rtdb_schema::model::bounded(def).find(|(held, _)| *held == index)).map(|(_, bound)| bound)
        .or_else(|| staged.iter().find(|stage| stage.seed.is_some() && stage.index.name == index)?.bound())
        .map(|bound| bound.max)
}

/// The stages and the bound generations a definition of the batch leaves its table.
type Evolved = (Vec<StagedIndex>, BTreeMap<String, u64>);

struct Plan<'v, V> {
    overlay: Overlay<'v, V>,
    /// The row each touched address holds at the instant, including a known absence.
    addresses: BTreeMap<(TableName, Vec<u8>), Option<Row>>,
    /// The batch's own log position, the generation of every bound it begins.
    position: u64,
    /// Every table the batch has evolved.
    evolved: BTreeMap<TableName, Evolved>,
    charges: Charges,
}

fn stored_generations<'a, 'v, V: Predecessor>(
    overlay: &'a Overlay<'v, V>, evolved: &'a BTreeMap<TableName, Evolved>, changed: &TableName,
) -> Result<&'a BTreeMap<String, u64>, Refusal> {
    match evolved.get(changed) {
        Some((_, bounds)) => Ok(bounds),
        None => Ok(&overlay.view.definition(changed)?.ok_or(Refusal::EvidenceUnavailable)?.bounds),
    }
}

fn make_subject<'a, 'v, V: Predecessor>(
    overlay: &'a Overlay<'v, V>, evolved: &'a BTreeMap<TableName, Evolved>, position: u64, changed: &'a TableName, period: bool,
) -> Result<Subject<'a>, Refusal> {
    let fresh = overlay.fresh.contains(changed);
    let generations = if fresh {
        Generations::Begun(position)
    } else {
        Generations::Stored(stored_generations(overlay, evolved, changed)?)
    };
    Ok(Subject { table: changed, period, generations })
}

/// The stage of `defined` that `page` seeds.
fn seeding_stage<'d>(defined: &'d Defined, page: &BoundSeedPage) -> Option<&'d StagedIndex> {
    defined.staged.iter().find(|stage| bounds_step::seeds_generation(stage.index.name == page.index, stage.seed, page.generation))
}

/// The stored rows that a page counts at `key`: every slice of a `Period` table, or the one that is valid now.
fn seeded_rows<V: Predecessor>(view: &AtCommit<'_, V>, table: &TableName, key: &[u8], period: bool) -> Result<Vec<Row>, Refusal> {
    if period { return Ok(view.view.versions(table, key)?.into_owned()); }
    match read(view, table, key)? {
        Read::Row(row) => Ok(row.into_iter().collect()),
        Read::Unread => Err(Refusal::EvidenceUnavailable),
    }
}

fn declares_bound(def: &TableDef) -> bool {
    def.indexes.iter().any(|index| matches!(index.kind, IndexKind::Total { bound: Some(_), .. }))
}

fn names_bound(named: &(TableName, String), table: &TableName, index: &str) -> bool {
    bounds_step::is_same_bound(named.0 == *table, named.1 == index)
}

/// The definition that evolves its table. One that begins the table anew evolves none.
fn evolving<'d>(def: &'d TableDef, lineage: &Lineage) -> Option<&'d TableDef> {
    match lineage {
        Lineage::Fresh => None,
        Lineage::Evolves { .. } => Some(def),
    }
}

/// The row that a bound counts after `write`, or the outer `None` where the write leaves it as before.
fn counted_row(touch: Touch, write: &Write) -> Result<Option<Option<Row>>, Refusal> {
    match (movement::counted(touch), write) {
        (Counted::AsBefore, _) => Ok(None),
        (Counted::Gone, _) => Ok(Some(None)),
        (Counted::Put, Write::Put { row, .. }) => Ok(Some(Some(row.clone()))),
        (Counted::Put, _) => Err(Refusal::EvidenceUnavailable),
    }
}

/// The slices that hold one of the erased `units`, whole.
fn carrying(slices: &[Row], units: &BTreeSet<Vec<u8>>) -> Vec<Row> {
    gather(slices.len(), |at| slices.get(at).filter(|row| !row.units.is_disjoint(units)).cloned())
}

/// The stored slices of one row never overlap.
fn check_apart(slices: &[Row], table: &TableName) -> Result<(), Refusal> {
    let mut ordered: Vec<_> = slices.iter().map(|row| row.valid).collect();
    ordered.sort_unstable();
    if ordered.is_sorted_by(|earlier, later| !earlier.overlaps(later)) { Ok(()) } else { Err(contradicts(table)) }
}

impl<'v, V: Predecessor> Plan<'v, V> {
    fn new(view: &'v AtCommit<'v, V>, position: u64) -> Self {
        Self {
            overlay: Overlay::new(view, bounds_step::plan_tracks_rows()),
            addresses: BTreeMap::new(), evolved: BTreeMap::new(),
            charges: Charges::new(), position,
        }
    }

    /// The stages `table` has at this point of the batch.
    fn staged(&self, table: &TableName) -> Result<&[StagedIndex], Refusal> {
        if self.overlay.fresh.contains(table) { return Ok(&[]); }
        if let Some((staged, _)) = self.evolved.get(table) { return Ok(staged); }
        Ok(self.overlay.view.definition(table)?.map_or(&[][..], |defined| &defined.staged))
    }

    /// Counts the rows a seeding page reaches. Every one is stored at the predecessor, and the page is alone in its batch.
    fn seed(&mut self, page: &BoundSeedPage) -> Result<(), Refusal> {
        let view = self.overlay.view;
        let defined = view.definition(&page.table)?.ok_or(Refusal::EvidenceUnavailable)?;
        let stage = seeding_stage(defined, page).ok_or(Refusal::EvidenceUnavailable)?;
        let total = Bounded {
            index: &stage.index.name, bound: stage.bound().ok_or(Refusal::EvidenceUnavailable)?, keeps_erased: false, seed: stage.seed,
        };
        let subject = Subject { table: &page.table, period: defined.def.valid_time(), generations: Generations::Stored(&defined.bounds) };
        let mut moves = Moves::new();
        for key in &page.keys {
            for row in &seeded_rows(view, &page.table, key, subject.period)? {
                self.charges.replace(&mut moves, &subject, &total, &[], Some(row))?.ok_or(Refusal::EvidenceUnavailable)?;
            }
        }
        self.charges.admit(moves)
    }

    fn record_ddl_write(&mut self, write: &Write) -> Result<bool, Refusal> {
        match write {
            Write::Define { def, lineage, .. } => {
                self.definition(&def.table, evolving(def, lineage))?;
                self.evolve(&def.table, lineage)?;
                self.overlay.record(write)?;
                Ok(true)
            }
            Write::Drop(table) => {
                self.definition(table, None)?;
                self.evolve(table, &Lineage::Fresh)?;
                self.overlay.record(write)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn record_seeded_names(changed: &TableName, totals: &[Bounded<'_>], seeded: &mut Vec<(TableName, String)>) {
        for total in totals.iter().filter(|total| total.seed.is_some()) {
            if !seeded.iter().any(|named| names_bound(named, changed, total.index)) {
                seeded.push((changed.clone(), total.index.to_owned()));
            }
        }
    }

    fn earlier_staged(&self, changed: &TableName) -> Result<Vec<StagedIndex>, Refusal> {
        // A seed this batch begins counts no row yet.
        Ok(self.staged(changed)?.iter()
            .filter(|stage| stage.seed.is_some_and(|generation| bounds_step::seed_from_earlier_batch(true, generation, self.position)))
            .cloned().collect())
    }

    fn write_totals<'a>(
        &self, def: &'a TableDef, changed: &TableName, row_key: &[u8], write: &Write, staged: &'a [StagedIndex],
    ) -> Result<Vec<Bounded<'a>>, Refusal> {
        let view = self.overlay.view;
        let mut totals = bounded(def);
        totals.extend(seeding(view, changed, row_key, staged)?);
        if matches!(write, Write::Erase { .. }) && let Some(lacks) = view.view.unread_cells(changed, row_key) {
            totals.retain(|total| !is_untold(total.bound, lacks));
        }
        Ok(totals)
    }

    /// The definition of a table whose writes are charged, with the stages of earlier batches. None for any other table.
    fn charged_table(&self, changed: &TableName) -> Result<Option<(TableDef, Vec<StagedIndex>)>, Refusal> {
        if bound::is_bound_table(changed) { return Ok(None); }
        let Some(def) = self.overlay.definition(changed)? else { return Ok(None) };
        let staged = self.earlier_staged(changed)?;
        if !bounds_step::counts_writes(declares_bound(def), staged.len()) { return Ok(None); }
        Ok(Some((def.clone(), staged)))
    }

    fn write_row_table(write: &Write) -> Option<&TableName> {
        match write {
            Write::Put { table, .. } | Write::Delete { table, .. } | Write::Erase { table, .. } => Some(table),
            _ => None,
        }
    }

    fn record_one_write(
        &mut self, write: &Write, moves: Moves, seeded: &mut Vec<(TableName, String)>, invalid: &impl Fn() -> Refusal,
    ) -> Result<Moves, Refusal> {
        if self.record_ddl_write(write)? { return Ok(moves); }
        let Some(changed) = Self::write_row_table(write) else { return Ok(moves) };
        let Some((def, staged)) = self.charged_table(changed)? else { return Ok(moves) };
        let Some((_, row_key)) = write.row_key() else { return Ok(moves) };
        let totals = self.write_totals(&def, changed, &row_key, write, &staged)?;
        if totals.is_empty() { return Ok(moves); }
        Self::record_seeded_names(changed, &totals, seeded);
        self.record_charged(moves, def.valid_time(), changed, row_key, write, &totals, invalid)
    }

    fn record_charged(
        &mut self, moves: Moves, period: bool, changed: &TableName, row_key: Vec<u8>,
        write: &Write, totals: &[Bounded<'_>], invalid: &impl Fn() -> Refusal,
    ) -> Result<Moves, Refusal> {
        let erase = matches!(write, Write::Erase { .. });
        if period {
            self.record_period_write(moves, changed, row_key, write, totals, erase, invalid)
        } else {
            self.record_flat_write(moves, changed, row_key, write, totals, erase, invalid)
        }
    }

    fn record_period_write(
        &mut self, mut moves: Moves, changed: &TableName, row_key: Vec<u8>,
        write: &Write, totals: &[Bounded<'_>], erase: bool, invalid: &impl Fn() -> Refusal,
    ) -> Result<Moves, Refusal> {
        let removed = self.removed(changed, &row_key, write)?;
        let put = if let Write::Put { row, .. } = write { Some(row) } else { None };
        self.overlay.record(write)?;
        let subject = make_subject(&self.overlay, &self.evolved, self.position, changed, true)?;
        for total in totals.iter().filter(|total| bounds_step::write_affects_total(erase, total.keeps_erased)) {
            self.charges.replace(&mut moves, &subject, total, &removed, put)?.ok_or_else(invalid)?;
        }
        Ok(moves)
    }

    fn flat_address_opening(&self, changed: &TableName, row_key: &[u8]) -> Result<Option<Row>, Refusal> {
        let view = self.overlay.view;
        let opening = if self.overlay.fresh.contains(changed) {
            None
        } else {
            match read(view, changed, row_key)? {
                Read::Row(row) => row,
                Read::Unread => return Err(Refusal::EvidenceUnavailable),
            }
        };
        Ok(opening)
    }

    fn ensure_flat_address(&mut self, changed: &TableName, row_key: Vec<u8>) -> Result<(TableName, Vec<u8>), Refusal> {
        let addr = (changed.clone(), row_key);
        if !self.addresses.contains_key(&addr) {
            let opening = self.flat_address_opening(changed, &addr.1)?;
            self.addresses.insert(addr.clone(), opening);
        }
        Ok(addr)
    }

    fn write_touch(write: &Write, view: &AtCommit<'_, V>, current: Option<&Row>) -> Touch {
        match write {
            Write::Put { row, .. } => Touch::Put { now: row.valid.contains(view.time) },
            Write::Delete { valid, .. } => Touch::Delete { now: valid.at(view.time).contains(view.time) },
            Write::Erase { units, .. } => Touch::Erase { carries: current.is_some_and(|row| !row.units.is_disjoint(units)) },
            _ => Touch::Nothing,
        }
    }

    fn record_flat_write(
        &mut self, mut moves: Moves, changed: &TableName, row_key: Vec<u8>,
        write: &Write, totals: &[Bounded<'_>], erase: bool, invalid: &impl Fn() -> Refusal,
    ) -> Result<Moves, Refusal> {
        let addr = self.ensure_flat_address(changed, row_key)?;
        let subject = make_subject(&self.overlay, &self.evolved, self.position, changed, false)?;
        let current = self.addresses.get_mut(&addr).ok_or(Refusal::EvidenceUnavailable)?;
        let touch = Self::write_touch(write, self.overlay.view, current.as_ref());
        let Some(after) = counted_row(touch, write)? else { return Ok(moves) };
        let before: Vec<Row> = std::mem::replace(current, after).into_iter().collect();
        for total in totals.iter().filter(|total| bounds_step::write_affects_total(erase, total.keeps_erased)) {
            self.charges.replace(&mut moves, &subject, total, &before, current.as_ref())?.ok_or_else(invalid)?;
        }
        Ok(moves)
    }

    fn record_timed_steps(
        &mut self, timed: BTreeMap<usize, Shifts<At>>, op: &Operation, at: DebitSite, invalid: &impl Fn() -> Refusal,
    ) -> Result<(), Refusal> {
        for (group, Shifts { max, mut changes }) in timed {
            changes.retain(|_, change| *change != 0);
            if changes.is_empty() { continue; }
            let rise = bounds_step::charged_rise(rises(&changes).ok_or_else(invalid)?.into_iter().map(|(_, _, rise)| rise).max());
            let refuses = self.charge(op, group, rise)?;
            let steps = self.charges.groups.get_mut(group).and_then(|group| group.timed.as_mut()).ok_or(Refusal::EvidenceUnavailable)?;
            steps.push(TimedStep { max, refuses, changes, at });
        }
        Ok(())
    }

    fn record(
        &mut self, writes: &[Write], client: bool, ordinal: usize,
    ) -> Result<(), Refusal> {
        let invalid = || Refusal::InvalidMutation { mutation: ordinal };
        let mut moves = Moves::new();
        let mut seeded: Vec<(TableName, String)> = Vec::new();
        for write in writes {
            moves = self.record_one_write(write, moves, &mut seeded, &invalid)?;
        }
        let Moves { flat: changes, timed } = moves;
        let at = DebitSite { order: ordinal, ordinal: u32::try_from(ordinal).map_err(|_| invalid())? };
        let op = Operation { client, seeding: seeded, at };
        self.record_timed_steps(timed, &op, at, &invalid)?;
        let debits = changes.debits();
        // Removing a negative cell increases exposure even without a Put or Add.
        let refuses = debits.iter().map(|debit| self.charge(&op, debit.group, debit.delta)).collect::<Result<Vec<_>, _>>()?;
        self.charges.histories.record(&debits, &refuses, at).ok_or(Refusal::EvidenceUnavailable)?;
        Ok(())
    }

    /// Whether `op` refuses past the maximum of `group`, which it raises by `delta`.
    fn charge(&mut self, op: &Operation, group: usize, delta: i128) -> Result<bool, Refusal> {
        let Operation { client, seeding, at: DebitSite { ordinal, .. } } = op;
        let group = self.charges.groups.get_mut(group).ok_or(Refusal::EvidenceUnavailable)?;
        let seeding = seeding.iter().any(|named| names_bound(named, &group.key.table, &group.key.index));
        let Charge { refuses, contributes } = debits::charge(seeding, delta, *client);
        if contributes { group.contributors.push(*ordinal); }
        Ok(refuses)
    }

    /// The stored slices of a `Period` row that `write` takes away, each over exactly the valid time it takes.
    fn removed(&self, table: &TableName, key: &[u8], write: &Write) -> Result<Vec<Row>, Refusal> {
        let slices = self.overlay.slices(table, key)?;
        check_apart(&slices, table)?;
        let valid = match write {
            Write::Put { row, .. } => row.valid,
            Write::Delete { valid, .. } => valid.at(self.overlay.view.time),
            Write::Erase { units, .. } => return Ok(carrying(&slices, units)),
            _ => return Ok(Vec::new()),
        };
        Ok(gather(slices.len(), |at| slices.get(at).and_then(|row| row.valid.intersection(valid).map(|valid| Row { valid, ..row.clone() }))))
    }

    /// Takes the stages and generations a definition leaves `table`, and ends the seeds it neither keeps staged nor declares.
    fn evolve(&mut self, table: &TableName, lineage: &Lineage) -> Result<(), Refusal> {
        let next: Evolved = match lineage {
            Lineage::Fresh => Evolved::default(),
            Lineage::Evolves { staged, bounds, .. } => (staged.clone(), bounds.clone()),
        };
        let ended: Vec<String> = abandoned(self.staged(table)?, &next).map(|(index, _)| index.to_owned()).collect();
        for group in self.charges.groups.iter().filter(|group| bounds_step::group_ended_in_table(group.key.table == *table, ended.contains(&group.key.index))) {
            self.charges.active.end(&group.key);
        }
        self.evolved.insert(table.clone(), next);
        Ok(())
    }

    /// Ends the bounds `next` no longer declares. A definition that does not evolve the table drops what the batch holds of it.
    fn definition(&mut self, table: &TableName, next: Option<&TableDef>) -> Result<(), Refusal> {
        if next.is_none() { self.addresses.retain(|(name, _), _| name != table); }
        let previous = self.overlay.definition(table)?;
        let ending: BTreeSet<&str> = previous.iter().flat_map(|def| bound::ending(def, next)).collect();
        for group in self.charges.groups.iter().filter(|group| bounds_step::group_ended_in_table(group.key.table == *table, ending.contains(group.key.index.as_str()))) {
            self.charges.active.end(&group.key);
        }
        Ok(())
    }
}

/// Whether `op` is a client's own change of rows, which must respect the maximum.
fn is_client_write(op: &Mutation) -> bool {
    matches!(op, Mutation::Put { .. } | Mutation::AtomicAdd(_) | Mutation::Delete { .. } | Mutation::Retract { .. })
}

impl OrderedWrites<'_> {
    fn seed_if_nonempty<V: Predecessor>(&self, plan: &mut Plan<'_, V>, initial: &[Write]) -> Result<(), Refusal> {
        if let Some(page) = self.seed.filter(|_| !initial.is_empty()) { plan.seed(page)?; }
        Ok(())
    }

    fn plan<'v, V: Predecessor>(&self, view: &'v AtCommit<'v, V>) -> Result<Plan<'v, V>, Refusal> {
        let mut plan = Plan::new(view, self.position.0);
        let first = self.mutation_starts.first().map_or(self.writes.len(), |entry| entry.1);
        let initial = self.writes.get(..first).ok_or(Refusal::EvidenceUnavailable)?;
        plan.record(initial, false, 0)?;
        self.seed_if_nonempty(&mut plan, initial)?;
        for (i, &(op, start)) in self.mutation_starts.iter().enumerate() {
            let end = self.mutation_starts.get(i + 1).map_or(self.writes.len(), |entry| entry.1);
            let writes = self.writes.get(start..end).ok_or(Refusal::EvidenceUnavailable)?;
            plan.record(writes, is_client_write(op), i)?;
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

/// Escrow maintenance at the predecessor, independent of the proposed changes.
#[derive(Default)]
pub(super) struct Reclaims(BTreeMap<LedgerKey, ExactReclaim>);

struct ExactReclaim {
    parent: BoundRow,
    blocks: BTreeMap<u64, BlockRow>,
    writes: Vec<Write>,
}

fn exact_reclaim_writes(
    key: &LedgerKey, parent: &BoundRow, before: &BTreeMap<u64, BlockRow>, blocks: &BTreeMap<u64, BlockRow>,
) -> Result<Vec<Write>, Refusal> {
    let mut writes = vec![parent_write(key, parent)?];
    for (&owner, block) in blocks.iter().filter(|(owner, block)| before.get(*owner) != Some(*block)) {
        writes.push(block_write(key, parent, owner, block)?);
    }
    Ok(writes)
}

/// The maximum of the bound of `key` that the definition at the predecessor declares.
fn declared_maximum<V: Predecessor>(view: &AtCommit<'_, V>, key: &LedgerKey) -> Result<Option<u64>, Refusal> {
    let defined = view.definition(&key.bound.table)?;
    Ok(defined.and_then(|defined| rtdb_schema::model::bounded(&defined.def)
        .find(|(index, _)| *index == key.bound.index.as_str()).map(|(_, total)| total.max)))
}

impl Reclaims {
    /// Whether the ledger of `group` lends no headroom after this. A timeline never lends any.
    fn close<V: Predecessor>(&mut self, view: &AtCommit<'_, V>, group: &GroupPlan) -> Result<bool, Unread> {
        let key = &group.ledger;
        match bounds_step::close_precheck(group.timed.is_some(), self.0.contains_key(key), group.fresh) {
            ClosePrecheck::AlreadyClosed => Ok(true),
            ClosePrecheck::FreshUnclosable => Ok(false),
            ClosePrecheck::NeedsRead => self.close_stored(view, key),
        }
    }

    fn close_stored<V: Predecessor>(&mut self, view: &AtCommit<'_, V>, key: &LedgerKey) -> Result<bool, Unread> {
        let Some(max) = declared_maximum(view, key)? else { return Ok(false) };
        let mut predecessor = Held::new(max, false);
        let mut parent = predecessor.parent(view, key)?;
        // An account that holds nothing lends nothing, and its refusal needs no row.
        if movement::lent(parent.mode == Mode::Exact, !parent.blocks.is_empty(), !parent.credits.is_empty()) == Lent::Nothing {
            return Ok(true);
        }
        let before = predecessor.read_blocks(view, key, parent.owners())?;
        let mut blocks = before.clone();
        parent.enter_exact(&mut blocks).map_err(|_| Refusal::EvidenceUnavailable)?;
        let writes = exact_reclaim_writes(key, &parent, &before, &blocks)?;
        self.0.insert(key.clone(), ExactReclaim { parent, blocks, writes });
        Ok(true)
    }

    pub(super) fn writes(&self) -> impl Iterator<Item = &Write> {
        self.0.values().flat_map(|reclaim| &reclaim.writes)
    }

    fn seed(&self, key: &LedgerKey, state: &mut Held) {
        if bounds_step::reclaims_should_seed(state.fresh, self.0.contains_key(key))
            && let Some(reclaim) = self.0.get(key)
        {
            // The writes of the reclaim store these rows.
            state.rows = Moved::read(Some(reclaim.parent.clone()), reclaim.blocks.clone());
        }
    }
}

pub(super) enum Spend {
    Writes(Vec<Write>),
    Refused(Refusal),
}

fn collect_moved_writes(reclaims: &Reclaims, settled: Vec<Write>) -> Result<Vec<Write>, Refusal> {
    let mut moved = BTreeMap::new();
    for write in reclaims.writes().cloned().chain(settled) { moved.insert(ledger_write_key(&write)?, write); }
    Ok(moved.into_values().collect())
}

fn collect_denial_contributors(group: &GroupPlan) -> BoundContributors {
    BoundContributors { mutations: group.contributors.iter().copied().collect() }
}

fn table_has_bound_or_seed(defined: &Defined, position: u64) -> bool {
    let has_seed = defined.staged.iter().any(|stage| {
        stage.seed.is_some_and(|generation| {
            bounds_step::seed_from_earlier_batch(true, generation, position)
        })
    });
    bounds_step::counts_writes(declares_bound(&defined.def), usize::from(has_seed))
}

fn writes_may_affect_bounds<V: Predecessor>(
    view: &AtCommit<'_, V>, ordered: &OrderedWrites<'_>,
) -> Result<bool, Refusal> {
    if ordered.seed.is_some() {
        return Ok(true);
    }
    let mut last_uncharged: Option<&TableName> = None;
    for write in ordered.writes {
        match write {
            Write::Define { def, lineage, .. } => {
                if declares_bound(def) {
                    return Ok(true);
                }
                if let Lineage::Evolves { staged, .. } = lineage
                    && staged.iter().any(|stage| stage.seed.is_some())
                {
                    return Ok(true);
                }
                if view.definition(&def.table)?.is_some_and(|prior| table_has_bound_or_seed(prior, ordered.position.0)) {
                    return Ok(true);
                }
                last_uncharged = Some(&def.table);
            }
            Write::Drop(table) => {
                if view.definition(table)?.is_some_and(|prior| table_has_bound_or_seed(prior, ordered.position.0)) {
                    return Ok(true);
                }
                last_uncharged = Some(table);
            }
            Write::Put { table, .. } | Write::Delete { table, .. } | Write::Erase { table, .. } => {
                if bound::is_bound_table(table) || last_uncharged == Some(table) {
                    continue;
                }
                if view.definition(table)?.is_some_and(|defined| table_has_bound_or_seed(defined, ordered.position.0)) {
                    return Ok(true);
                }
                last_uncharged = Some(table);
            }
            _ => {}
        }
    }
    Ok(false)
}

/// The bound rows the batch moves, judged at the commit's time: the writes to append, or the refusal.
pub(super) fn spend<V: Predecessor>(
    view: &AtCommit<'_, V>, ordered: &OrderedWrites<'_>, reclaims: &mut Reclaims,
) -> Result<Spend, Refusal> {
    if !writes_may_affect_bounds(view, ordered)? {
        return Ok(Spend::Writes(Vec::new()));
    }
    let plan = ordered.plan(view)?;
    let held = plan.charges.spends(|key| Ok(maximum(plan.overlay.definition(&key.table)?, plan.staged(&key.table)?, &key.index)))?;
    let Charges { groups: plan, histories, active } = plan.charges;
    let mut crossed = gathered(plan.iter().map(|group| -> Result<_, Unread> {
        Ok(group.first_crossing(view, &histories)?.map(|denial| (group, denial)))
    }).collect()).map_err(refusal)?;
    let first = earliest(&crossed, |(group, denial), (previous, other)| (denial.order, &group.key) < (other.order, &previous.key));
    if let Some(first) = first {
        let (group, denial) = crossed.swap_remove(first);
        let contributors = collect_denial_contributors(group);
        let exact = reclaims.close(view, group).map_err(refusal)?;
        return Ok(Spend::Refused(Capacity::with_contributors(
            group.key.table.clone(), group.key.index.clone(), group.scope.clone(),
            denial.full, contributors, Some(denial.crossing), exact,
        )));
    }

    let mut settled = settle(view, held, reclaims, ordered.removes_for_good)?;
    settled.extend(timelines(view, &plan, &active)?);
    Ok(Spend::Writes(collect_moved_writes(reclaims, settled)?))
}

/// The timeline rows each surviving bound's operations move.
fn timelines<S: StoredRows>(view: &S, groups: &[GroupPlan], active: &Groups<BoundKey>) -> Result<Vec<Write>, Refusal> {
    let moved = groups.iter().filter(|group| active.find(&group.key) == Some(group.history)).map(|group| -> Result<_, Unread> {
        let Some(steps) = &group.timed else { return Ok(None) };
        Ok(Some(group.timeline(view, steps)?.map_err(|_| Refusal::EvidenceUnavailable)?))
    }).collect();
    Ok(gathered(moved).map_err(refusal)?.into_iter().flatten().collect())
}

/// Whether a live lease keeps an emptied account.
fn is_leased(state: &Held, now: i64, for_good: bool) -> bool {
    let any_live = state.rows.blocks().values().any(|block| block.live_headroom(state.max, now) != 0);
    bounds_step::account_lease_active(for_good, any_live)
}

/// Deletes an account that holds nothing, with every block that it lists or that the batch moved.
fn push_ended_account(key: &LedgerKey, parent: &BoundRow, state: &Held, writes: &mut Vec<Write>) {
    writes.push(Write::delete_ended(Ended::Parent, OwnTable::Parents.table(), key.parent_key()));
    let listed: Vec<u64> = parent.owners().collect();
    writes.extend(state.rows.ended(&listed).into_iter().map(|owner| Write::delete_ended(Ended::Block, OwnTable::Blocks.table(), key.block_key(owner))));
}

fn push_moved_rows(key: &LedgerKey, parent: &BoundRow, state: &Held, writes: &mut Vec<Write>) -> Result<(), Refusal> {
    if state.rows.is_parent_moved() { writes.push(parent_write(key, parent)?); }
    for (owner, block) in state.rows.written() { writes.push(block_write(key, parent, owner, &block)?); }
    Ok(())
}

fn push_settled_writes(key: &LedgerKey, state: &Held, now: i64, for_good: bool, writes: &mut Vec<Write>) -> Result<(), Refusal> {
    let Some(parent) = state.rows.parent() else { return Ok(()) };
    if !parent.accounts().is_some_and(|accounts| accounts.conserved()) {
        return Err(contradicts(&bound::bounds_table().table));
    }
    if parent.emptied(state.rows.blocks(), is_leased(state, now, for_good)) {
        push_ended_account(key, parent, state, writes);
        return Ok(());
    }
    push_moved_rows(key, parent, state, writes)
}

/// The ledger rows each bound's net change moves. Every commit that changes a bounded quantity settles here. An account that the
/// change empties is deleted with its blocks. A live lease keeps it, so a scope that goes to zero and back within the lease moves
/// its block alone, unless the commit removes rows `for_good`.
fn settle<S: StoredRows>(
    view: &S, held: BTreeMap<LedgerKey, Held>, reclaims: &Reclaims, for_good: bool,
) -> Result<Vec<Write>, Refusal> {
    let mut writes = Vec::new();
    for (key, mut state) in held {
        reclaims.seed(&key, &mut state);
        judge_bound(view, &key, &mut state).map_err(refusal)?;
        push_settled_writes(&key, &state, view.time(), for_good, &mut writes)?;
    }
    Ok(writes)
}

/// The ledger rows moved by an erase no submit makes, which ends each of `ended`: a stored row over the valid time it ends in, with
/// its table's definition and the columns that it does not tell. A total that keeps erased rows is charged for them still, and so is
/// one that needs such a column ([`stays_charged`]). An erase is never refused for want of room.
pub fn settle_erased<'r, S: StoredRows>(
    stored: &S, ended: impl IntoIterator<Item = (&'r Defined, &'r Row, &'r BTreeSet<String>)>,
) -> Result<Vec<Write>, Refusal> {
    let mut charges = Charges::new();
    let mut moves = Moves::new();
    let mut definitions = BTreeMap::new();
    for (defined, row, lacks) in ended {
        let def = &defined.def;
        definitions.insert(&def.table, defined);
        let subject = Subject { table: &def.table, period: def.valid_time(), generations: Generations::Stored(&defined.bounds) };
        let mut totals = bounded(def);
        totals.extend(seeding(stored, &def.table, &row.key(), &defined.staged)?);
        for total in totals.iter().filter(|total| bounds_step::erase_refunds(total.keeps_erased, is_untold(total.bound, lacks))) {
            charges.replace(&mut moves, &subject, total, std::slice::from_ref(row), None)?.ok_or(Refusal::EvidenceUnavailable)?;
        }
    }
    charges.admit(moves)?;
    let held = charges.spends(|key| Ok(definitions.get(&key.table)
        .and_then(|defined| maximum(Some(&defined.def), &defined.staged, &key.index))))?;
    let mut writes = settle(stored, held, &Reclaims::default(), true)?;
    writes.extend(timelines(stored, &charges.groups, &charges.active)?);
    Ok(writes)
}

/// Escrow only puts or deletes its own rows.
fn ledger_write_key(write: &Write) -> Result<(TableName, Vec<u8>), Refusal> {
    match write {
        Write::Put { table, row } => Ok((table.clone(), row.key())),
        Write::Delete { table, key, .. } => Ok((table.clone(), key.clone())),
        _ => Err(Refusal::EvidenceUnavailable),
    }
}

fn defined_tables(writes: &[Write]) -> BTreeSet<&TableName> {
    writes.iter().filter_map(|write| match write {
        Write::Define { def, .. } => Some(&def.table),
        Write::Drop(table) => Some(table),
        Write::Put { .. } | Write::Delete { .. } | Write::Erase { .. } | Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } | Write::InstantSeries(_) => None,
    }).collect()
}

/// What `write` leaves staged and bounded, where it evolves `table`.
fn evolved_by(write: &Write, table: &TableName) -> Option<Evolved> {
    match write {
        Write::Define { def, lineage: Lineage::Evolves { staged, bounds, .. }, .. } if def.table == *table => Some((staged.clone(), bounds.clone())),
        _ => None,
    }
}

fn evolved_for(writes: &[Write], table: &TableName) -> Evolved {
    writes.iter().rev().find_map(|write| evolved_by(write, table)).unwrap_or_default()
}

fn push_new_seeds(table: &TableName, committed: &[StagedIndex], evolved: &[StagedIndex], ends: &mut Vec<Write>) -> Result<(), Refusal> {
    // A seed begun here has counted no row.
    for (index, generation) in evolved.iter().filter_map(|stage| Some((&stage.index.name, stage.seed?))) {
        if committed.iter().any(|stage| bounds_step::seeds_generation(stage.index.name == *index, stage.seed, generation)) { continue; }
        let seed = SeedRow { table: table.clone(), index: index.clone(), generation, reached: None, whole: false };
        ends.push(seed.row().ok_or(Refusal::EvidenceUnavailable)?.into());
    }
    Ok(())
}

/// The ends of the generations of `table` that the batch ends, and the seeds that it begins there.
fn push_table_ends<V: Predecessor>(
    overlay: &Overlay<'_, V>, writes: &[Write], table: &TableName, committed: &Defined, ends: &mut Vec<Write>,
) -> Result<(), Refusal> {
    let next = if overlay.fresh.contains(table) { None } else { overlay.definition(table)? };
    for index in bound::ending(&committed.def, next) {
        let generation = *committed.bounds.get(index).ok_or(Refusal::EvidenceUnavailable)?;
        ends.push(bound::end_row(table, index, generation).ok_or(Refusal::EvidenceUnavailable)?.into());
    }
    let evolved = evolved_for(writes, table);
    for (index, generation) in abandoned(&committed.staged, &evolved) {
        ends.push(bound::end_row(table, index, generation).ok_or(Refusal::EvidenceUnavailable)?.into());
    }
    push_new_seeds(table, &committed.staged, &evolved.0, ends)
}

/// The ends of the bound generations the batch's definitions end (SHARD-v2 R59), and the seeds its stages begin. For each table it
/// drops or defines anew, every bound of its committed definition ends, and for each table it redefines, every bound the new
/// definition no longer declares ([`bound::ending`]). A seeded generation ends once it is neither staged nor declared. An end is one
/// row naming the generation. The generation's own rows stay as they are: a bound begun later has another generation in its keys, so
/// no judge reads them again.
pub(super) fn ended<V: Predecessor>(view: &AtCommit<'_, V>, overlay: &Overlay<'_, V>, writes: &[Write]) -> Result<Vec<Write>, Refusal> {
    let mut ends = Vec::new();
    for table in defined_tables(writes) {
        let Some(committed) = view.definition(table)? else { continue };
        push_table_ends(overlay, writes, table, committed, &mut ends)?;
    }
    Ok(ends)
}

/// The seeded generations of `staged` that a definition leaving `next` neither keeps staged nor declares.
fn abandoned<'d>(staged: &'d [StagedIndex], next: &Evolved) -> impl Iterator<Item = (&'d str, u64)> {
    staged.iter().filter_map(|stage| Some((stage.index.name.as_str(), stage.seed?))).filter(move |(index, generation)| {
        movement::is_abandoned(*generation, next.1.get(*index).copied(),
            next.0.iter().any(|kept| kept.index.name == *index && kept.seed == Some(*generation)))
    })
}

/// Whether the stage that `page` seeds still stands at its generation.
fn stage_stands<V: Predecessor>(view: &AtCommit<'_, V>, page: &BoundSeedPage) -> Result<bool, Refusal> {
    Ok(view.definition(&page.table)?.is_some_and(|defined| seeding_stage(defined, page).is_some()))
}

/// The advance of a seeding page, or nothing where it no longer applies: another decision followed the read, the stage is gone, or
/// the seed stands elsewhere. No row can then be missed or counted twice, because every write to a counted row moves the ledger
/// itself and one to a later row is read by the page that reaches it.
pub(super) fn seed<V: Predecessor>(view: &AtCommit<'_, V>, head: Head, page: &BoundSeedPage) -> Result<Vec<Write>, Refusal> {
    if head.cut.through.0 != page.basis { return Ok(Vec::new()); }
    if !stage_stands(view, page)? { return Ok(Vec::new()); }
    let held = seed_row(view, &page.table, &page.index, page.generation)?;
    if !movement::page_counts(head.cut.through.0, page.basis, held.whole, held.reached == page.after) { return Ok(Vec::new()); }
    let next = SeedRow { whole: page.through.is_none(), reached: page.through.clone().or(held.reached.clone()), ..held };
    Ok(vec![next.row().ok_or(Refusal::EvidenceUnavailable)?.into()])
}

/// The deletes of a reclamation page (SHARD-v2 R59): each nominated row that is stored and whose generation has ended. No judge reads
/// or writes a row of an ended generation, so a page needs no order among the others, and a row left behind changes no decision.
pub(super) fn reclaim<V: Predecessor>(view: &AtCommit<'_, V>, rows: &[LedgerRow]) -> Result<Vec<Write>, Refusal> {
    let ends = bound::bound_ends_table().table;
    let mut writes = Vec::new();
    for LedgerRow { table, key } in rows {
        let end = bound::end_key(table, key).ok_or(Refusal::EvidenceUnavailable)?;
        if view.view.versions(&ends, &end)?.is_empty() || view.view.versions(table, key)?.is_empty() { continue; }
        writes.push(Write::delete_ended(Ended::Reclaimed, table.clone(), key.clone()));
    }
    Ok(writes)
}

/// Sets the credit of `owner` in its parent, and moves the parent where the credit changes.
fn move_credit(account: &mut BoundRow, bound: &mut Held, owner: u64, action: CreditUpdateAction) {
    match action {
        CreditUpdateAction::Unchanged => return,
        CreditUpdateAction::RemoveCredit => { account.credits.remove(&owner); }
        CreditUpdateAction::SetCredit(next) => { account.credits.insert(owner, next); }
    }
    bound.rows.move_parent(account.clone());
}

fn apply_credit_netting(
    account: &mut BoundRow, bound: &mut Held, owner: u64, block: &BlockRow, delta: i128,
) -> Result<i64, Unread> {
    let credit = account.credits.get(&owner).copied().unwrap_or(0);
    if !movement::agrees(account.stores(owner, block).is_some(), account.mode == Mode::Exact, block.headroom, credit, block.spent) {
        return Err(contradicts(&bound::bound_blocks_table().table).into());
    }
    let Netted { credit: remaining, delta } = netted(block.spent, credit, delta).ok_or(Refusal::EvidenceUnavailable)?;
    move_credit(account, bound, owner, bounds_step::credit_update_action(credit, remaining));
    Ok(delta)
}

/// Moves the parent, the block of `owner` and every block that a reclaim folded.
fn move_reclaimed(bound: &mut Held, owner: u64, lent: BoundRow, block: BlockRow, folded: BTreeMap<u64, BlockRow>) {
    bound.rows.move_parent(lent);
    bound.rows.move_block(owner, block);
    for (other, folded) in folded { bound.rows.settle_block(other, folded); }
}

/// Moves the rows of a judged change. What still asks for a row, or has no representation, is refused.
fn move_judged(bound: &mut Held, owner: u64, judged: Judged) -> Result<(), Unread> {
    match judged {
        Judged::Local(after) => bound.rows.settle_block(owner, after),
        Judged::Borrowed { bound: lent, block } => { bound.rows.move_parent(lent); bound.rows.move_block(owner, block); }
        // The crossing check admitted the change, so what does not fit is owed and moves the rows as a reclaim does.
        Judged::Reclaimed { bound: lent, block, others } | Judged::Owed { bound: lent, block, others } => move_reclaimed(bound, owner, lent, block, others),
        Judged::Refused(_) | Judged::Unrepresentable | Judged::NeedsParent | Judged::NeedsBlocks(_) => return Err(Refusal::EvidenceUnavailable.into()),
    }
    Ok(())
}

fn settle_judged_delta<S: StoredRows>(
    view: &S, key: &LedgerKey, bound: &mut Held, account: &BoundRow, owner: u64, block: BlockRow, delta: i64,
) -> Result<(), Unread> {
    let (max, now) = (bound.max, view.time());
    let judge = |others: Option<&BTreeMap<u64, BlockRow>>| ledger::judge(owner, block, delta, max, now, Some(account), others, PastFull::Owe);
    let judged = match judge(None) {
        Judged::NeedsBlocks(_) => judge(Some(&bound.others(view, key, account, owner)?)),
        judged => judged,
    };
    move_judged(bound, owner, judged)
}

/// One bound's net change of the batch, charged to the block at `Home`, where every row lies.
fn judge_bound<S: StoredRows>(
    view: &S, key: &LedgerKey, bound: &mut Held,
) -> Result<(), Unread> {
    let (owner, delta) = (u64::from(HOME_OWNER), bound.spend);
    if delta == 0 { return Ok(()); }
    let mut account = bound.parent(view, key)?;
    let block = bound.block(view, key, owner, account.blocks.contains_key(&owner))?;
    let delta = apply_credit_netting(&mut account, bound, owner, &block, delta)?;
    if delta == 0 { return Ok(()); }
    settle_judged_delta(view, key, bound, &account, owner, block, delta)
}

fn refusal(unread: Unread) -> Refusal {
    match unread {
        Unread::Keys(keys) => Refusal::BoundUnread { keys },
        Unread::Refused(refusal) => refusal,
    }
}

fn parent_write(key: &LedgerKey, parent: &BoundRow) -> Result<Write, Refusal> {
    Ok(bound::parent_row(key, parent).ok_or(Refusal::EvidenceUnavailable)?.into())
}

/// The write of a block that moved. An emptied block is deleted, so a parent lists every block row there is.
fn block_write(key: &LedgerKey, parent: &BoundRow, owner: u64, block: &BlockRow) -> Result<Write, Refusal> {
    if !parent.stores(owner, block).ok_or(Refusal::EvidenceUnavailable)? {
        return Ok(Write::delete_ended(Ended::Block, OwnTable::Blocks.table(), key.block_key(owner)));
    }
    Ok(bound::block_row(key, owner, block).ok_or(Refusal::EvidenceUnavailable)?.into())
}
