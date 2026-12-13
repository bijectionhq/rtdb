//! An escrowed bound as committed rows (SHARD-v2 R59): the parent row and each owner's block row, and the movements between
//! them, as pure values the commit judge reads at one cut and writes in the same commit as the spend that moved them.
//!
//! One concept with R45: a bound is the commit-judged capacity condition over a declared total, held in escrow so that a spend
//! asks nobody while its owner's block has room.
//!
//! - **Block.** Each owner holds a [`BlockRow`] `{spent, headroom, lease}`. `spent` is committed data: it changes only through
//!   committed spends and refunds, and it never expires. `headroom` is leased: past its lease, the owner cannot spend it, and
//!   the next movement that reads the block folds it back ([`BoundRow::fold`]). Lease expiry returns headroom only.
//! - **Parent.** The [`BoundRow`] holds `max`, `free`, `debt` and every owner's outstanding block (its `spent + headroom`, as the
//!   last movement left it). Conservation, at every cut: `Σ(spent + headroom) + free = max + debt` ([`Accounts::conserved`]).
//! - **Spend.** A positive delta within the live headroom moves headroom into spent, at the owner, alone ([`BlockRow::spend`]).
//!   A negative delta (a refund or a credit) is never refused: it moves spent back into headroom.
//! - **Borrow and refill.** Only when the headroom runs out does the owner borrow from the parent ([`BoundRow::lend`]), which
//!   lends half of what is free and never less than the spend needs, so blocks shrink as the bound nears.
//! - **Refusal.** The parent refuses only after a reclaim at one cut: every other owner's headroom folded back
//!   ([`BoundRow::reclaim`]), and the spend still does not fit. Every block is then spent, so a refusal is exact:
//!   `Σ spent + delta > max`.
//! - **Lowering.** Lowering `max` ([`BoundRow::set_max`]) takes what it can from `free` and records the rest as `debt`, which the
//!   next folds pay back first. Spent above the new maximum is never refused retroactively: new spends refuse until the total is
//!   back under it. A block lent under a higher maximum is not spendable until it is re-lent ([`BlockRow::lent_under`]), so a
//!   lowering binds the next spend of every owner.
//! - **Debt of a writer the bound is above (R45).** A spend by a writer whose clearance does not dominate the bound's domain must
//!   not learn whether it fits, so it is never refused on fit ([`OnFull::Owe`]): where the reclaim at one cut leaves too little
//!   free, it commits all the same, taking what is free and owing the rest as `debt` ([`BoundRow::overdraw`]). Conservation holds,
//!   and a later spend of a cleared writer is judged against `max + debt` exactly as after a lowering: it refuses until folds and
//!   refunds have paid the debt back and freed room. A debt lapses the lease of every block at the cut ([`BlockRow::lapse`]), so a
//!   refund's headroom is never spent locally while the debt stands: it is spent only once re-lent, and the lend pays the debt first.
//!
//! Time is the commit's history time in microseconds, which every replay of the commit judges at again: a lease decision is a
//! pure function of the rows and the commit.
//!
//! **A volatile bound** (a runtime bound such as the database quota `U`, whose spends are admissions and whose refunds are
//! publishes) is held in the same rows, but its spends are never committed: an owner spends its block in memory, and states what it
//! holds of the quantity (`held`) each time a system `Xact` moves the block ([`borrow`], [`BoundRow::give_back`]). So:
//!
//! - **Restatement.** A movement first restates the owner's block at `held` against the parent's account of it
//!   ([`BoundRow::restate`]): what it holds within its account is spent, the rest headroom; what it holds above (spends of a lapsed
//!   lease, or an owner that held the whole bound before the database was placed) is taken from what is free, the remainder as debt.
//! - **Reclaim.** Another owner's live headroom may already be spent in memory, so a reclaim at one cut folds back only headroom
//!   whose lease has lapsed ([`BoundRow::reclaim_lapsed`]); an owner holding a live headroom is asked to give it back
//!   ([`BoundRow::asked`]), which its next movement does, and the borrower asks again. A refusal comes only once no other owner
//!   holds any headroom: it is exact over what every owner stated, `Σ held + need > max`.
//! - **Lease.** The owner spends its headroom only until [`SPEND_MICROS`] past the lend, two thirds of [`LEASE_MICROS`]; the parent
//!   takes a lapsed headroom back only at [`LEASE_MICROS`]. A clock drift under the margin cannot let both spend one headroom; a
//!   breach is a transient over-admission of at most one block, which the owner's next restatement charges back, never a wrong
//!   refusal.

use std::collections::{BTreeMap, BTreeSet};

/// How long a lent headroom may be spent past the commit that lent it, in history-time microseconds.
pub const LEASE_MICROS: i64 = 30_000_000;

/// How long the owner of a volatile bound's block spends its headroom past the lend, in history-time microseconds: two thirds of
/// [`LEASE_MICROS`], so the owner stops before the parent may reclaim it.
pub const SPEND_MICROS: i64 = LEASE_MICROS / 3 * 2;

/// An owner's block of a bound, as its row holds it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockRow {
    /// What the owner's committed rows hold of the bounded quantity. Committed data: it never expires.
    pub spent: u64,
    /// What the owner may still spend without asking the parent, while its lease lives.
    pub headroom: u64,
    /// The history time the headroom may be spent until, exclusive.
    pub lease_until: i64,
    /// The bound's maximum when the headroom was lent: a lowering below it makes the headroom unspendable until it is re-lent.
    pub lent_under: u64,
}

/// What a spend lacks: the amount above the block's live headroom.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Short {
    pub missing: u64,
}

impl BlockRow {
    /// What the block holds in all, spent or not: the parent's account of it.
    pub const fn granted(&self) -> u64 { self.spent.saturating_add(self.headroom) }

    /// The headroom spendable at `now` under the bound's current `max`: nothing past the lease, nothing lent under a higher maximum.
    pub const fn live_headroom(&self, max: u64, now: i64) -> u64 {
        if now < self.lease_until && self.lent_under <= max { self.headroom } else { 0 }
    }

    /// Ends the lease at `now`: the headroom the block holds, and any a refund later returns to it, is not spendable until the
    /// parent lends again, which pays the parent's debt back first.
    pub fn lapse(&mut self, now: i64) { self.lease_until = self.lease_until.min(now); }

    /// A signed spend of `delta` at `now` under `max`. A positive delta is the block's own bounded add: headroom into spent, asking
    /// nobody; [`Short`] says what the parent must lend first. A negative delta is a refund or a credit and is never refused: it
    /// moves spent back into headroom (no more than was spent), lapsed lease or not.
    pub fn spend(&self, delta: i64, max: u64, now: i64) -> Result<Self, Short> {
        if delta <= 0 {
            let back = self.spent.min(delta.unsigned_abs());
            return Ok(Self { spent: self.spent - back, headroom: self.headroom.saturating_add(back), ..*self });
        }
        let add = delta.unsigned_abs();
        let live = self.live_headroom(max, now);
        if add <= live {
            return Ok(Self { spent: self.spent.saturating_add(add), headroom: self.headroom - add, ..*self });
        }
        Err(Short { missing: add - live })
    }
}

/// How a bound admits charges.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Mode {
    /// Blocks may hold leased headroom.
    #[default]
    Lending,
    /// All blocks hold spent amounts only. The parent orders every charge and credit.
    Exact,
    /// A volatile reclaim failed. Holders must restate before lending can reopen.
    Closed,
}

/// The parent of a bound, as its row holds it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BoundRow {
    pub mode: Mode,
    pub external: super::tenure::Accounts,
    pub max: u64,
    /// What the parent can lend now.
    pub free: u64,
    /// What the blocks hold above the maximum (a lowering, or a spend owed by a writer the bound is above), until folds pay it back.
    pub debt: u64,
    /// Each owner's outstanding block, `spent + headroom` as the last movement left it.
    pub blocks: BTreeMap<u64, u64>,
    /// The owners of a volatile bound asked to give their headroom back: a borrow found too little free and these owners holding a
    /// live headroom it cannot reclaim at its cut ([`borrow`]). Each answers at its next movement. Empty for a declared total's bound.
    pub asked: BTreeSet<u64>,
}

/// What a parent holds at one cut. The identity is the conservation law of an escrowed bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Accounts {
    pub max: u64,
    /// Every owner's block, spent or not.
    pub blocks: u64,
    pub free: u64,
    pub debt: u64,
}

impl Accounts {
    /// `Σ(spent + headroom) + free == max + debt`: nothing is orphaned and nothing is counted twice, at every cut.
    pub fn conserved(&self) -> bool {
        self.free.min(self.debt) == 0
            && self.blocks.checked_add(self.free).is_some_and(|sum| Some(sum) == self.max.checked_add(self.debt))
    }
}

/// The proof of a refusal: every block was folded back at one cut, and the spend does not fit what is free.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refused {
    pub max: u64,
    /// What every owner has spent, after the reclaim: all of what the blocks hold.
    pub spent: u64,
    /// What the refused spend asked for.
    pub delta: u64,
}

impl Refused {
    /// The one fit/full bit (R45) a writer cleared for the bound may learn: `true` when the bound has no room for any positive
    /// spend, `false` when it has room, only less than this spend asked for.
    pub const fn full(&self) -> bool { self.spent >= self.max }
}

/// What a spend does that does not fit once every other owner's headroom is folded back at one cut (SHARD-v2 R59 with R45).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnFull {
    /// The spend is refused ([`Judged::Refused`]): its writer is cleared for the bound, and learns that it does not fit.
    Refuse,
    /// The spend commits and what free cannot cover is owed as debt ([`Judged::Owed`]): the bound is above its writer, which
    /// learns nothing of whether it fits.
    Owe,
}

impl BoundRow {
    /// The parent of a bound never lent: all of `max` is free.
    pub fn new(max: u64) -> Self { Self { max, free: max, ..Self::default() } }

    /// The parent's account at this cut.
    pub fn accounts(&self) -> Option<Accounts> {
        let blocks = self.blocks.values().try_fold(self.external.granted()?, |sum, granted| sum.checked_add(*granted))?;
        Some(Accounts { max: self.max, blocks, free: self.free, debt: self.debt })
    }

    /// What `owner`'s block holds in the parent's account.
    pub fn granted(&self, owner: u64) -> u64 { self.blocks.get(&owner).copied().unwrap_or(0) }

    /// The owners holding a block, every one of which a reclaim reads.
    pub fn owners(&self) -> impl Iterator<Item = u64> + '_ { self.blocks.keys().copied() }

    /// Sets the bound to `max` (a redefine). Raising it pays the debt first and frees the rest. Lowering it takes what it can from
    /// `free` and records the remainder as debt, which every later fold pays back before it frees anything.
    pub fn set_max(&mut self, max: u64) {
        if max >= self.max {
            self.returned(max - self.max);
        } else {
            let cut = self.max - max;
            let taken = cut.min(self.free);
            self.free -= taken;
            self.debt = self.debt.saturating_add(cut - taken);
        }
        self.max = max;
    }

    /// An amount back in the parent: it pays the debt first, then is free.
    pub(super) fn returned(&mut self, amount: u64) {
        let paid = amount.min(self.debt);
        self.debt -= paid;
        self.free = self.free.saturating_add(amount - paid);
    }

    /// Folds `owner`'s headroom back (a fold-back at lease end, a reclaim, a handoff): the block keeps what it spent, which never
    /// expires, and the parent takes the rest. Returns what went back.
    pub fn fold(&mut self, owner: u64, block: &mut BlockRow) -> u64 {
        let back = block.headroom;
        block.headroom = 0;
        self.debit(owner, back);
        self.returned(back);
        back
    }

    fn debit(&mut self, owner: u64, amount: u64) {
        if let Some(granted) = self.blocks.get_mut(&owner) {
            *granted = granted.saturating_sub(amount);
            if *granted == 0 {
                self.blocks.remove(&owner);
            }
        }
    }

    fn credit(&mut self, owner: u64, amount: u64) {
        if amount > 0 {
            *self.blocks.entry(owner).or_insert(0) += amount;
        }
    }

    /// Lends `owner` at least `need` at `now`: half of what is free, never less than `need`. Its own headroom is folded back first,
    /// so what it holds after is one fresh lease under the current maximum. `None` when what is free after that fold cannot cover
    /// `need`, and then nothing moves.
    pub fn lend(&mut self, owner: u64, block: &mut BlockRow, need: u64, now: i64) -> Option<u64> {
        if self.mode != Mode::Lending {
            return None;
        }
        let (mut parent, mut held) = (self.clone(), *block);
        parent.fold(owner, &mut held);
        if parent.free < need {
            return None;
        }
        let amount = need.max(parent.free / 2).min(parent.free);
        parent.free -= amount;
        parent.credit(owner, amount);
        held.headroom = amount;
        held.lease_until = now.saturating_add(LEASE_MICROS);
        held.lent_under = parent.max;
        *self = parent;
        *block = held;
        Some(amount)
    }

    /// The reclaim at one cut: every other owner's headroom folded back, expired or not. `others` must be every owner the parent
    /// lists but `owner`; an owner missing from it leaves the reclaim incomplete ([`Missing`]), and nothing is refused on it.
    pub fn reclaim<'b>(
        &mut self, owner: u64, others: impl IntoIterator<Item = (u64, &'b mut BlockRow)>,
    ) -> Result<u64, Missing> {
        let mut seen = std::collections::BTreeSet::new();
        let mut back = 0u64;
        for (other, block) in others {
            if other == owner { continue; }
            seen.insert(other);
            back = back.saturating_add(self.fold(other, block));
        }
        let missing: Vec<u64> = self.owners().filter(|other| *other != owner && !seen.contains(other)).collect();
        if missing.is_empty() { Ok(back) } else { Err(Missing { owners: missing }) }
    }

    /// Close all leases of a committed total after a failed reclaim at this cut.
    /// The caller must supply the complete predecessor, including the requesting owner's block.
    pub fn enter_exact(&mut self, blocks: &mut BTreeMap<u64, BlockRow>) -> Result<(), Missing> {
        let owners: Vec<_> = self.owners().filter(|owner| !blocks.contains_key(owner)).collect();
        if !owners.is_empty() {
            return Err(Missing { owners });
        }
        for (&owner, block) in blocks {
            self.fold(owner, block);
            block.lapse(i64::MIN);
        }
        self.mode = Mode::Exact;
        Ok(())
    }

    /// Credits pay the parent first. Reopen after a credit leaves more than one eighth free.
    fn credit_exact(&mut self, owner: u64, block: &mut BlockRow, credit: u64) {
        let returned = credit.min(block.spent);
        block.spent -= returned;
        self.debit(owner, returned);
        self.returned(returned);
        if returned != 0 {
            self.reopen_after_credit();
        }
    }

    pub(super) fn reopen_after_credit(&mut self) {
        if self.asked.is_empty() && self.debt == 0 && self.free > self.max / 8 {
            self.mode = Mode::Lending;
        }
    }

    /// A merge, a retirement or a restore that ends `from`'s ownership in favour of `to`: `from`'s headroom goes back to the parent
    /// and what it spent moves to `to`'s block, in the one commit, so no block is orphaned and no spent amount is dropped or counted
    /// twice. `from` holds nothing after.
    pub fn fold_into(&mut self, from: u64, ended: &mut BlockRow, to: u64, receiver: &mut BlockRow) -> u64 {
        let returned = self.fold(from, ended);
        if from == to {
            return returned;
        }
        let moved = ended.spent;
        self.debit(from, moved);
        self.credit(to, moved);
        receiver.spent = receiver.spent.saturating_add(moved);
        if self.mode == Mode::Exact {
            receiver.lapse(i64::MIN);
        }
        ended.spent = 0;
        self.asked.remove(&from);
        returned
    }

    /// Commits `owner`'s spend of `add` that the reclaim at one cut could not make room for ([`OnFull::Owe`]): its own headroom
    /// folded back first, then the spend taken from what is free and the remainder owed as debt, all of it spent at the block.
    /// Conserved: the block grows by `add`, and `free` falls and `debt` rises by `add` between them. Returns what is owed.
    pub fn overdraw(&mut self, owner: u64, block: &mut BlockRow, add: u64) -> Option<u64> {
        let mut candidate = self.clone();
        let mut after = *block;
        candidate.fold(owner, &mut after);
        let taken = add.min(candidate.free);
        candidate.free -= taken;
        candidate.debt = candidate.debt.checked_add(add - taken)?;
        let granted = candidate.granted(owner).checked_add(add)?;
        candidate.blocks.insert(owner, granted);
        after.spent = after.spent.checked_add(add)?;
        if !candidate.accounts()?.conserved() { return None; }
        *self = candidate;
        *block = after;
        Some(add - taken)
    }

    /// Restates `owner`'s block of a volatile bound at `held`, what it holds of the quantity now. The parent's account of the block
    /// stays what it was lent: what `held` takes of it is spent, the rest headroom. What `held` holds above it (spends of a lapsed lease,
    /// or the first restatement of an owner that held the whole bound before the database was placed) joins the block, taken from what
    /// is free and recorded as debt where free cannot cover it, so the account stays conserved and later folds pay it back.
    pub fn restate(&mut self, owner: u64, block: &mut BlockRow, held: u64) {
        let granted = self.granted(owner);
        if held > granted {
            let excess = held - granted;
            let taken = excess.min(self.free);
            self.free -= taken;
            self.debt = self.debt.saturating_add(excess - taken);
            self.credit(owner, excess);
        }
        block.spent = held;
        block.headroom = granted.saturating_sub(held);
    }

    /// The reclaim of a volatile bound at one cut: every other owner's headroom whose lease lapsed at `now` folded back. A live
    /// headroom may be spent at its owner already, so only its owner gives it back ([`Self::give_back`]). `others` must be every owner
    /// the parent lists but `owner`, as [`Self::reclaim`] requires.
    pub fn reclaim_lapsed<'b>(
        &mut self, owner: u64, others: impl IntoIterator<Item = (u64, &'b mut BlockRow)>, now: i64,
    ) -> Result<u64, Missing> {
        let mut seen = BTreeSet::new();
        let mut back = 0u64;
        for (other, block) in others {
            if other == owner { continue; }
            seen.insert(other);
            if now >= block.lease_until {
                back = back.saturating_add(self.fold(other, block));
            }
        }
        // Every listed owner read, or nothing judged on the reclaim.
        let unread: Vec<u64> = self.owners().filter(|other| *other != owner && !seen.contains(other)).collect();
        match unread.is_empty() {
            true => Ok(back),
            false => Err(Missing { owners: unread }),
        }
    }

    /// `owner` gives its block of a volatile bound back at `held` (a reclaim it was asked for, an idle lease's end, a restore):
    /// restated, its headroom folded into the parent, and any ask it had answered. Returns what went back.
    pub fn give_back(&mut self, owner: u64, block: &mut BlockRow, held: u64) -> u64 {
        self.restate(owner, block, held);
        self.asked.remove(&owner);
        let returned = self.fold(owner, block);
        if self.mode == Mode::Closed {
            block.lapse(i64::MIN);
            self.reopen_after_credit();
        }
        returned
    }
}

/// What one borrow of a volatile bound decided, over the rows read at one cut.
#[derive(Debug)]
pub enum Borrowed {
    Unrepresentable,
    /// Lent: the parent, the block and every lapsed block the reclaim folded change in the same commit.
    Lent { bound: BoundRow, block: BlockRow, others: BTreeMap<u64, BlockRow> },
    /// No headroom issued. The movement orders closure or restates a holder while lending is closed.
    Waiting { bound: BoundRow, block: BlockRow, others: BTreeMap<u64, BlockRow> },
    /// No other owner holds any headroom at this cut and what is free cannot cover the need: exact over what every owner stated.
    Refused(Refused),
    /// The judge needs these owners' blocks to reclaim at one cut.
    NeedsBlocks(Missing),
}

/// One borrow (or, with `need` 0, one renewal) by `owner` of a volatile bound of `max` at `now`, stating that it holds `held` of the
/// quantity: its block restated, then lent at least `need` (half of what is free); else every lapsed headroom reclaimed at the cut and
/// lent. A failed reclaim closes lending and asks every other holder for its statement before returning its headroom.
/// A borrow while closed returns its own headroom and asks again after the reclaim settles.
/// `bound` is the parent read at the cut (a bound never lent reads as [`BoundRow::new`]), `others` every
/// other owner's block read at the cut, `None` while unread.
pub fn borrow(
    owner: u64, block: BlockRow, held: u64, need: u64, max: u64, now: i64, bound: &BoundRow, others: Option<&BTreeMap<u64, BlockRow>>,
) -> Borrowed {
    let mut parent = bound.clone();
    parent.set_max(max);
    let mut block = block;
    if parent.asked.contains(&owner) || parent.mode == Mode::Closed {
        parent.give_back(owner, &mut block, held);
        return Borrowed::Waiting { bound: parent, block, others: BTreeMap::new() };
    }
    parent.restate(owner, &mut block, held);
    if parent.lend(owner, &mut block, need, now).is_some() {
        return Borrowed::Lent { bound: parent, block, others: BTreeMap::new() };
    }
    let Some(others) = others else {
        let listed: Vec<u64> = parent.owners().filter(|other| *other != owner).collect();
        return if listed.is_empty() { refusal(&parent, &block, need).map_or(Borrowed::Unrepresentable, Borrowed::Refused) } else { Borrowed::NeedsBlocks(Missing { owners: listed }) };
    };
    let before_reclaim = parent.clone();
    let mut folded = others.clone();
    if let Err(missing) = parent.reclaim_lapsed(owner, folded.iter_mut().map(|(other, block)| (*other, block)), now) {
        return Borrowed::NeedsBlocks(missing);
    }
    if parent.lend(owner, &mut block, need, now).is_some() {
        return Borrowed::Lent { bound: parent, block, others: folded };
    }
    // The failed trial never returns another owner's credit before that owner restates.
    parent = before_reclaim;
    parent.asked = parent.owners().filter(|other| *other != owner).collect();
    parent.give_back(owner, &mut block, held);
    block.lapse(i64::MIN);
    parent.mode = Mode::Closed;
    Borrowed::Waiting { bound: parent, block, others: BTreeMap::new() }
}

/// A reclaim that did not read every block the parent lists: the owners still to read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Missing {
    pub owners: Vec<u64>,
}

/// One spend of `delta` by `owner` on a bound of `max`, at `now`, judged over the rows read at one cut: the block alone while it
/// has room, the parent once it does not, every block the parent lists once the parent has no room either.
#[derive(Debug)]
pub enum Judged {
    Unrepresentable,
    /// Within the block: only the block row changes.
    Local(BlockRow),
    /// The parent lent: the parent row and the block row change, in the same commit.
    Borrowed { bound: BoundRow, block: BlockRow },
    /// A reclaim at one cut made room: the parent and every block row change, in the same commit.
    Reclaimed { bound: BoundRow, block: BlockRow, others: BTreeMap<u64, BlockRow> },
    /// Every block was folded back at one cut and the spend does not fit, for a writer cleared for the bound ([`OnFull::Refuse`]).
    Refused(Refused),
    /// Every block was folded back at one cut and the spend did not fit, but its writer is one the bound is above ([`OnFull::Owe`]):
    /// it commits, owing what free could not cover as debt ([`BoundRow::overdraw`]). The parent, the block and every block the
    /// reclaim folded change in the same commit.
    Owed { bound: BoundRow, block: BlockRow, others: BTreeMap<u64, BlockRow> },
    /// The judge needs the parent row, which it has not read.
    NeedsParent,
    /// The judge needs these owners' blocks to reclaim at one cut.
    NeedsBlocks(Missing),
}

/// The pure decision of one spend. `bound` is the parent row read at the cut (`None` while unread; a parent never lent reads as
/// [`BoundRow::new`]), `others` every other owner's block read at the cut (`None` while unread). `on_full` is what a spend that
/// does not fit after the reclaim does: refused for a writer cleared for the bound, owed as debt for one it is above.
#[allow(clippy::too_many_arguments)]
pub fn judge(
    owner: u64, block: BlockRow, delta: i64, max: u64, now: i64, bound: Option<&BoundRow>, others: Option<&BTreeMap<u64, BlockRow>>,
    on_full: OnFull,
) -> Judged {
    if let Some(bound) = bound.filter(|bound| bound.mode == Mode::Exact) {
        let mut parent = bound.clone();
        parent.set_max(max);
        let mut block = block;
        if delta < 0 {
            parent.credit_exact(owner, &mut block, delta.unsigned_abs());
        } else if delta as u64 > parent.free && on_full == OnFull::Refuse {
            return refusal(&parent, &block, delta as u64).map_or(Judged::Unrepresentable, Judged::Refused);
        } else {
            if parent.overdraw(owner, &mut block, delta as u64).is_none() {
                return Judged::Unrepresentable;
            }
            block.lapse(i64::MIN);
        }
        return Judged::Borrowed { bound: parent, block };
    }
    if delta < 0 && block.spent != 0 && block.lease_until == i64::MIN && bound.is_none() {
        return Judged::NeedsParent;
    }
    if let Ok(spent) = block.spend(delta, max, now) {
        return Judged::Local(spent);
    }
    let Some(bound) = bound else { return Judged::NeedsParent };
    let add = delta.unsigned_abs();
    let mut parent = bound.clone();
    parent.set_max(max);
    let mut block = block;
    if parent.lend(owner, &mut block, add, now).is_some() {
        let spent = block.spend(delta, max, now).expect("a block lent the spend holds it");
        return Judged::Borrowed { bound: parent, block: spent };
    }
    let Some(others) = others else {
        let owners: Vec<_> = parent.owners().filter(|other| *other != owner).collect();
        if owners.is_empty() {
            return past_full(on_full, owner, parent, block, add, BTreeMap::new());
        }
        return Judged::NeedsBlocks(Missing { owners });
    };
    let mut folded = others.clone();
    if let Err(missing) = parent.reclaim(owner, folded.iter_mut().map(|(other, block)| (*other, block))) {
        return Judged::NeedsBlocks(missing);
    }
    if parent.lend(owner, &mut block, add, now).is_some() {
        let spent = block.spend(delta, max, now).expect("a block lent the spend holds it");
        return Judged::Reclaimed { bound: parent, block: spent, others: folded };
    }
    past_full(on_full, owner, parent, block, add, folded)
}

/// A spend that does not fit once every other block was folded back at one cut: refused to a writer cleared for the bound, every
/// other block then holding only what it spent, so all the blocks hold but the asker's own headroom is spent; committed and owed
/// as debt for a writer the bound is above, which is never refused on fit.
/// The debt closes every lease and subsequent credits settle against the parent.
fn past_full(
    on_full: OnFull, owner: u64, mut parent: BoundRow, mut block: BlockRow, add: u64, mut others: BTreeMap<u64, BlockRow>,
) -> Judged {
    match on_full {
        OnFull::Refuse => refusal(&parent, &block, add).map_or(Judged::Unrepresentable, Judged::Refused),
        OnFull::Owe => {
            if parent.overdraw(owner, &mut block, add).is_none() {
                return Judged::Unrepresentable;
            }
            parent.mode = Mode::Exact;
            block.lapse(i64::MIN);
            others.values_mut().for_each(|other| other.lapse(i64::MIN));
            Judged::Owed { bound: parent, block, others }
        }
    }
}

fn refusal(parent: &BoundRow, block: &BlockRow, delta: u64) -> Option<Refused> {
    let spent = parent.accounts()?.blocks.checked_sub(block.headroom)?;
    Some(Refused { max: parent.max, spent, delta })
}

/// The parent row's `asked` column: a version byte, then each owner asked, a little-endian `u64`, ascending.
pub fn encode_owners(owners: &BTreeSet<u64>) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(1 + owners.len() * 8);
    bytes.push(BLOCKS_VERSION);
    for owner in owners {
        bytes.extend_from_slice(&owner.to_le_bytes());
    }
    bytes
}

/// The owners `bytes` hold, `None` for a version or length it does not know, or an owner named twice or out of order.
pub fn decode_owners(bytes: &[u8]) -> Option<BTreeSet<u64>> {
    let (&version, body) = bytes.split_first()?;
    if version != BLOCKS_VERSION || body.len() % 8 != 0 {
        return None;
    }
    let mut owners = BTreeSet::new();
    for entry in body.chunks_exact(8) {
        let owner = u64::from_le_bytes(entry.try_into().ok()?);
        if owners.last().is_some_and(|last| *last >= owner) {
            return None;
        }
        owners.insert(owner);
    }
    Some(owners)
}

/// The parent row's `blocks` column: a version byte, then each owner and its outstanding block, both little-endian `u64`.
pub fn encode_blocks(blocks: &BTreeMap<u64, u64>) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(1 + blocks.len() * 16);
    bytes.push(BLOCKS_VERSION);
    for (owner, granted) in blocks {
        bytes.extend_from_slice(&owner.to_le_bytes());
        bytes.extend_from_slice(&granted.to_le_bytes());
    }
    bytes
}

/// The owners' blocks `bytes` hold, `None` for a version or length it does not know, or an owner named twice or out of order.
pub fn decode_blocks(bytes: &[u8]) -> Option<BTreeMap<u64, u64>> {
    let (&version, body) = bytes.split_first()?;
    if version != BLOCKS_VERSION || body.len() % 16 != 0 {
        return None;
    }
    let mut blocks = BTreeMap::new();
    let mut last = None;
    for entry in body.chunks_exact(16) {
        let owner = u64::from_le_bytes(entry[..8].try_into().ok()?);
        let granted = u64::from_le_bytes(entry[8..].try_into().ok()?);
        if last.is_some_and(|last| last >= owner) || granted == 0 {
            return None;
        }
        last = Some(owner);
        blocks.insert(owner, granted);
    }
    Some(blocks)
}

/// The format version of the parent row's `blocks` column.
pub const BLOCKS_VERSION: u8 = 1;

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_000_000;

    fn lent(bound: &mut BoundRow, owner: u64, need: u64) -> BlockRow {
        let mut block = BlockRow::default();
        bound.lend(owner, &mut block, need, NOW).expect("room");
        block
    }

    #[test]
    fn a_zero_maximum_accepts_a_zero_lend_without_registering_a_block() {
        let mut parent = BoundRow::new(0);
        let mut block = BlockRow::default();
        assert_eq!(parent.lend(1, &mut block, 0, NOW), Some(0));
        assert_eq!(parent.lend(1, &mut block, 1, NOW), None);
        assert_eq!(block.granted(), 0);
        assert!(parent.blocks.is_empty());
        assert!(parent.accounts().is_some_and(|accounts| accounts.conserved()));
    }

    #[test]
    fn a_spend_within_the_block_is_local_and_moves_headroom_into_spent() {
        let mut bound = BoundRow::new(100);
        let block = lent(&mut bound, 1, 10);
        assert_eq!(block.headroom, 50, "half of what is free");
        let Judged::Local(after) = judge(1, block, 7, 100, NOW, None, None, OnFull::Refuse) else { panic!("a local spend asks nobody") };
        assert_eq!((after.spent, after.headroom), (7, 43));
        assert_eq!(after.granted(), block.granted(), "a spend moves nothing between owner and parent");
    }

    #[test]
    fn an_exhausted_block_borrows_from_the_parent_in_the_same_commit() {
        let mut bound = BoundRow::new(100);
        let block = lent(&mut bound, 1, 10).spend(50, 100, NOW).expect("within the block");
        assert_eq!((block.spent, block.headroom, bound.free), (50, 0, 50));
        assert!(matches!(judge(1, block, 5, 100, NOW, None, None, OnFull::Refuse), Judged::NeedsParent), "only a block out of room reads the parent");
        let Judged::Borrowed { bound: after, block } = judge(1, block, 5, 100, NOW, Some(&bound), None, OnFull::Refuse) else { panic!("borrowed") };
        assert_eq!((block.spent, block.headroom), (55, 20), "half of the 50 free, of which the spend took 5");
        assert_eq!(after.free, 25);
        assert!(after.accounts().is_some_and(|accounts| accounts.conserved()));
    }

    #[test]
    fn a_refusal_comes_only_after_a_reclaim_of_every_other_block_at_one_cut() {
        let mut bound = BoundRow::new(100);
        let mut a = lent(&mut bound, 1, 10);
        let mut b = lent(&mut bound, 2, 10);
        // A spends its whole block; B spent 5 of its 25.
        a = a.spend(i64::try_from(a.headroom).unwrap(), 100, NOW).unwrap();
        b = b.spend(5, 100, NOW).unwrap();
        let free = bound.free;
        assert!(matches!(judge(1, a, 30, 100, NOW, Some(&bound), None, OnFull::Refuse), Judged::NeedsBlocks(Missing { ref owners }) if *owners == vec![2]),
            "{free} free is short: B's headroom must come back before anyone is refused");
        let others = BTreeMap::from([(2, b)]);
        let Judged::Reclaimed { bound: after, block, others } = judge(1, a, 30, 100, NOW, Some(&bound), Some(&others), OnFull::Refuse) else { panic!("room after the reclaim") };
        assert_eq!(others[&2].headroom, 0);
        assert_eq!(others[&2].spent, 5, "the reclaim never takes what B spent");
        assert_eq!(block.spent, 80);
        assert!(after.accounts().is_some_and(|accounts| accounts.conserved()));
        let Judged::Refused(refused) = judge(1, block, 16, 100, NOW, Some(&after), Some(&others), OnFull::Refuse) else { panic!("exactly full") };
        assert_eq!(refused, Refused { max: 100, spent: 85, delta: 16 }, "refused only when Σ spent + delta exceeds max");
        assert!(matches!(judge(1, block, 15, 100, NOW, Some(&after), Some(&others), OnFull::Refuse), Judged::Borrowed { .. } | Judged::Reclaimed { .. }));
    }

    #[test]
    fn spent_never_expires_and_a_lapsed_lease_returns_headroom_only() {
        let mut bound = BoundRow::new(100);
        let block = lent(&mut bound, 1, 10).spend(20, 100, NOW).unwrap();
        let later = NOW + LEASE_MICROS;
        assert_eq!(block.live_headroom(100, later), 0, "past its lease the owner cannot spend its headroom");
        let mut lapsed = block;
        assert_eq!(bound.fold(1, &mut lapsed), 30, "the fold returns the headroom");
        assert_eq!(lapsed.spent, 20, "what was spent stays spent");
        assert_eq!(bound.granted(1), 20);
        assert!(bound.accounts().is_some_and(|accounts| accounts.conserved()));
    }

    #[test]
    fn a_refund_is_never_refused_and_moves_spent_into_headroom() {
        let mut bound = BoundRow::new(10);
        let block = lent(&mut bound, 1, 10).spend(10, 10, NOW).unwrap();
        let late = NOW + 10 * LEASE_MICROS;
        let refunded = block.spend(-4, 1, late).expect("a refund is never refused, lapsed or lowered");
        assert_eq!((refunded.spent, refunded.headroom), (6, 4));
        assert_eq!(refunded.spend(-100, 1, late).unwrap().spent, 0, "a refund returns no more than was spent");
        assert!(matches!(judge(1, block, -3, 10, late, None, None, OnFull::Refuse), Judged::Local(_)));
    }

    #[test]
    fn lowering_the_maximum_sets_debt_that_folds_pay_back_and_spent_above_it_is_never_refused_retroactively() {
        let mut bound = BoundRow::new(100);
        let block = lent(&mut bound, 1, 10).spend(40, 100, NOW).unwrap();
        bound.set_max(30);
        assert_eq!((bound.free, bound.debt), (0, 0 + 20), "50 was free, 70 cut: 50 from free and 20 owed");
        assert!(bound.accounts().is_some_and(|accounts| accounts.conserved()));
        assert_eq!(block.live_headroom(30, NOW), 0, "headroom lent under 100 is not spendable under 30");
        let Judged::Refused(refused) = judge(1, block, 1, 30, NOW, Some(&bound), Some(&BTreeMap::new()), OnFull::Refuse) else { panic!("over the new max") };
        assert_eq!(refused.spent, 40, "the 40 spent stays: never refused retroactively");
        let refunded = block.spend(-15, 30, NOW).unwrap();
        let mut back = bound.clone();
        let mut folded = refunded;
        back.fold(1, &mut folded);
        assert_eq!((back.debt, back.free, folded.spent), (0, 5, 25), "the fold paid the debt first");
        assert!(back.accounts().is_some_and(|accounts| accounts.conserved()));
    }

    #[test]
    fn one_owner_holds_the_parent_and_the_block_and_every_movement_is_local() {
        let bound = BoundRow::new(8);
        let Judged::Borrowed { bound, block } = judge(0, BlockRow::default(), 8, 8, NOW, Some(&bound), None, OnFull::Refuse) else { panic!("lent") };
        assert_eq!(block.spent, 8);
        assert!(matches!(judge(0, block, 1, 8, NOW, Some(&bound), None, OnFull::Refuse), Judged::Refused(_)), "no other owner: the parent alone decides");
    }

    #[test]
    fn a_merge_folds_the_ended_block_into_the_receiver_and_orphans_nothing() {
        let mut bound = BoundRow::new(100);
        let mut ended = lent(&mut bound, 1, 10).spend(12, 100, NOW).unwrap();
        let mut receiver = lent(&mut bound, 2, 10).spend(3, 100, NOW).unwrap();
        let returned = bound.fold_into(1, &mut ended, 2, &mut receiver);
        assert_eq!(returned, 38);
        assert_eq!((ended.granted(), receiver.spent), (0, 15));
        assert_eq!(bound.granted(1), 0);
        assert_eq!(bound.granted(2), receiver.granted());
        assert!(bound.accounts().is_some_and(|accounts| accounts.conserved()));
    }

    #[test]
    fn the_fit_bit_says_whether_the_bound_is_full_or_only_short_of_this_spend() {
        assert!(Refused { max: 10, spent: 10, delta: 1 }.full(), "no positive spend fits");
        assert!(!Refused { max: 10, spent: 8, delta: 3 }.full(), "a smaller spend would fit");
    }

    #[test]
    fn a_spend_owed_by_a_writer_the_bound_is_above_commits_as_debt_and_a_cleared_spend_is_judged_against_max_plus_debt() {
        let mut bound = BoundRow::new(10);
        let block = lent(&mut bound, 1, 10).spend(8, 10, NOW).unwrap();
        let others = BTreeMap::new();
        assert!(matches!(judge(1, block, 5, 10, NOW, Some(&bound), Some(&others), OnFull::Refuse), Judged::Refused(_)),
            "8 + 5 exceeds 10: a cleared writer is refused");
        let Judged::Owed { bound: owed, block, others: folded } = judge(1, block, 5, 10, NOW, Some(&bound), Some(&others), OnFull::Owe) else {
            panic!("a writer the bound is above is never refused on fit")
        };
        assert!(folded.is_empty());
        assert_eq!((block.spent, block.headroom, owed.free, owed.debt), (13, 0, 0, 3), "the 2 free taken, the 3 past it owed");
        assert!(owed.accounts().is_some_and(|accounts| accounts.conserved()));
        assert_eq!(block.spend(-1, 10, NOW).unwrap().live_headroom(10, NOW), 0, "a refund's headroom is not spent locally while the debt stands");
        let Judged::Refused(refused) = judge(1, block, 1, 10, NOW, Some(&owed), Some(&others), OnFull::Refuse) else {
            panic!("a cleared spend is judged against max + debt")
        };
        assert!(refused.full(), "13 spent of 10: full");
        let refunded = block.spend(-4, 10, NOW).unwrap();
        let mut paid = owed.clone();
        let mut folded = refunded;
        paid.fold(1, &mut folded);
        assert_eq!((paid.debt, paid.free, folded.spent), (0, 1, 9), "the refund paid the debt back first, then freed room");
        assert!(matches!(judge(1, folded, 1, 10, NOW, Some(&paid), Some(&others), OnFull::Refuse), Judged::Borrowed { .. }));
    }

    #[test]
    fn a_debt_comes_only_after_the_reclaim_at_one_cut() {
        let mut bound = BoundRow::new(10);
        let a = lent(&mut bound, 1, 5).spend(5, 10, NOW).unwrap();
        let b = lent(&mut bound, 2, 1);
        assert!(matches!(judge(1, a, 4, 10, NOW, Some(&bound), None, OnFull::Owe), Judged::NeedsBlocks(_)), "no debt before every block is read");
        let others = BTreeMap::from([(2, b)]);
        let Judged::Reclaimed { bound, .. } = judge(1, a, 4, 10, NOW, Some(&bound), Some(&others), OnFull::Owe) else {
            panic!("the reclaim made room: nothing is owed")
        };
        assert_eq!(bound.debt, 0);
    }

    #[test]
    fn a_volatile_borrow_restates_the_block_and_lends_half_of_what_is_free() {
        let bound = BoundRow::new(100);
        let Borrowed::Lent { bound, block, .. } = borrow(1, BlockRow::default(), 0, 10, 100, NOW, &bound, None) else { panic!("lent") };
        assert_eq!((block.spent, block.headroom), (0, 50));
        // The owner admitted 30 in memory, then a publish refunded 10: it states 20 at its next borrow.
        let Borrowed::Lent { bound, block, .. } = borrow(1, block, 20, 40, 100, NOW, &bound, None) else { panic!("lent") };
        assert_eq!(block.spent, 20, "the restatement is what the owner holds");
        assert!(block.headroom >= 40);
        assert!(bound.accounts().is_some_and(|accounts| accounts.conserved()));
    }

    #[test]
    fn a_volatile_reclaim_takes_only_lapsed_headroom_and_asks_a_live_owner() {
        let bound = BoundRow::new(100);
        let Borrowed::Lent { bound, block: a, .. } = borrow(1, BlockRow::default(), 0, 1, 100, NOW, &bound, None) else { panic!() };
        let Borrowed::Lent { bound, block: b, .. } = borrow(2, BlockRow::default(), 0, 1, 100, NOW, &bound, None) else { panic!() };
        let others = BTreeMap::from([(1, a)]);
        let Borrowed::Waiting { bound: asked, .. } = borrow(2, b, b.granted(), 60, 100, NOW, &bound, Some(&others)) else {
            panic!("a live headroom is never reclaimed by another owner: it is asked for")
        };
        assert_eq!(asked.asked, BTreeSet::from([1]));
        let Borrowed::Waiting { bound: given, block: a, .. } = borrow(1, a, 5, 0, 100, NOW, &asked, None) else { panic!("asked: gives back") };
        assert_eq!((a.spent, a.headroom), (5, 0));
        assert!(given.asked.is_empty() && given.accounts().is_some_and(|accounts| accounts.conserved()));
        let others = BTreeMap::from([(1, a)]);
        assert!(matches!(borrow(2, b, b.granted(), 60, 100, NOW, &given, Some(&others)), Borrowed::Lent { .. }));
        let lapsed = BTreeMap::from([(1, BlockRow { spent: 0, headroom: 50, lease_until: NOW, lent_under: 100 })]);
        let mut parent = BoundRow::new(100);
        parent.blocks.insert(1, 50);
        parent.free = 50;
        assert!(matches!(borrow(2, BlockRow::default(), 0, 80, 100, NOW, &parent, Some(&lapsed)), Borrowed::Lent { .. }),
            "a lapsed headroom is folded back at the cut");
    }

    #[test]
    fn a_failed_volatile_reclaim_closes_lending_even_when_the_held_block_has_no_headroom() {
        let mut parent = BoundRow::new(100);
        parent.blocks.insert(1, 60);
        parent.free = 40;
        let others = BTreeMap::from([(1, BlockRow { spent: 60, headroom: 0, lease_until: NOW + LEASE_MICROS, lent_under: 100 })]);
        assert!(matches!(borrow(2, BlockRow::default(), 30, 10, 100, NOW, &parent, Some(&others)), Borrowed::Lent { .. }), "60 + 30 + 10 fits");
        let Borrowed::Waiting { bound, block, others: changed } = borrow(2, BlockRow::default(), 30, 11, 100, NOW, &parent, Some(&others))
            else { panic!("the failed reclaim closes lending") };
        assert_eq!((bound.mode, bound.free, block.headroom), (Mode::Closed, 10, 0));
        assert_eq!(bound.asked, BTreeSet::from([1]));
        assert!(changed.is_empty());
        let Borrowed::Waiting { bound, .. } = borrow(3, BlockRow::default(), 0, 1, 100, NOW, &bound, None)
            else { panic!("the third owner receives no headroom") };
        assert_eq!(bound.free, 10);
        let mut holder = others[&1];
        let mut settled = bound;
        settled.give_back(1, &mut holder, 60);
        assert_eq!(settled.mode, Mode::Closed);
        assert!(settled.asked.is_empty());
        settled.give_back(1, &mut holder, 50);
        assert_eq!((settled.mode, settled.free), (Mode::Lending, 20));
        assert!(settled.accounts().is_some_and(|accounts| accounts.conserved()));
    }

    #[test]
    fn a_failed_volatile_reclaim_retains_even_lapsed_credit_until_the_holder_restates() {
        let mut parent = BoundRow::new(100);
        let holder = lent(&mut parent, 1, 10);
        let others = BTreeMap::from([(1, holder)]);
        let Borrowed::Waiting { bound, .. } = borrow(2, BlockRow::default(), 0, 101, 100, holder.lease_until, &parent, Some(&others))
            else { panic!("the lapsed credit did not suffice") };
        assert_eq!((bound.mode, bound.granted(1), bound.free), (Mode::Closed, 50, 50));
        let Borrowed::Waiting { bound, block, .. } = borrow(1, holder, 40, 0, 100, holder.lease_until, &bound, None)
            else { panic!("the holder restates without a new lease") };
        assert_eq!((bound.mode, bound.free, block.spent, block.headroom), (Mode::Lending, 60, 40, 0));
    }

    #[test]
    fn the_asked_column_round_trips() {
        let owners = BTreeSet::from([1, 9]);
        assert_eq!(decode_owners(&encode_owners(&owners)), Some(owners));
        assert_eq!(decode_owners(&[BLOCKS_VERSION, 0]), None);
    }

    #[test]
    fn exact_spends_take_only_the_charge_and_returns_reopen_after_the_threshold() {
        let mut parent = BoundRow::new(80);
        let block = lent(&mut parent, 1, 69).spend(69, 80, NOW).unwrap();
        let mut blocks = BTreeMap::from([(1, block)]);
        parent.enter_exact(&mut blocks).unwrap();
        let mut block = blocks[&1];
        assert_eq!(parent.lend(1, &mut block, 1, NOW), None);
        let Judged::Borrowed { bound: parent, block } = judge(1, block, 2, 80, NOW, Some(&parent), None, OnFull::Refuse)
            else { panic!("the exact charge fits") };
        assert_eq!((parent.free, block.spent, block.headroom), (9, 71, 0));
        let Judged::Borrowed { bound: parent, block } = judge(1, block, -1, 80, NOW, Some(&parent), None, OnFull::Refuse)
            else { panic!("credit") };
        assert_eq!(parent.mode, Mode::Exact);
        let Judged::Borrowed { bound: parent, block } = judge(1, block, -1, 80, NOW, Some(&parent), None, OnFull::Refuse)
            else { panic!("credit") };
        assert_eq!((parent.mode, parent.free, block.spent, block.headroom), (Mode::Lending, 11, 69, 0));
        assert!(parent.accounts().is_some_and(|accounts| accounts.conserved()));
    }

    #[test]
    fn the_blocks_column_round_trips_and_refuses_what_it_does_not_know() {
        let blocks = BTreeMap::from([(1, 50), (7, 5)]);
        assert_eq!(decode_blocks(&encode_blocks(&blocks)), Some(blocks));
        let mut bytes = encode_blocks(&BTreeMap::new());
        bytes[0] = BLOCKS_VERSION + 1;
        assert_eq!(decode_blocks(&bytes), None);
        assert_eq!(decode_blocks(&[BLOCKS_VERSION, 0]), None);
    }
}
