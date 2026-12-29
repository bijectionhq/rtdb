//! The account of an escrowed bound: its parent, one owner's block, and every movement between the two.
//!
//! [`BoundRow::sound`] is the conservation law of [`super::ledger`]. A movement of a sound account leaves it sound, wherever the
//! block that moves holds no more than the parent lists for its owner ([`BoundRow::stores`] finds a block that does not). A row
//! that is read back is sound, since `read_parent` refuses any other.
//!
//! `verification/verus/bound_account` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use rtdb_storage_encoding::tally;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::tally::{a_key_leaves, any_listing_totals, held, nothing_totals_nothing, numbers_are_orderly, total};
#[cfg(verus_keep_ghost)]
use vstd::{pervasive::obeys_clone_eq, prelude::*, std_specs::btree::*};

use super::{exposure, pool};

/// How long a lent headroom may be spent past the commit that lent it, in history-time microseconds.
pub const LEASE_MICROS: i64 = 30_000_000;

/// An owner's block of a bound, as its row holds it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Short {
    pub missing: u64,
}

/// How a bound admits charges.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Mode {
    /// Blocks may hold leased headroom.
    Lending,
    /// All blocks hold spent amounts only. The parent orders every charge and credit.
    Exact,
}

/// The parent of a bound, as its row holds it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct BoundRow {
    pub mode: Mode,
    pub max: u64,
    /// What the parent can lend now.
    pub free: u64,
    /// What the blocks hold above the maximum (a lowering, or a spend owed by a writer the bound is above), until folds pay it back.
    pub debt: u64,
    /// Each owner's outstanding block, `spent + headroom` as the last movement left it.
    pub blocks: BTreeMap<u64, u64>,
    /// Negative stock beyond a full refund, by owner. No lease can spend it twice.
    pub credits: BTreeMap<u64, u64>,
}

/// What a parent holds at one cut. The identity is the conservation law of an escrowed bound.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Accounts {
    pub max: u64,
    /// Every owner's block, spent or not.
    pub blocks: u64,
    pub free: u64,
    pub debt: u64,
}

/// The proof of a refusal: every block was folded back at one cut, and the spend does not fit what is free.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Refused {
    pub max: u64,
    /// What every owner has spent, after the reclaim: all of what the blocks hold.
    pub spent: u64,
    /// What the refused spend asked for.
    pub delta: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl BlockRow {
    /// The headroom that a spend may use: none past the lease, and none that was lent under a higher maximum.
    pub open spec fn live(self, max: u64, now: i64) -> u64 {
        if now < self.lease_until && self.lent_under <= max { self.headroom } else { 0 }
    }
}

impl BoundRow {
    /// Both lists were built under the order of their keys.
    pub open spec fn stands(self) -> bool { tally::stands(&self.blocks) && tally::stands(&self.credits) }

    /// What the parent lists for `owner`.
    pub open spec fn lists(self, owner: u64) -> int { held(self.blocks@, owner) }

    /// What the parent lists for all owners.
    pub open spec fn listed(self) -> int { total(self.blocks@) }

    /// What the blocks hold and what is free are the maximum and the debt, and nothing is free while something is owed.
    pub open spec fn sound(self) -> bool {
        &&& self.stands()
        &&& self.listed() <= u64::MAX
        &&& pool::holds(self.max - self.listed(), self.free, self.debt)
    }

    /// Nothing but the blocks, the free amount and the debt differs.
    pub open spec fn keeps(self, before: Self) -> bool {
        self.mode == before.mode && self.max == before.max && self.credits@ == before.credits@
    }
}

/// The sums of `exposure` are totals of the map.
proof fn a_sum_is_the_total(map: Map<u64, u64>, amount: int)
    requires exposure::totals(map, amount),
    ensures amount == total(map),
{
    let keys = choose|keys: Seq<u64>| #[trigger] keys.no_duplicates() && keys.to_set() == map.dom()
        && amount == rtdb_storage_encoding::algebra::fold::sum(keys.map_values(|k: u64| map[k]));
    any_listing_totals(map, keys);
    assert(keys.map_values(|k: u64| map[k]) =~= tally::amounts(map, keys));
}
}

#[allow(clippy::derivable_impls, reason = "The proof needs the balances and lease of an absent block.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for BlockRow {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.spent == 0, out.headroom == 0, out.lease_until == 0, out.lent_under == 0,
    ))]
    fn default() -> Self {
        Self { spent: 0, headroom: 0, lease_until: 0, lent_under: 0 }
    }
}

#[allow(clippy::derivable_impls, reason = "The proof needs the initial admission mode.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Mode {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Lending))]
    fn default() -> Self { Self::Lending }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for BoundRow {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.sound(), out.mode is Lending, out.max == 0, out.free == 0, out.debt == 0,
        out.blocks@ == Map::empty(), out.credits@ == Map::empty(), out.listed() == 0,
    ))]
    fn default() -> Self { Self::new(0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BlockRow {
    /// What the block holds in all, spent or not: the parent's account of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.spent + self.headroom <= u64::MAX ==> out == self.spent + self.headroom))]
    pub const fn granted(&self) -> u64 { self.spent.saturating_add(self.headroom) }

    /// The headroom spendable at `now` under the bound's current `max`: nothing past the lease, nothing lent under a higher maximum.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.live(max, now)))]
    pub const fn live_headroom(&self, max: u64, now: i64) -> u64 {
        if now < self.lease_until && self.lent_under <= max { self.headroom } else { 0 }
    }

    /// Ends the lease at `now`: the headroom the block holds, and any a refund later returns to it, is not spendable until the
    /// parent lends again, which pays the parent's debt back first.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            *final(self) == (BlockRow { lease_until: final(self).lease_until, ..*old(self) }),
            final(self).lease_until <= old(self).lease_until,
            final(self).lease_until <= now,
    ))]
    pub fn lapse(&mut self, now: i64) {
        if now < self.lease_until { self.lease_until = now; }
    }

    /// Whether a credit of this block goes to the parent first. The lease of such a block was ended for good, by a debt or by an
    /// exact settlement, so nothing it gets back may become headroom of its own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out ==> delta < 0 && forall|max: u64, now: i64| #[trigger] self.live(max, now) == 0,
            !out ==> delta >= 0 || self.spent == 0 || self.lease_until > i64::MIN,
    ))]
    pub fn credits_the_parent(&self, delta: i64) -> bool {
        delta < 0 && self.spent != 0 && self.lease_until == i64::MIN
    }

    /// A signed spend of `delta` at `now` under `max`. A positive delta is the block's own bounded add: headroom into spent, asking
    /// nobody; [`Short`] says what the parent must lend first. A negative delta is a refund or a credit and is never refused: it
    /// moves spent back into headroom (no more than was spent), lapsed lease or not.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Ok(after) ==> {
                &&& after.lease_until == self.lease_until && after.lent_under == self.lent_under
                &&& self.spent + self.headroom <= u64::MAX ==> after.spent + after.headroom == self.spent + self.headroom
                &&& delta > 0 ==> delta <= self.live(max, now) && after.headroom == self.headroom - delta
                &&& delta <= 0 ==> after.spent == if self.spent + delta > 0 { self.spent + delta } else { 0 }
            },
            out matches Err(short) ==> delta > 0 && short.missing == delta - self.live(max, now) && short.missing > 0,
    ))]
    pub fn spend(&self, delta: i64, max: u64, now: i64) -> Result<Self, Short> {
        if delta <= 0 {
            let (spent, headroom) = pool::refunded(self.spent, self.headroom, pool::size(delta));
            return Ok(Self { spent, headroom, ..*self });
        }
        match pool::charged(self.spent, self.headroom, self.live_headroom(max, now), pool::size(delta)) {
            Ok((spent, headroom)) => Ok(Self { spent, headroom, ..*self }),
            Err(missing) => Err(Short { missing }),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Accounts {
    /// `Σ(spent + headroom) + free == max + debt`: nothing is orphaned and nothing is counted twice, at every cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out ==> pool::conserves(self.max, self.blocks, self.free, self.debt),
            !out ==> !pool::conserves(self.max, self.blocks, self.free, self.debt) || self.blocks + self.free > u64::MAX,
    ))]
    pub fn conserved(&self) -> bool {
        pool::conserved(self.max, self.blocks, self.free, self.debt)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Refused {
    /// The one fit/full bit (R45): `true` when the bound has no room for any positive
    /// spend, `false` when it has room, only less than this spend asked for.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.max - self.spent <= 0)))]
    pub const fn full(&self) -> bool { self.spent >= self.max }
}

impl Clone for BoundRow {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.keeps(*self), out.free == self.free, out.debt == self.debt, out.blocks@ == self.blocks@,
            self.stands() ==> out.stands(),
    ))]
    fn clone(&self) -> Self {
        let (blocks, credits) = (self.blocks.clone(), self.credits.clone());
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(obeys_clone_eq::<u64>());
            assert(blocks@ =~= self.blocks@);
            assert(credits@ =~= self.credits@);
        }
        Self { mode: self.mode, max: self.max, free: self.free, debt: self.debt, blocks, credits }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BoundRow {
    /// The parent of a bound never lent: all of `max` is free.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.sound(), out.max == max, out.free == max, out.mode is Lending, out.debt == 0,
        out.blocks@ == Map::empty(), out.credits@ == Map::empty(), out.listed() == 0,
    ))]
    pub fn new(max: u64) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { numbers_are_orderly(); nothing_totals_nothing::<u64>(); }
        Self { mode: Mode::Lending, max, free: max, debt: 0, blocks: BTreeMap::new(), credits: BTreeMap::new() }
    }

    /// The parent's account at this cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.stands(),
        ensures
            out matches Some(at) ==> at.max == self.max && at.blocks == self.listed() && at.free == self.free && at.debt == self.debt,
            out is None ==> self.listed() > u64::MAX,
    ))]
    pub fn accounts(&self) -> Option<Accounts> {
        let summed = exposure::granted(&self.blocks);
        #[cfg(verus_keep_ghost)]
        proof! {
            match summed {
                Some(blocks) => a_sum_is_the_total(self.blocks@, blocks as int),
                None => {
                    let past = choose|past: int| #[trigger] exposure::totals(self.blocks@, past) && past > u64::MAX;
                    a_sum_is_the_total(self.blocks@, past);
                }
            }
        }
        let blocks = summed?;
        Some(Accounts { max: self.max, blocks, free: self.free, debt: self.debt })
    }

    /// The signed row sum is gross spent less unapplied credits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.stands(),
        ensures
            out matches Some(net) ==> net == spent - total(self.credits@),
            out is None ==> spent - total(self.credits@) < i128::MIN,
    ))]
    pub fn exposure(&self, spent: u64) -> Option<i128> {
        let net = exposure::net(spent, &self.credits);
        #[cfg(verus_keep_ghost)]
        proof! {
            match net {
                Some(net) => a_sum_is_the_total(self.credits@, spent - net),
                None => {
                    let past = choose|past: int| #[trigger] exposure::totals(self.credits@, past) && spent - past < i128::MIN;
                    a_sum_is_the_total(self.credits@, past);
                }
            }
        }
        net
    }

    /// What `owner`'s block holds in the parent's account.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.stands() ==> out == self.lists(owner)))]
    pub fn granted(&self, owner: u64) -> u64 { tally::held_at(&self.blocks, &owner) }

    /// Whether `block` of `owner` has a row under this parent. `None` where the two contradict each other.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures self.stands() ==> {
            &&& out is None <==> block.spent + block.headroom != self.lists(owner)
            &&& out matches Some(row) ==> row == (self.lists(owner) != 0)
        },
    ))]
    pub fn stores(&self, owner: u64, block: &BlockRow) -> Option<bool> {
        pool::stored(block.spent, block.headroom, self.granted(owner))
    }

    /// Sets the bound to `max` (a redefine). Raising it pays the debt first and frees the rest. Lowering it takes what it can from
    /// `free` and records the remainder as debt, which every later fold pays back before it frees anything.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).mode == old(self).mode, final(self).max == max,
            final(self).blocks == old(self).blocks, final(self).credits == old(self).credits,
            old(self).sound() ==> final(self).sound(),
    ))]
    pub fn set_max(&mut self, max: u64) {
        let (free, debt) = pool::resized(self.max, self.free, self.debt, max);
        #[cfg(verus_keep_ghost)]
        proof! {
            if old(self).sound() {
                a_key_leaves(self.blocks@, 0);
                assert(pool::conserves(self.max, self.listed() as u64, self.free, self.debt));
            }
        }
        self.free = free;
        self.debt = debt;
        self.max = max;
    }

    /// An amount of `owner`'s block back in the parent: it pays the debt first, then is free.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).keeps(*old(self)), final(self).credits == old(self).credits,
            old(self).stands() ==> final(self).stands(),
            old(self).sound() && amount <= old(self).lists(owner) ==> {
                &&& final(self).sound()
                &&& final(self).listed() == old(self).listed() - amount
                &&& final(self).lists(owner) == old(self).lists(owner) - amount
            },
    ))]
    fn take_back(&mut self, owner: u64, amount: u64) {
        tally::take(&mut self.blocks, owner, amount);
        let (free, debt) = pool::returned(self.free, self.debt, amount);
        self.free = free;
        self.debt = debt;
        #[cfg(verus_keep_ghost)]
        proof! { a_key_leaves(old(self).blocks@, owner); }
    }

    /// Folds `owner`'s headroom back (a fold-back at lease end, a reclaim, a handoff): the block keeps what it spent, which never
    /// expires, and the parent takes the rest. Returns what went back.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == old(block).headroom,
            *final(block) == (BlockRow { headroom: 0, ..*old(block) }),
            final(self).keeps(*old(self)),
            old(self).stands() ==> final(self).stands(),
            old(self).sound() && old(block).headroom <= old(self).lists(owner) ==> {
                &&& final(self).sound()
                &&& final(self).listed() == old(self).listed() - out
                &&& final(self).lists(owner) == old(self).lists(owner) - out
            },
    ))]
    pub fn fold(&mut self, owner: u64, block: &mut BlockRow) -> u64 {
        let back = block.headroom;
        block.headroom = 0;
        self.take_back(owner, back);
        back
    }

    /// Lends `owner` at least `need` at `now`: half of what is free, never less than `need`. Its own headroom is folded back first,
    /// so what it holds after is one fresh lease under the current maximum. `None` when what is free after that fold cannot cover
    /// `need`, and then nothing moves.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(), old(block).headroom <= old(self).lists(owner),
        ensures
            out is None ==> *final(self) == *old(self) && *final(block) == *old(block)
                && (old(self).mode is Exact || old(self).max - old(self).listed() + old(block).headroom < need),
            out matches Some(amount) ==> {
                &&& final(self).sound() && final(self).keeps(*old(self)) && old(self).mode is Lending
                &&& need <= amount
                &&& final(self).listed() == old(self).listed() - old(block).headroom + amount
                &&& final(self).lists(owner) == old(self).lists(owner) - old(block).headroom + amount
                &&& final(block).headroom == amount && final(block).spent == old(block).spent
                &&& final(block).lent_under == old(self).max && final(block).lease_until == lease_end(now)
            },
    ))]
    pub fn lend(&mut self, owner: u64, block: &mut BlockRow, need: u64, now: i64) -> Option<u64> {
        if let Mode::Exact = self.mode {
            return None;
        }
        let mut parent = self.clone();
        let mut held = *block;
        parent.fold(owner, &mut held);
        let amount = pool::lent(parent.free, need)?;
        #[cfg(verus_keep_ghost)]
        proof! { a_key_leaves(parent.blocks@, owner); }
        parent.free -= amount;
        tally::give(&mut parent.blocks, owner, amount);
        held.headroom = amount;
        held.lease_until = lease_from(now);
        held.lent_under = parent.max;
        *self = parent;
        *block = held;
        Some(amount)
    }

    /// Credits pay the parent first. Reopen after a credit leaves more than one eighth free.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).max == old(self).max,
            *final(block) == (BlockRow { spent: final(block).spent, ..*old(block) }),
            final(block).spent == if credit < old(block).spent { old(block).spent - credit } else { 0 },
            old(self).sound() && old(block).spent <= old(self).lists(owner) ==> {
                &&& final(self).sound()
                &&& final(self).listed() == old(self).listed() - old(block).spent + final(block).spent
            },
    ))]
    pub(super) fn credit_exact(&mut self, owner: u64, block: &mut BlockRow, credit: u64) {
        let returned = if credit < block.spent { credit } else { block.spent };
        block.spent -= returned;
        self.take_back(owner, returned);
        if returned != 0 {
            self.reopen_after_credit();
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            *final(self) == (BoundRow { mode: final(self).mode, ..*old(self) }),
            final(self).mode == if old(self).debt == 0 && old(self).free > old(self).max / 8 { Mode::Lending } else { old(self).mode },
    ))]
    fn reopen_after_credit(&mut self) {
        if self.debt == 0 && self.free > self.max / 8 {
            self.mode = Mode::Lending;
        }
    }

    /// Commits `owner`'s spend of `add` that the reclaim at one cut could not make room for ([`super::ledger::PastFull::Owe`]): its own
    /// headroom folded back first, then the spend taken from what is free and the remainder owed as debt, all of it spent at the
    /// block. Conserved: the block grows by `add`, and `free` falls and `debt` rises by `add` between them. Returns what is owed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(), old(block).headroom <= old(self).lists(owner),
        ensures
            out is None ==> *final(self) == *old(self) && *final(block) == *old(block),
            out is Some ==> {
                &&& final(self).sound() && final(self).keeps(*old(self))
                &&& final(self).listed() == old(self).listed() - old(block).headroom + add
                &&& final(self).lists(owner) == old(self).lists(owner) - old(block).headroom + add
                &&& *final(block) == (BlockRow { spent: (old(block).spent + add) as u64, headroom: 0, ..*old(block) })
                &&& old(block).spent + add <= u64::MAX
            },
    ))]
    pub fn overdraw(&mut self, owner: u64, block: &mut BlockRow, add: u64) -> Option<u64> {
        let mut candidate = self.clone();
        let mut after = *block;
        candidate.fold(owner, &mut after);
        let before = candidate.debt;
        let (free, debt) = pool::taken(candidate.free, before, add)?;
        candidate.free = free;
        candidate.debt = debt;
        let owed = debt - before;
        candidate.granted(owner).checked_add(add)?;
        tally::give(&mut candidate.blocks, owner, add);
        after.spent = after.spent.checked_add(add)?;
        if !candidate.accounts()?.conserved() { return None; }
        *self = candidate;
        *block = after;
        Some(owed)
    }

    /// Commits a spend of `add` that may not fit, and ends the lending: the parent orders every later charge and credit, and the
    /// block's lease is over at every time. False where the account cannot hold the amount, and then nothing moves.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(), old(block).headroom <= old(self).lists(owner),
        ensures
            !out ==> *final(self) == *old(self) && *final(block) == *old(block),
            out ==> {
                &&& final(self).sound() && final(self).mode is Exact && final(self).max == old(self).max
                &&& final(self).listed() == old(self).listed() - old(block).headroom + add
                &&& final(self).lists(owner) == old(self).lists(owner) - old(block).headroom + add
                &&& final(block).spent == old(block).spent + add && final(block).headroom == 0
                &&& final(block).lease_until == i64::MIN
            },
    ))]
    pub fn owe(&mut self, owner: u64, block: &mut BlockRow, add: u64) -> bool {
        if self.overdraw(owner, block, add).is_none() { return false; }
        self.mode = Mode::Exact;
        block.lapse(i64::MIN);
        true
    }

    /// Lends what a spend of `delta` lacks and spends it in the same commit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(), old(block).spent + old(block).headroom == old(self).lists(owner), delta > 0,
        ensures
            out matches Loan::Spent(after) ==> {
                &&& final(self).sound() && final(self).keeps(*old(self))
                &&& after.spent == old(block).spent + delta
                &&& after.spent + after.headroom == final(self).lists(owner)
            },
            out is Full ==> *final(self) == *old(self) && *final(block) == *old(block)
                && (old(self).mode is Exact || old(self).max - old(self).listed() + old(block).headroom < delta),
            out is NoEnd ==> now == i64::MAX,
    ))]
    pub fn borrow(&mut self, owner: u64, block: &mut BlockRow, delta: i64, now: i64) -> Loan {
        if self.lend(owner, block, pool::size(delta), now).is_none() { return Loan::Full; }
        #[cfg(verus_keep_ghost)]
        proof! { a_key_leaves(self.blocks@, owner); }
        match block.spend(delta, self.max, now) {
            Ok(after) => Loan::Spent(after),
            Err(_) => Loan::NoEnd,
        }
    }

    /// Settles a spend or a credit on an exact bound, whose parent orders every charge.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(), old(self).mode is Exact, block.spent + block.headroom == old(self).lists(owner),
        ensures
            out matches Settled::Spent(after) ==> {
                &&& final(self).sound() && final(self).max == old(self).max
                &&& after.spent == if block.spent + delta > 0 { block.spent + delta } else { 0 }
                &&& refuses && delta > 0 ==> delta <= old(self).free
            },
            out matches Settled::Refused(refused) ==> {
                &&& refuses && refused.max == old(self).max && refused.delta == delta
                &&& block.headroom == 0 ==> refused.spent + refused.delta > refused.max
            },
    ))]
    pub fn settle_exact(&mut self, owner: u64, block: BlockRow, delta: i64, refuses: bool) -> Settled {
        #[cfg(verus_keep_ghost)]
        proof! { a_key_leaves(self.blocks@, owner); }
        let mut block = block;
        let amount = pool::size(delta);
        if delta < 0 {
            self.credit_exact(owner, &mut block, amount);
            return Settled::Spent(block);
        }
        if refuses && amount > self.free {
            return match refusal(self, &block, amount) {
                Some(refused) => Settled::Refused(refused),
                None => Settled::Unrepresentable,
            };
        }
        if self.owe(owner, &mut block, amount) { Settled::Spent(block) } else { Settled::Unrepresentable }
    }
}

/// What a loan for one spend came to.
pub enum Loan {
    /// The parent lent, and the block holds this after the spend.
    Spent(BlockRow),
    /// The parent cannot lend that much. Nothing moved.
    Full,
    /// The lease has no end that a time can name, so nothing can be spent on it.
    NoEnd,
}

/// What a spend on an exact bound came to.
pub enum Settled {
    Spent(BlockRow),
    Refused(Refused),
    Unrepresentable,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn lease_end(now: i64) -> int {
        if now + LEASE_MICROS <= i64::MAX { now + LEASE_MICROS } else { i64::MAX as int }
    }
}

/// The exclusive end of a lease that is lent at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lease_end(now)))]
fn lease_from(now: i64) -> i64 {
    if now <= i64::MAX - LEASE_MICROS { now + LEASE_MICROS } else { i64::MAX }
}

/// What a refusal says of `parent`, once every block but `block` holds only what it spent. None where the two contradict.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires parent.stands(),
    ensures
        out matches Some(refused) ==> refused.max == parent.max && refused.delta == delta
            && refused.spent == parent.listed() - block.headroom,
        out is None ==> parent.listed() > u64::MAX || block.headroom > parent.listed(),
))]
pub fn refusal(parent: &BoundRow, block: &BlockRow, delta: u64) -> Option<Refused> {
    let spent = parent.accounts()?.blocks.checked_sub(block.headroom)?;
    Some(Refused { max: parent.max, spent, delta })
}
