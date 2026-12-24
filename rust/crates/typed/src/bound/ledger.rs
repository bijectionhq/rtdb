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

use std::collections::{BTreeMap, BTreeSet};

use super::pool;

/// How long a lent headroom may be spent past the commit that lent it, in history-time microseconds.
pub const LEASE_MICROS: i64 = 30_000_000;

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
            let (spent, headroom) = pool::refunded(self.spent, self.headroom, delta.unsigned_abs());
            return Ok(Self { spent, headroom, ..*self });
        }
        match pool::charged(self.spent, self.headroom, self.live_headroom(max, now), delta.unsigned_abs()) {
            Ok((spent, headroom)) => Ok(Self { spent, headroom, ..*self }),
            Err(missing) => Err(Short { missing }),
        }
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
}

/// The parent of a bound, as its row holds it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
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
        pool::conserved(self.max, self.blocks, self.free, self.debt)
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
        let blocks = super::exposure::granted(&self.blocks)?;
        Some(Accounts { max: self.max, blocks, free: self.free, debt: self.debt })
    }

    /// Whether the account may be deleted, where `blocks` are the blocks that were read and `leased` says that a lease still
    /// counts on their headroom. An absent account gives every later answer that this one would give.
    pub fn emptied(&self, blocks: &BTreeMap<u64, BlockRow>, leased: bool) -> bool {
        let headroom = blocks.values().try_fold(0u64, |held, block| held.checked_add(block.headroom));
        let (Some(headroom), Some(accounts)) = (headroom, self.accounts()) else { return false };
        pool::emptied(self.max, accounts.blocks, headroom, self.free, self.debt, !self.credits.is_empty(), leased)
    }

    /// The signed row sum is gross spent less unapplied credits.
    pub fn exposure(&self, spent: u64) -> Option<i128> {
        super::exposure::net(spent, &self.credits)
    }

    /// What `owner`'s block holds in the parent's account.
    pub fn granted(&self, owner: u64) -> u64 { self.blocks.get(&owner).copied().unwrap_or(0) }

    /// Whether `block` of `owner` has a row under this parent. `None` where the two contradict each other.
    pub fn stores(&self, owner: u64, block: &BlockRow) -> Option<bool> {
        pool::stored(block.spent, block.headroom, self.granted(owner))
    }

    /// The owners holding a block, every one of which a reclaim reads.
    pub fn owners(&self) -> impl Iterator<Item = u64> + '_ { self.blocks.keys().copied() }

    /// Sets the bound to `max` (a redefine). Raising it pays the debt first and frees the rest. Lowering it takes what it can from
    /// `free` and records the remainder as debt, which every later fold pays back before it frees anything.
    pub fn set_max(&mut self, max: u64) {
        (self.free, self.debt) = pool::resized(self.max, self.free, self.debt, max);
        self.max = max;
    }

    /// An amount back in the parent: it pays the debt first, then is free.
    pub(super) fn returned(&mut self, amount: u64) {
        (self.free, self.debt) = pool::returned(self.free, self.debt, amount);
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
        let amount = pool::lent(parent.free, need)?;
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

    fn reopen_after_credit(&mut self) {
        if self.debt == 0 && self.free > self.max / 8 {
            self.mode = Mode::Lending;
        }
    }

    /// Commits `owner`'s spend of `add` that the reclaim at one cut could not make room for ([`OnFull::Owe`]): its own headroom
    /// folded back first, then the spend taken from what is free and the remainder owed as debt, all of it spent at the block.
    /// Conserved: the block grows by `add`, and `free` falls and `debt` rises by `add` between them. Returns what is owed.
    pub fn overdraw(&mut self, owner: u64, block: &mut BlockRow, add: u64) -> Option<u64> {
        let mut candidate = self.clone();
        let mut after = *block;
        candidate.fold(owner, &mut after);
        let before = candidate.debt;
        (candidate.free, candidate.debt) = pool::taken(candidate.free, before, add)?;
        let owed = candidate.debt - before;
        let granted = candidate.granted(owner).checked_add(add)?;
        candidate.blocks.insert(owner, granted);
        after.spent = after.spent.checked_add(add)?;
        if !candidate.accounts()?.conserved() { return None; }
        *self = candidate;
        *block = after;
        Some(owed)
    }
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
        let Ok(spent) = block.spend(delta, max, now) else { return Judged::Unrepresentable };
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
        let Ok(spent) = block.spend(delta, max, now) else { return Judged::Unrepresentable };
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
        let (owner, granted) = entry.split_first_chunk::<8>()?;
        let owner = u64::from_le_bytes(*owner);
        let granted = u64::from_le_bytes(granted.try_into().ok()?);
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
    fn a_lease_with_no_representable_exclusive_end_cannot_settle_a_spend() {
        let parent = BoundRow::new(1);
        assert!(matches!(judge(0, BlockRow::default(), 1, 1, i64::MAX, Some(&parent), None, OnFull::Refuse),
            Judged::Unrepresentable));
        assert_eq!(parent, BoundRow::new(1));
    }

    #[test]
    fn a_block_has_a_row_exactly_while_its_parent_lists_it() {
        let mut parent = BoundRow::new(10);
        assert_eq!(parent.stores(1, &BlockRow::default()), Some(false));
        let mut block = lent(&mut parent, 1, 4);
        assert_eq!(parent.stores(1, &block), Some(true));
        assert_eq!(parent.stores(2, &block), None, "the parent lists nothing for this owner");
        assert_eq!(parent.stores(1, &BlockRow::default()), None, "the parent still lists the block");
        parent.fold(1, &mut block);
        assert_eq!(parent.stores(1, &block), Some(false));
        let full = BlockRow { spent: u64::MAX, headroom: 1, ..BlockRow::default() };
        assert_eq!(parent.stores(1, &full), None);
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
