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
//! The rows and every movement of one block are in [`super::account`], under contract. This file has what goes over all owners.
//!
//! Time is the commit's history time in microseconds, which every replay of the commit judges at again: a lease decision is a
//! pure function of the rows and the commit.

#[path = "ledger_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ledger_step;

use std::collections::{BTreeMap, BTreeSet};

use ledger_step::FirstMove;
use rtdb_value::byte_reader::Reader;

pub use super::account::{Accounts, BlockRow, BoundRow, LEASE_MICROS, Mode, Refused, Short};
use super::{account::{Loan, Settled, refusal}, pool};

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
    /// Whether the account may be deleted, where `blocks` are the blocks that were read and `leased` says that a lease still
    /// counts on their headroom. An absent account gives every later answer that this one would give.
    pub fn emptied(&self, blocks: &BTreeMap<u64, BlockRow>, leased: bool) -> bool {
        let headroom = blocks.values().try_fold(0u64, |held, block| ledger_step::summed(held, block.headroom));
        let (Some(headroom), Some(accounts)) = (headroom, self.accounts()) else { return false };
        pool::emptied(self.max, accounts.blocks, headroom, self.free, self.debt, !self.credits.is_empty(), leased)
    }

    /// The owners holding a block, every one of which a reclaim reads.
    pub fn owners(&self) -> impl Iterator<Item = u64> + '_ { self.blocks.keys().copied() }

    /// The reclaim at one cut: every other owner's headroom folded back, expired or not. `others` must be every owner the parent
    /// lists but `owner`; an owner missing from it leaves the reclaim incomplete ([`Missing`]), and nothing is refused on it.
    pub fn reclaim<'b>(
        &mut self, owner: u64, others: impl IntoIterator<Item = (u64, &'b mut BlockRow)>,
    ) -> Result<u64, Missing> {
        let mut seen = std::collections::BTreeSet::new();
        let mut back = 0u64;
        for (other, block) in others {
            if !ledger_step::folds_back(owner, other) { continue; }
            seen.insert(other);
            back = ledger_step::reclaimed(back, self.fold(other, block));
        }
        let missing: Vec<u64> = self.owners().filter(|other| ledger_step::is_missing(owner, *other, seen.contains(other))).collect();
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
    let exact = bound.is_some_and(|bound| bound.mode == Mode::Exact);
    match ledger_step::first_move(bound, exact, block.credits_the_parent(delta)) {
        FirstMove::Settle(bound) => judge_exact(owner, block, delta, max, bound, on_full),
        FirstMove::AskParent => Judged::NeedsParent,
        FirstMove::Spend(bound) => judge_lending(owner, block, delta, max, now, bound, others, on_full),
    }
}

/// A spend or a credit on an exact bound, which its parent settles alone.
fn judge_exact(owner: u64, block: BlockRow, delta: i64, max: u64, bound: &BoundRow, on_full: OnFull) -> Judged {
    let mut parent = bound.clone();
    parent.set_max(max);
    match parent.settle_exact(owner, block, delta, on_full == OnFull::Refuse) {
        Settled::Spent(block) => Judged::Borrowed { bound: parent, block },
        Settled::Refused(refused) => Judged::Refused(refused),
        Settled::Unrepresentable => Judged::Unrepresentable,
    }
}

/// A spend on a lending bound: from the block while it has room, and then from what the parent has free.
#[allow(clippy::too_many_arguments)]
fn judge_lending(
    owner: u64, block: BlockRow, delta: i64, max: u64, now: i64, bound: Option<&BoundRow>, others: Option<&BTreeMap<u64, BlockRow>>,
    on_full: OnFull,
) -> Judged {
    if let Ok(spent) = block.spend(delta, max, now) {
        return Judged::Local(spent);
    }
    let Some(bound) = bound else { return Judged::NeedsParent };
    let mut parent = bound.clone();
    parent.set_max(max);
    let mut block = block;
    match parent.borrow(owner, &mut block, delta, now) {
        Loan::Spent(block) => Judged::Borrowed { bound: parent, block },
        Loan::NoEnd => Judged::Unrepresentable,
        Loan::Full => judge_reclaimed(owner, parent, block, delta, now, others, on_full),
    }
}

/// A spend that what the parent has free does not cover: judged once more after every other block was folded back at one cut.
fn judge_reclaimed(
    owner: u64, mut parent: BoundRow, mut block: BlockRow, delta: i64, now: i64, others: Option<&BTreeMap<u64, BlockRow>>,
    on_full: OnFull,
) -> Judged {
    let add = delta.unsigned_abs();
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
    match parent.borrow(owner, &mut block, delta, now) {
        Loan::Spent(block) => Judged::Reclaimed { bound: parent, block, others: folded },
        Loan::NoEnd => Judged::Unrepresentable,
        Loan::Full => past_full(on_full, owner, parent, block, add, folded),
    }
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
            if !parent.owe(owner, &mut block, add) { return Judged::Unrepresentable; }
            others.values_mut().for_each(|other| other.lapse(i64::MIN));
            Judged::Owed { bound: parent, block, others }
        }
    }
}

/// The parent row's `blocks` column: a version byte, then each owner and its outstanding block, both little-endian `u64`.
pub fn encode_blocks(blocks: &BTreeMap<u64, u64>) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(ledger_step::column_bytes(blocks.len()));
    bytes.push(BLOCKS_VERSION);
    for (owner, granted) in blocks {
        bytes.extend_from_slice(&owner.to_le_bytes());
        bytes.extend_from_slice(&granted.to_le_bytes());
    }
    bytes
}

/// The owners' blocks `bytes` hold, `None` for a version or length it does not know, or an owner named twice or out of order.
pub fn decode_blocks(bytes: &[u8]) -> Option<BTreeMap<u64, u64>> {
    let mut reader = Reader::new(bytes);
    if reader.u8().ok()? != BLOCKS_VERSION { return None; }
    let mut blocks = BTreeMap::new();
    let mut last = None;
    while reader.peek().is_some() {
        let (owner, granted) = next_block(&mut reader)?;
        if !ledger_step::lists_next(last, owner, granted) { return None; }
        last = Some(owner);
        blocks.insert(owner, granted);
    }
    Some(blocks)
}

/// The next owner and its outstanding block.
fn next_block(reader: &mut Reader<'_>) -> Option<(u64, u64)> {
    let owner = reader.u64_le().ok()?;
    Some((owner, reader.u64_le().ok()?))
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
