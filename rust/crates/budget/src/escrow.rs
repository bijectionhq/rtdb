//! Escrowed bounds (SHARD-v2 R59): one logical bound held as per-owner leased blocks.
//!
//! The owner's rule: a limit is an absolute threshold, never a static share. A bound is one [`Parent`] whose maximum is the limit
//! (it can be lowered). Each owner holds a [`Block`] of it, leased with an expiry:
//!
//! - **Spend.** A spend is a bounded add on the owner's own block ([`Block::admit`]): no call to anyone, single-owner.
//! - **Refill.** Only when the block runs out does the owner ask the parent ([`Parent::borrow`]), which lends at most half of
//!   what is free, so blocks shrink as the limit nears.
//! - **Refuse.** The parent refuses ([`Reply::Refused`]) only when every holder's unspent balance is back in it: it first tells the
//!   other holders to fold their unspent back ([`Reply::Pending`], [`Lent::revoke`]), and a refusal is possible only once none is
//!   outstanding, so a refusal means the database as a whole reached the bound. The refusal is the sum of what is held, all of it spent.
//! - **Expire.** A block lapses [`LEASE_TTL`] after the owner's last contact, and the parent then holds all of it again: a dead
//!   owner cannot hold the bound, the liveness rule of X9 and the read leases. A reclaim therefore ends within [`LEASE_TTL`].
//! - **Lower.** [`Parent::lower`] reclaims every block the same way.
//! - **Never refused.** A refund or a credit lowers what an owner has used and asks nobody.
//!
//! One owner holds the whole bound ([`Block::sovereign`]) and never calls the parent: N = 1 is the bound itself, unchanged.
//!
//! The parent is passive and takes the clock as an argument, so a test lets a lease lapse without waiting. Conservation is the one
//! invariant: the blocks the parent has lent sum to at most its maximum, except after a lowering, until they fold back.

use std::{collections::BTreeMap, time::{Duration, Instant}};

pub mod bound;
pub mod record;

/// How long a block lives past the last call its owner made on the parent.
pub const LEASE_TTL: Duration = Duration::from_secs(30);

/// How long an owner may spend a block after its last contact: two thirds of [`LEASE_TTL`]. The parent holds the block for the full
/// [`LEASE_TTL`] and re-lends it only after, so the owner stops before the parent can lend its block to another and no byte is
/// admitted twice while clocks differ by up to a third of a lease. A breach of that drift bound is at most a transient over-admission
/// bounded by one lease's block: never a wrong refusal, and no ordering or serializability decision reads any of this.
/// Time is the caller's monotonic `Instant`, never the wall clock.
pub const SPEND_TTL: Duration = Duration::from_secs(20);
const _: () = assert!(LEASE_TTL.as_secs() * 2 == SPEND_TTL.as_secs() * 3);

/// How long a refused-for-now borrower waits before it asks again while the other blocks fold back.
pub const RETRY_AFTER: Duration = Duration::from_millis(25);

/// What a spend lacks: the bytes (or units) it needs above the block's room.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Short {
    pub missing: u64,
}

/// How long an owner may spend its block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Term {
    /// The whole bound, held by the one owner of an unplaced database.
    Forever,
    /// Until this instant, counted from before the owner's ask was sent and lasting [`SPEND_TTL`], so it ends a third of a lease before the parent's.
    Until(Instant),
    /// Lapsed or never lent.
    Lapsed,
}

/// An owner's leased block of a bound: the owner-side half. It records the capacity the owner may spend; how much it has spent
/// is the owner's own account, passed to each call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Block {
    granted: u64,
    term: Term,
    revoked: bool,
    /// The parent counts the block as spent: the owner folded it back, so a spend asks the parent again and a refund is not
    /// the owner's to spend, which keeps the parent's refusal exact.
    folded: bool,
}

impl Block {
    /// The whole bound `limit` held by the only owner: it spends against it and never asks the parent.
    pub const fn sovereign(limit: u64) -> Self { Self { granted: limit, term: Term::Forever, revoked: false, folded: false } }

    /// An owner that holds nothing yet: its first spend borrows.
    pub const fn empty() -> Self { Self { granted: 0, term: Term::Lapsed, revoked: false, folded: false } }

    pub const fn is_sovereign(&self) -> bool { matches!(self.term, Term::Forever) }

    /// What the owner may hold in all as of `now`: the block while its lease lives, nothing once it lapsed.
    pub fn capacity(&self, now: Instant) -> u64 {
        match self.term {
            Term::Forever => self.granted,
            Term::Until(until) if now < until => self.granted,
            Term::Until(_) | Term::Lapsed => 0,
        }
    }

    /// A spend of `add` on top of the `used` the owner holds: single-owner, with no call to the parent. `Short` says how much
    /// more the block must hold for it, which the owner asks the parent for ([`Block::ask`]).
    pub fn admit(&self, used: u64, add: u64, now: Instant) -> Result<(), Short> {
        if self.folded && add > 0 {
            return Err(Short { missing: add });
        }
        let need = used.saturating_add(add);
        let capacity = self.capacity(now);
        if need <= capacity { Ok(()) } else { Err(Short { missing: need - capacity }) }
    }

    /// A signed spend on a total's bounded quantity (SHARD-v2 R59): `delta` is what a write adds to the quantity the owner holds `used`
    /// of, and the answer is the new `used`. A positive delta is [`Block::admit`]; a negative one is a refund or a credit, which is never
    /// refused: it lowers `used` (to nothing at the least), asks nobody, and holds even when the block lapsed or was folded back.
    pub fn spend(&self, used: u64, delta: i64, now: Instant) -> Result<u64, Short> {
        if delta <= 0 {
            return Ok(used.saturating_sub(delta.unsigned_abs()));
        }
        let add = delta.unsigned_abs();
        self.admit(used, add, now).map(|()| used.saturating_add(add))
    }

    /// Whether the parent told the owner to fold its unspent balance back, or the spendable term is in its last half and wants renewing.
    pub fn wants_contact(&self, now: Instant) -> bool {
        self.revoked
            || matches!(self.term, Term::Until(until) if until.saturating_duration_since(now) <= SPEND_TTL / 2)
            || (matches!(self.term, Term::Lapsed) && self.granted > 0)
    }

    /// The owner's ask of the parent, for a spend of `add` on top of the `used` it holds and a refill of up to `want`. The owner
    /// folds its unspent balance back first when it is told to ([`Block::revoked`]) or when it asks in order to be refused: `fold`.
    /// After a fold the block holds what the owner has used and nothing more, so it is that which the ask says it holds, and the
    /// spend needs all of `add` from the parent.
    pub fn ask(&mut self, used: u64, add: u64, want: u64, fold: bool, now: Instant) -> Ask {
        self.lapse(now);
        let folded = fold || self.revoked;
        if folded {
            self.granted = self.granted.min(used);
            self.folded = true;
        }
        let need = used.saturating_add(add).saturating_sub(self.capacity(now));
        Ask { held: self.granted, need, want: want.max(need), folded: folded || self.folded }
    }

    /// A renewal that asks for nothing: what an owner sends when [`Block::wants_contact`], folding its unspent balance back
    /// when the parent told it to.
    pub fn renewal(&mut self, used: u64, now: Instant) -> Ask { self.ask(used, 0, 0, false, now) }

    /// Takes the parent's [`Lent`] answer to an ask sent at `sent`: the block is now exactly what the parent says it holds,
    /// spendable for two thirds of the ttl from `sent` (the owner's clock before the parent's, and a third of a lease short of it).
    pub fn lent(&mut self, lent: &Lent, sent: Instant) {
        self.granted = lent.granted;
        self.term = if lent.granted == 0 { Term::Lapsed } else { Term::Until(sent + lent.ttl * 2 / 3) };
        self.revoked = lent.revoke;
        self.folded = lent.folded;
    }

    /// Whether the parent has told the owner to fold its unspent balance back.
    pub const fn revoked(&self) -> bool { self.revoked }

    /// What the block holds, lapsed or not.
    pub const fn granted(&self) -> u64 { self.granted }

    fn lapse(&mut self, now: Instant) {
        if matches!(self.term, Term::Until(until) if now >= until) {
            self.granted = 0;
            self.term = Term::Lapsed;
            self.revoked = false;
            self.folded = false;
        }
    }
}

/// What an owner sends the parent: its whole account, so a repeat or a lost reply changes nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ask {
    /// What the owner holds, after it folded its unspent balance back when `folded`. The parent never believes more than it lent.
    pub held: u64,
    /// The bytes the owner's spend needs above what it holds; zero for a renewal.
    pub need: u64,
    /// The refill the owner would like, at least `need`.
    pub want: u64,
    /// Whether `held` is what the owner has used and nothing more: its unspent balance is back in the parent.
    pub folded: bool,
}

/// A block the parent lends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lent {
    /// What the owner now holds in all.
    pub granted: u64,
    /// How long the lease lives from the call that was answered.
    pub ttl: Duration,
    /// The parent wants the owner's unspent balance back: it folds it into its next call.
    pub revoke: bool,
    /// The parent counts the block as spent, because the owner folded it back: the owner's next spend asks again.
    pub folded: bool,
}

/// The proof that a bound was reached: every block is back in the parent and the bound has no room for the spend.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refused {
    /// The bound.
    pub max: u64,
    /// What all owners hold, every byte of it spent.
    pub held: u64,
}

/// The parent's answer to a borrow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reply {
    Lent(Lent),
    /// Other blocks are being folded back: ask again after the delay. `fold` is set when the asker's own unspent balance is
    /// among them, so it folds it into the next ask.
    Pending { retry: Duration, fold: bool },
    /// Reached only when no unspent balance is outstanding.
    Refused(Refused),
}

#[derive(Clone, Copy, Debug)]
struct Holding {
    granted: u64,
    until: Instant,
    /// The owner may hold unspent balance the parent has not seen.
    state: State,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// May hold an unspent balance.
    Held,
    /// Told to fold its unspent balance back, and has not.
    Revoked,
    /// Holds what it has used and nothing more.
    Folded,
}

/// What a parent holds at one cut. The identity is the conservation law of an escrowed bound: the blocks held plus the free
/// amount equal the maximum, plus the surplus a lowering has not yet reclaimed. See [`Accounts::conserved`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Accounts {
    pub max: u64,
    /// Every owner's block, spent or not.
    pub blocks: u64,
    /// What the parent can lend now.
    pub free: u64,
    /// What the blocks hold above a lowered maximum, until every owner folds it back.
    pub debt: u64,
}

impl Accounts {
    /// `blocks + free == max + debt`: nothing is orphaned and nothing is counted twice, at every cut.
    pub const fn conserved(&self) -> bool { self.blocks.saturating_add(self.free) == self.max.saturating_add(self.debt) }
}

/// What a handoff's fold moved ([`Parent::fold_into`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Folded {
    /// The unspent balance that went back to the parent.
    pub returned: u64,
    /// The spent amount that moved from the ended owner to the receiver.
    pub moved: u64,
}

/// The parent of a bound: the bound's maximum and the blocks lent to its owners, `K` naming an owner.
#[derive(Debug)]
pub struct Parent<K: Ord + Copy> {
    max: u64,
    holdings: BTreeMap<K, Holding>,
    /// A parent that started afresh lends nothing until every lease the one before it lent has lapsed.
    quiet_until: Instant,
}

impl<K: Ord + Copy> Parent<K> {
    /// A parent of a bound of `max`, started at `now`. It remembers no lease, so it lends only once [`LEASE_TTL`] has passed:
    /// every block a parent before it lent has lapsed by then, and none is held twice.
    pub fn new(max: u64, now: Instant) -> Self { Self { max, holdings: BTreeMap::new(), quiet_until: now + LEASE_TTL } }

    /// A parent known to start with no lease outstanding, such as a new bound that was never lent.
    pub fn fresh(max: u64) -> Self { Self { max, holdings: BTreeMap::new(), quiet_until: Instant::now() } }

    pub const fn max(&self) -> u64 { self.max }

    /// What the owners hold, whatever they have spent of it.
    pub fn held(&self) -> u64 { self.holdings.values().fold(0u64, |held, holding| held.saturating_add(holding.granted)) }

    /// What the parent can lend now.
    pub fn free(&self) -> u64 { self.max.saturating_sub(self.held()) }

    /// What `owner` holds.
    pub fn granted(&self, owner: K) -> u64 { self.holdings.get(&owner).map_or(0, |holding| holding.granted) }

    /// Sets the bound to `max`. Raising it only makes room. Lowering it reclaims: every owner is told to fold its unspent
    /// balance back, and the parent lends nothing above the new maximum.
    pub fn lower(&mut self, max: u64) {
        if max < self.max {
            for holding in self.holdings.values_mut() {
                holding.state = State::Revoked;
            }
        }
        self.max = max;
    }

    /// Whether `owner` told the parent it holds only what it has used (its unspent balance is back), as its last call said.
    pub fn is_folded(&self, owner: K) -> bool { self.holdings.get(&owner).is_some_and(|holding| holding.state == State::Folded) }

    /// What the parent holds as of this cut: the maximum, the blocks, the free amount, and the surplus a lowering has not yet reclaimed.
    pub fn accounts(&self) -> Accounts {
        let blocks = self.held();
        Accounts { max: self.max, blocks, free: self.free(), debt: blocks.saturating_sub(self.max) }
    }

    /// Folds `owner`'s unspent balance back into the parent (SHARD-v2 R59, topology): the block shrinks to what the owner has `used`
    /// and is marked folded, so it is never lent twice. Returns what went back. An owner the parent holds nothing for returns nothing.
    pub fn fold(&mut self, owner: K, used: u64) -> u64 {
        let Some(holding) = self.holdings.get_mut(&owner) else { return 0 };
        let back = holding.granted.saturating_sub(used);
        holding.granted = holding.granted.min(used);
        holding.state = State::Folded;
        back
    }

    /// A topology change that ends `from`'s ownership in favour of `to` (a merge, a retirement, a seat transfer that changes the owning
    /// shard): `from`'s unspent balance goes back to the parent ([`Parent::fold`]) and what it has spent moves to `to`, in the one call
    /// the handoff makes, so no block is ever orphaned and no spent amount is counted twice or dropped. `from` holds nothing after.
    /// The conservation identity of [`Accounts`] holds before and after. What moved keeps the receiver's account from being lent twice
    /// until the receiver's next call states what it holds, when the parent takes that statement ([`Parent::borrow`]) and the receiver
    /// asks for its adopted spend through the ordinary refill: the window can only over-hold, never lend the moved amount to another.
    pub fn fold_into(&mut self, from: K, to: K, used: u64, now: Instant) -> Folded {
        let returned = self.fold(from, used);
        if from == to {
            return Folded { returned, moved: 0 };
        }
        let Some(ended) = self.holdings.remove(&from) else { return Folded { returned, moved: 0 } };
        let moved = ended.granted;
        if moved > 0 {
            let receiver = self.holdings.entry(to).or_insert(Holding { granted: 0, until: now + LEASE_TTL, state: State::Folded });
            receiver.granted = receiver.granted.saturating_add(moved);
            receiver.until = receiver.until.max(now + LEASE_TTL);
        }
        Folded { returned, moved }
    }

    /// Folds every owner's unspent balance back at once: the start of a new incarnation (a fork, a restore, a declared loss) holds only
    /// what was spent at its cut, each owner's block shrunk to `used(owner)`. Returns the total that went back.
    pub fn fold_all(&mut self, used: impl Fn(K) -> u64) -> u64 {
        let owners: Vec<K> = self.holdings.keys().copied().collect();
        owners.into_iter().fold(0u64, |back, owner| back.saturating_add(self.fold(owner, used(owner))))
    }

    /// Folds back every block whose lease lapsed as of `now`, the whole of it: its owner stopped spending at its own, earlier, end.
    pub fn expire(&mut self, now: Instant) { self.holdings.retain(|_, holding| holding.until > now); }

    /// An owner's call: it renews its lease, reconciles what it holds, and borrows `ask.need` more when that is above zero.
    pub fn borrow(&mut self, owner: K, ask: Ask, now: Instant) -> Reply {
        self.expire(now);
        if let Some(holding) = self.holdings.get_mut(&owner) {
            holding.granted = holding.granted.min(ask.held);
            holding.until = now + LEASE_TTL;
            if ask.folded {
                holding.state = State::Folded;
            }
        }
        if ask.need == 0 {
            return Reply::Lent(self.lent(owner, now));
        }
        if now < self.quiet_until {
            return Reply::Pending { retry: RETRY_AFTER.max(self.quiet_until - now), fold: false };
        }
        if self.free() >= ask.need {
            return Reply::Lent(self.lend(owner, ask, now));
        }
        // The bound has no room for the spend: every other unspent balance comes back before anyone is refused.
        for (&other, holding) in &mut self.holdings {
            if other != owner && holding.state == State::Held {
                holding.state = State::Revoked;
            }
        }
        let asker_folded = self.holdings.get(&owner).is_none_or(|holding| holding.state == State::Folded);
        let outstanding = self.holdings.iter().any(|(&other, holding)| other != owner && holding.state == State::Revoked);
        if outstanding || !asker_folded {
            return Reply::Pending { retry: RETRY_AFTER, fold: !asker_folded };
        }
        if self.free() >= ask.need {
            return Reply::Lent(self.lend(owner, ask, now));
        }
        Reply::Refused(Refused { max: self.max, held: self.held() })
    }

    fn lend(&mut self, owner: K, ask: Ask, now: Instant) -> Lent {
        let free = self.free();
        // Half of what is free, so a block shrinks as the bound nears; never less than the spend needs.
        let amount = ask.need.max(ask.want.min(free / 2)).min(free);
        let holding = self.holdings.entry(owner).or_insert(Holding { granted: 0, until: now + LEASE_TTL, state: State::Held });
        holding.granted = holding.granted.saturating_add(amount);
        holding.until = now + LEASE_TTL;
        holding.state = State::Held;
        self.lent(owner, now)
    }

    fn lent(&self, owner: K, _now: Instant) -> Lent {
        let (granted, revoke, folded) = self.holdings.get(&owner)
            .map_or((0, false, false), |holding| (holding.granted, holding.state == State::Revoked, holding.state == State::Folded));
        Lent { granted, ttl: LEASE_TTL, revoke, folded }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: Duration = Duration::from_secs(1);

    /// A parent that already lends, and the start instant.
    fn parent(max: u64) -> (Parent<u32>, Instant) { (Parent::fresh(max), Instant::now()) }

    /// One owner's whole exchange: ask for `add` on top of `used`, folding when told. A test drives the retry loop itself.
    fn ask(block: &mut Block, parent: &mut Parent<u32>, owner: u32, used: u64, add: u64, fold: bool, now: Instant) -> Reply {
        let ask = block.ask(used, add, parent.max(), fold, now);
        let reply = parent.borrow(owner, ask, now);
        if let Reply::Lent(lent) = &reply {
            block.lent(lent, now);
        }
        reply
    }

    #[test]
    fn a_spend_within_the_block_asks_nobody() {
        let now = Instant::now();
        let block = Block::sovereign(100);
        assert_eq!(block.admit(40, 60, now), Ok(()));
        assert_eq!(block.admit(40, 61, now), Err(Short { missing: 1 }));
        assert!(block.is_sovereign(), "one owner holds the whole bound and never calls the parent");
    }

    #[test]
    fn an_exhausted_block_borrows_from_the_parent() {
        let (mut parent, now) = parent(100);
        let mut block = Block::empty();
        assert_eq!(block.admit(0, 10, now), Err(Short { missing: 10 }), "nothing is held before the first borrow");
        let Reply::Lent(lent) = ask(&mut block, &mut parent, 1, 0, 10, false, now) else { panic!("the first borrow is lent") };
        assert_eq!(lent.granted, 50, "half of what is free, so blocks shrink toward the limit");
        assert_eq!(block.admit(0, 50, now), Ok(()));
        assert_eq!(block.admit(0, 51, now), Err(Short { missing: 1 }));
        assert_eq!(parent.free(), 50);
    }

    #[test]
    fn blocks_shrink_as_the_bound_nears() {
        let (mut parent, now) = parent(64);
        let mut sizes = Vec::new();
        for owner in 1..=4u32 {
            let mut block = Block::empty();
            let Reply::Lent(lent) = ask(&mut block, &mut parent, owner, 0, 1, false, now) else { panic!("lent") };
            sizes.push(lent.granted);
        }
        assert_eq!(sizes, vec![32, 16, 8, 4]);
        assert!(parent.held() <= parent.max(), "the lent blocks never exceed the bound");
    }

    #[test]
    fn a_refusal_comes_only_after_every_block_is_back() {
        let (mut parent, now) = parent(100);
        let (mut a, mut b) = (Block::empty(), Block::empty());
        assert!(matches!(ask(&mut a, &mut parent, 1, 0, 10, false, now), Reply::Lent(Lent { granted: 50, .. })));
        assert!(matches!(ask(&mut b, &mut parent, 2, 0, 10, false, now), Reply::Lent(Lent { granted: 25, .. })));
        // A holds 50 and has used 5; B holds 25 and has used 25. B asks for 40 more: free is 25.
        let first = ask(&mut b, &mut parent, 2, 25, 40, false, now);
        assert_eq!(first, Reply::Pending { retry: RETRY_AFTER, fold: true }, "A's 45 unspent are not back yet, so nothing is refused");
        // B folds (its balance is all used), A is still outstanding.
        assert!(matches!(ask(&mut b, &mut parent, 2, 25, 40, true, now), Reply::Pending { fold: false, .. }));
        // A learns it is revoked at its next contact and folds: 45 return.
        let renewal = a.renewal(5, now);
        let reply = parent.borrow(1, renewal, now);
        let Reply::Lent(lent) = reply else { panic!("a renewal is lent") };
        assert!(lent.revoke, "the parent tells A to fold");
        a.lent(&lent, now);
        let folded = a.ask(5, 0, 0, true, now);
        assert_eq!(folded.held, 5);
        parent.borrow(1, folded, now);
        // Now the whole database holds 5 + 25 = 30; B's 40 fits, so it is lent, not refused.
        assert!(matches!(ask(&mut b, &mut parent, 2, 25, 40, true, now), Reply::Lent(Lent { granted: 65, .. })));
        // A spend beyond the bound is refused, with the sum of what is held as proof.
        let refused = ask(&mut b, &mut parent, 2, 65, 100, true, now);
        assert_eq!(refused, Reply::Refused(Refused { max: 100, held: 70 }));
    }

    #[test]
    fn an_owner_that_never_answers_cannot_hold_the_bound() {
        let (mut parent, now) = parent(100);
        let (mut a, mut b) = (Block::empty(), Block::empty());
        ask(&mut a, &mut parent, 1, 0, 90, false, now);
        // A holds 50 of 100 and never calls again; B needs 60.
        assert!(matches!(ask(&mut b, &mut parent, 2, 0, 10, false, now), Reply::Lent(_)));
        let pending = ask(&mut b, &mut parent, 2, 0, 60, false, now);
        assert!(matches!(pending, Reply::Pending { .. }));
        let later = now + LEASE_TTL + SEC;
        let after = ask(&mut b, &mut parent, 2, 0, 60, false, later);
        assert!(matches!(after, Reply::Lent(Lent { granted, .. }) if granted >= 60), "A's lease lapsed and its whole block is the parent's again");
        assert_eq!(parent.granted(1), 0);
    }

    #[test]
    fn an_expired_lease_folds_back_and_its_owner_stops_spending() {
        let (mut parent, now) = parent(100);
        let mut block = Block::empty();
        ask(&mut block, &mut parent, 1, 0, 10, false, now);
        assert_eq!(block.admit(0, 10, now), Ok(()));
        let lapsed = now + LEASE_TTL;
        assert_eq!(block.capacity(lapsed), 0, "the owner stops at its own end, which is no later than the parent's");
        parent.expire(lapsed + SEC);
        assert_eq!(parent.free(), 100);
    }

    #[test]
    fn an_owner_stops_at_two_thirds_of_the_lease_and_the_parent_re_lends_only_after_the_full_ttl() {
        let (mut parent, now) = parent(100);
        let (mut a, mut b) = (Block::empty(), Block::empty());
        ask(&mut a, &mut parent, 1, 0, 10, false, now);
        assert_eq!(a.admit(0, 10, now + SPEND_TTL - SEC), Ok(()));
        assert_eq!(a.capacity(now + SPEND_TTL), 0, "the owner stops spending at two thirds of the lease unless it renewed");
        assert!(a.wants_contact(now + SPEND_TTL - SEC), "it renews before it stops");
        let mid = now + SPEND_TTL + SEC;
        assert!(matches!(ask(&mut b, &mut parent, 2, 0, 60, false, mid), Reply::Pending { .. }), "A's block is not lent before the full ttl");
        assert_eq!(parent.granted(1), 50, "the parent still holds A's block");
        let after = now + LEASE_TTL + SEC;
        assert!(matches!(ask(&mut b, &mut parent, 2, 0, 60, false, after), Reply::Lent(_)), "it is re-lent only after the full ttl");
    }

    #[test]
    fn lowering_the_limit_reclaims_every_block() {
        let (mut parent, now) = parent(100);
        let mut a = Block::empty();
        ask(&mut a, &mut parent, 1, 0, 10, false, now);
        assert_eq!(parent.granted(1), 50);
        parent.lower(30);
        assert_eq!(parent.max(), 30);
        let renewal = a.renewal(10, now);
        let Reply::Lent(lent) = parent.borrow(1, renewal, now) else { panic!("renewals are lent") };
        assert!(lent.revoke, "the owner is told to fold what it has not used");
        a.lent(&lent, now);
        let folded = a.ask(10, 0, 0, false, now);
        assert_eq!(folded.held, 10, "folded to what it has used");
        parent.borrow(1, folded, now);
        assert_eq!(parent.held(), 10);
        assert_eq!(parent.free(), 20, "the lowered bound has room again only for what is above what was used");
        let mut b = Block::empty();
        assert!(matches!(ask(&mut b, &mut parent, 2, 0, 25, false, now), Reply::Refused(Refused { max: 30, held: 10 })));
    }

    #[test]
    fn a_refund_never_refuses() {
        let now = Instant::now();
        let block = Block::sovereign(100);
        assert_eq!(block.admit(100, 0, now), Ok(()), "holding the whole bound is no refusal");
        assert_eq!(block.admit(0, 0, now), Ok(()), "a refund is a spend of nothing below what is used: it asks nobody");
    }

    #[test]
    fn a_parent_that_started_afresh_lends_only_after_every_old_lease_lapsed() {
        let now = Instant::now();
        let mut parent: Parent<u32> = Parent::new(100, now);
        let mut block = Block::empty();
        let reply = ask(&mut block, &mut parent, 1, 0, 10, false, now);
        assert!(matches!(reply, Reply::Pending { .. }));
        let later = now + LEASE_TTL + SEC;
        assert!(matches!(ask(&mut block, &mut parent, 1, 0, 10, false, later), Reply::Lent(_)));
    }

    #[test]
    fn one_owner_that_holds_the_whole_bound_is_unchanged() {
        let (mut parent, now) = parent(100);
        let mut block = Block::empty();
        // A sole borrower is never refused below the bound, whatever it asks.
        assert!(matches!(ask(&mut block, &mut parent, 1, 0, 100, false, now), Reply::Lent(Lent { granted: 100, .. })));
        assert_eq!(block.admit(0, 100, now), Ok(()));
        assert!(matches!(ask(&mut block, &mut parent, 1, 100, 1, true, now), Reply::Refused(Refused { max: 100, held: 100 })));
    }

    // Fixtures below are guesses (unrun): a bound of 100, owners 1 and 2.

    #[test]
    fn a_signed_spend_is_local_and_a_refund_is_never_refused() {
        let now = Instant::now();
        let sovereign = Block::sovereign(100);
        assert_eq!(sovereign.spend(0, 60, now), Ok(60), "at one owner every spend is a local add");
        assert_eq!(sovereign.spend(60, 41, now), Err(Short { missing: 1 }));
        assert_eq!(sovereign.spend(60, -10, now), Ok(50), "a credit lowers the quantity");
        assert_eq!(sovereign.spend(5, -10, now), Ok(0), "a refund below nothing stops at nothing");
        let lapsed = Block::empty();
        assert_eq!(lapsed.spend(40, -40, now), Ok(0), "a refund is accepted by a block that holds nothing");
        assert_eq!(lapsed.spend(0, 1, now), Err(Short { missing: 1 }), "a spend there borrows");
        let (mut parent, now) = parent(100);
        let mut block = Block::empty();
        ask(&mut block, &mut parent, 1, 0, 10, false, now);
        ask(&mut block, &mut parent, 1, 10, 0, true, now);
        assert_eq!(block.spend(10, -10, now), Ok(0), "a folded block still takes a refund");
    }

    #[test]
    fn a_lowered_maximum_reclaims_and_refuses_only_at_the_new_limit() {
        let (mut parent, now) = parent(100);
        let (mut a, mut b) = (Block::empty(), Block::empty());
        ask(&mut a, &mut parent, 1, 0, 30, false, now);
        parent.lower(40);
        // A learns of the reclaim at its next call and folds to the 30 it spent.
        let reply = ask(&mut a, &mut parent, 1, 30, 0, false, now);
        assert!(matches!(reply, Reply::Lent(Lent { revoke: true, .. })));
        ask(&mut a, &mut parent, 1, 30, 0, true, now);
        assert!(parent.accounts().conserved());
        assert!(matches!(ask(&mut b, &mut parent, 2, 0, 20, true, now), Reply::Refused(Refused { max: 40, held: 30 })), "10 are free of 40");
    }

    #[test]
    fn blocks_plus_free_equal_the_maximum_at_every_step() {
        let (mut parent, now) = parent(100);
        assert!(parent.accounts().conserved());
        let (mut a, mut b) = (Block::empty(), Block::empty());
        ask(&mut a, &mut parent, 1, 0, 10, false, now);
        assert!(parent.accounts().conserved());
        ask(&mut b, &mut parent, 2, 0, 10, false, now);
        assert_eq!(parent.accounts(), Accounts { max: 100, blocks: 75, free: 25, debt: 0 });
        parent.fold(1, 20);
        assert!(parent.accounts().conserved());
        parent.lower(40);
        let lowered = parent.accounts();
        assert!(lowered.conserved() && lowered.debt > 0, "a lowering leaves a surplus to reclaim, and the identity still holds");
    }

    #[test]
    fn a_fold_returns_the_unspent_balance_and_keeps_the_spent() {
        let (mut parent, now) = parent(100);
        let mut block = Block::empty();
        ask(&mut block, &mut parent, 1, 0, 10, false, now);
        assert_eq!(parent.granted(1), 50);
        assert_eq!(parent.fold(1, 12), 38, "50 held, 12 spent: 38 go back");
        assert_eq!(parent.granted(1), 12);
        assert_eq!(parent.free(), 88);
        assert_eq!(parent.fold(9, 0), 0, "an owner without a block returns nothing");
    }

    #[test]
    fn a_merge_folds_the_ended_owners_block_into_the_receiver_and_orphans_nothing() {
        let (mut parent, now) = parent(100);
        let (mut a, mut b) = (Block::empty(), Block::empty());
        ask(&mut a, &mut parent, 1, 0, 10, false, now);
        ask(&mut b, &mut parent, 2, 0, 10, false, now);
        let before = parent.accounts();
        let folded = parent.fold_into(1, 2, 12, now);
        assert_eq!(folded, Folded { returned: 38, moved: 12 });
        assert_eq!(parent.granted(1), 0, "the ended owner holds nothing");
        assert_eq!(parent.granted(2), 25 + 12);
        let after = parent.accounts();
        assert!(after.conserved());
        assert_eq!(after.blocks + folded.returned, before.blocks, "what left the blocks is exactly what went back");
        assert_eq!(b.granted(), 25, "the receiver's own block learns of it at its next call");
        assert_eq!(parent.fold_into(2, 2, 37, now), Folded { returned: 0, moved: 0 }, "an owner folded into itself moves nothing");
    }

    #[test]
    fn a_new_incarnation_starts_with_every_block_folded() {
        let (mut parent, now) = parent(100);
        let (mut a, mut b) = (Block::empty(), Block::empty());
        ask(&mut a, &mut parent, 1, 0, 10, false, now);
        ask(&mut b, &mut parent, 2, 0, 10, false, now);
        let back = parent.fold_all(|owner| if owner == 1 { 5 } else { 0 });
        assert_eq!(back, 45 + 25);
        assert_eq!(parent.accounts(), Accounts { max: 100, blocks: 5, free: 95, debt: 0 });
        assert_eq!(parent.granted(2), 0);
    }
}
