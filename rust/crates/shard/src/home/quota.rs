//! Home's parent of the database's quota `U` (SHARD-v2 R59): the one logical bound the shards hold as leased blocks.
//!
//! Home is the one place every owner already calls (X9, the read leases), so the parent is home's memory under its Monitor, a
//! passive object like [`ReadLeases`](super::read_leases::ReadLeases). The law lives in [`rtdb_budget::escrow`]:
//!
//! - a spend is the owner's own bounded add on its block and never reaches here;
//! - an owner whose block ran out borrows, and home lends at most half of what is free;
//! - home refuses a borrow only once every other owner folded its unspent block back, which it asks of each on its next call, so a
//!   refusal means the database as a whole reached `U`;
//! - a block lapses [`LEASE_TTL`](rtdb_budget::escrow::LEASE_TTL) after its owner's last call, so a dead owner cannot hold `U`, and the
//!   reclaim ends within it;
//! - [`Quota::set_limit`] sets the absolute limit, and lowering it reclaims every block.
//!
//! The parent is home's memory only: a resumed home lends nothing until every lease the one before it lent has lapsed
//! ([`Parent::new`]), so no byte of `U` is lent twice, and an owner's next call is answered from the parent's account of it, never its own.

use std::time::Instant;

use rtdb_budget::escrow::{Accounts, Ask, Folded, Parent, Reply};
use rtdb_format::log_record::shard::ShardId;

/// The parent of the database's `U`, absent until an owner asks or an operator sets the limit.
#[derive(Debug)]
pub(super) struct Quota {
    parent: Option<Parent<ShardId>>,
    /// When home resumed, `None` for a home that started over an empty ledger.
    resumed: Option<Instant>,
}

impl Quota {
    pub(super) fn new(resumed: Option<Instant>) -> Self { Self { parent: None, resumed } }

    fn parent(&mut self, limit: u64) -> &mut Parent<ShardId> {
        let resumed = self.resumed;
        self.parent.get_or_insert_with(|| resumed.map_or_else(|| Parent::fresh(limit), |at| Parent::new(limit, at)))
    }

    /// An owner's call as of `now`. `limit`, the owner's configured `U`, seeds the parent the first time and is never read again:
    /// the parent's maximum is the limit [`Quota::set_limit`] last set.
    pub(super) fn borrow(&mut self, shard: ShardId, limit: u64, ask: Ask, now: Instant) -> Reply {
        self.parent(limit).borrow(shard, ask, now)
    }

    /// Sets the absolute limit of `U`: raising it makes room, lowering it reclaims every block.
    pub(super) fn set_limit(&mut self, limit: u64) { self.parent(limit).lower(limit); }

    /// The limit, `None` before anything set or asked.
    pub(super) fn limit(&self) -> Option<u64> { self.parent.as_ref().map(Parent::max) }

    /// A handoff that ends `from`'s ownership in favour of `to` (a merge or a retirement) folds `from`'s block into `to`'s in the same
    /// handoff, so no block is orphaned (SHARD-v2 R59, topology). `from` first sent its folded call ([`Block::ask`] with `fold`), so
    /// the parent's account of it is what it spent; a `from` that never folded (dead, or not yet called) keeps its lease and lapses at
    /// its ttl, which only over-holds, never lends twice.
    pub(super) fn fold_into(&mut self, from: ShardId, to: ShardId, now: Instant) -> Folded {
        let Some(parent) = self.parent.as_mut() else { return Folded { returned: 0, moved: 0 } };
        if !parent.is_folded(from) {
            return Folded { returned: 0, moved: 0 };
        }
        let used = parent.granted(from);
        parent.fold_into(from, to, used, now)
    }

    /// A restore starts a new incarnation with every block folded into the parent at the restore cut (SHARD-v2 R59). A restore flushes
    /// every writer first, so what is unpublished at its cut is nothing and each owner holds only what it spent: nothing.
    pub(super) fn fold_all(&mut self) -> u64 { self.parent.as_mut().map_or(0, |parent| parent.fold_all(|_| 0)) }

    /// The parent's account at this cut, `None` before anything set or asked.
    pub(super) fn accounts(&self) -> Option<Accounts> { self.parent.as_ref().map(Parent::accounts) }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_budget::escrow::{Block, LEASE_TTL, Refused};

    use super::*;

    fn ask(block: &mut Block, used: u64, add: u64, fold: bool, now: Instant) -> Ask { block.ask(used, add, 100, fold, now) }

    // Fixtures are guesses (unrun): U is 100.
    #[test]
    fn a_fresh_home_lends_at_once_and_a_resumed_home_after_every_old_lease_lapsed() {
        let (now, mut block) = (Instant::now(), Block::empty());
        let mut fresh = Quota::new(None);
        assert!(matches!(fresh.borrow(ShardId(1), 100, ask(&mut block, 0, 10, false, now), now), Reply::Lent(_)));
        let mut resumed = Quota::new(Some(now));
        let mut block = Block::empty();
        assert!(matches!(resumed.borrow(ShardId(1), 100, ask(&mut block, 0, 10, false, now), now), Reply::Pending { .. }));
        let later = now + LEASE_TTL + Duration::from_secs(1);
        assert!(matches!(resumed.borrow(ShardId(1), 100, ask(&mut block, 0, 10, false, later), later), Reply::Lent(_)));
    }

    #[test]
    fn a_merge_folds_the_ended_shards_block_into_the_receiver_and_the_account_still_balances() {
        let (now, mut a, mut b) = (Instant::now(), Block::empty(), Block::empty());
        let mut quota = Quota::new(None);
        for (shard, block, used) in [(ShardId(1), &mut a, 12), (ShardId::HOME, &mut b, 0)] {
            let Reply::Lent(lent) = quota.borrow(shard, 100, ask(block, used, 10, false, now), now) else { panic!("lent") };
            block.lent(&lent, now);
        }
        // Shard 1 folds its unspent block back (its own folded call), then the handoff folds it into home.
        let folded = a.ask(12, 0, 0, true, now);
        quota.borrow(ShardId(1), 100, folded, now);
        let moved = quota.fold_into(ShardId(1), ShardId::HOME, now);
        assert_eq!(moved.moved, 12, "what shard 1 spent is home's now");
        let accounts = quota.accounts().expect("a parent");
        assert!(accounts.conserved());
        assert_eq!(accounts.blocks, 25 + 12, "home's own 25 and the 12 shard 1 spent; shard 1's other 38 are free again");
        assert_eq!(accounts.free, 63);
    }

    #[test]
    fn a_shard_that_never_folded_keeps_its_lease_and_is_not_folded_into_anyone() {
        let (now, mut a) = (Instant::now(), Block::empty());
        let mut quota = Quota::new(None);
        let Reply::Lent(lent) = quota.borrow(ShardId(1), 100, ask(&mut a, 12, 10, false, now), now) else { panic!("lent") };
        a.lent(&lent, now);
        assert_eq!(quota.fold_into(ShardId(1), ShardId::HOME, now), Folded { returned: 0, moved: 0 });
        assert!(quota.accounts().expect("a parent").conserved());
    }

    #[test]
    fn a_restore_folds_every_block_back() {
        let (now, mut a, mut b) = (Instant::now(), Block::empty(), Block::empty());
        let mut quota = Quota::new(None);
        quota.borrow(ShardId(1), 100, ask(&mut a, 0, 10, false, now), now);
        quota.borrow(ShardId(2), 100, ask(&mut b, 0, 10, false, now), now);
        assert!(quota.fold_all() > 0);
        let accounts = quota.accounts().expect("a parent");
        assert_eq!((accounts.blocks, accounts.free), (0, 100), "the restored incarnation holds only what it spent: nothing");
        assert!(accounts.conserved());
    }

    #[test]
    fn lowering_the_limit_reclaims_and_a_later_asker_is_refused_only_at_the_new_limit() {
        let (now, mut a, mut b) = (Instant::now(), Block::empty(), Block::empty());
        let mut quota = Quota::new(None);
        let Reply::Lent(lent) = quota.borrow(ShardId(1), 100, ask(&mut a, 20, 10, false, now), now) else { panic!("lent") };
        a.lent(&lent, now);
        quota.set_limit(40);
        assert_eq!(quota.limit(), Some(40));
        // A learns of the reclaim at its next call and folds to the 30 it has used.
        let renewal = a.renewal(30, now);
        let Reply::Lent(lent) = quota.borrow(ShardId(1), 100, renewal, now) else { panic!("a renewal is lent") };
        assert!(lent.revoke);
        a.lent(&lent, now);
        let folded = a.renewal(30, now);
        quota.borrow(ShardId(1), 100, folded, now);
        assert!(matches!(
            quota.borrow(ShardId(2), 100, ask(&mut b, 0, 20, true, now), now),
            Reply::Refused(Refused { max: 40, held: 30 }),
        ), "only 10 of the lowered limit is free");
    }
}
