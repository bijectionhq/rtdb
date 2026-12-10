//! The database's quota `U` as one escrowed bound (SHARD-v2 R59): an unplaced database holds the whole of it and asks nobody, a placed
//! shard holds a leased block and borrows it from home only when it runs out, and home refuses only once every block is back.
//!
//! Fixtures are guesses (unrun): `Database::writer` holds a `U` of 16 MiB, and a placed shard's epoch is the `1` its `Place` names.

use std::time::{Duration, Instant};

use rtdb_budget::escrow::{Ask, LEASE_TTL, Reply};

use super::*;
use crate::{EscrowAsk, port::is_stale};

const U: u64 = 16 << 20;

fn call(shard: ShardId, epoch: u64, ask: Ask) -> EscrowAsk { EscrowAsk { shard, epoch, home_epoch: HOME_EPOCH, limit: U, ask } }

/// An ask for `need` more by an owner that holds `held` and has not folded.
fn borrow(held: u64, need: u64) -> Ask { Ask { held, need, want: U, folded: false } }

#[tokio::test]
async fn an_unplaced_database_holds_the_whole_of_u_and_never_asks_home() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let receipts = home.transact(&[delete(b"alone", Place::Home)]).await;
    assert!(receipts[0].is_ok());
    assert_eq!(database.home.quota_limit(), None, "one owner holds U, so home's parent was never asked (N = 1 unchanged)");
}

#[tokio::test]
async fn a_placed_shard_borrows_its_block_from_home_at_its_first_admission_and_writes_within_it() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let first = one.transact(&[delete(b"first", ONE)]).await;
    assert!(first[0].is_ok(), "the shard borrowed a block and admitted within it");
    assert_eq!(database.home.quota_limit(), Some(U), "the parent was seeded with the shard's configured U");
    let second = one.transact(&[delete(b"second", ONE)]).await;
    assert!(second[0].is_ok(), "a spend within the block is the shard's own");
}

#[tokio::test]
async fn home_lends_half_of_what_is_free_to_each_borrower_and_refuses_only_after_every_block_is_back() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let now = Instant::now();
    let Reply::Lent(one) = database.home.escrow_at(call(ShardId(1), 1, borrow(0, 1)), now).unwrap() else { panic!("shard 1 is lent a block") };
    assert_eq!(one.granted, U / 2, "half of what is free");
    let Reply::Lent(two) = database.home.escrow_at(call(ShardId(2), 1, borrow(0, 1)), now).unwrap() else { panic!("shard 2 is lent a block") };
    assert_eq!(two.granted, U / 4);
    // Shard 2 now needs all that is free and more: shard 1's unspent block must come back before anyone is refused.
    let greedy = Ask { held: two.granted, need: U, want: U, folded: true };
    let pending = database.home.escrow_at(call(ShardId(2), 1, greedy), now).unwrap();
    assert!(matches!(pending, Reply::Pending { fold: false, .. }), "shard 1 holds an unspent block, so shard 2 is not refused yet");
    let renewal = Ask { held: one.granted, need: 0, want: 0, folded: false };
    let Reply::Lent(told) = database.home.escrow_at(call(ShardId(1), 1, renewal), now).unwrap() else { panic!("a renewal is lent") };
    assert!(told.revoke, "home tells shard 1 to fold its unspent balance back");
    let folded = Ask { held: 0, need: 0, want: 0, folded: true };
    database.home.escrow_at(call(ShardId(1), 1, folded), now).unwrap();
    let refused = database.home.escrow_at(call(ShardId(2), 1, greedy), now).unwrap();
    assert!(matches!(refused, Reply::Refused(refused) if refused.max == U), "every block is back and U still has no room: the database reached U");
}

#[tokio::test]
async fn a_stale_owner_is_refused_and_a_silent_owner_s_block_lapses() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let now = Instant::now();
    let stale = database.home.escrow_at(call(ShardId(1), 9, borrow(0, 1)), now).unwrap_err();
    assert!(is_stale(&stale), "an owner under a fenced epoch borrows nothing");
    database.home.escrow_at(call(ShardId(1), 1, borrow(0, 1)), now).unwrap();
    let later = now + LEASE_TTL + Duration::from_secs(1);
    let Reply::Lent(again) = database.home.escrow_at(call(ShardId(1), 1, borrow(0, 1)), later).unwrap() else { panic!("lent") };
    assert_eq!(again.granted, U / 2, "the lapsed block folded back whole, so the next borrow is half of all of U again");
}

#[tokio::test]
async fn lowering_the_limit_tells_every_owner_to_fold_its_block_back() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let now = Instant::now();
    let Reply::Lent(lent) = database.home.escrow_at(call(ShardId(1), 1, borrow(0, 1)), now).unwrap() else { panic!("lent") };
    assert!(!lent.revoke);
    database.home.set_quota_limit(U / 8);
    assert_eq!(database.home.quota_limit(), Some(U / 8));
    let renewal = Ask { held: lent.granted, need: 0, want: 0, folded: false };
    let Reply::Lent(told) = database.home.escrow_at(call(ShardId(1), 1, renewal), now).unwrap() else { panic!("a renewal is lent") };
    assert!(told.revoke, "the lowered limit reclaims the block at the owner's next call");
}
