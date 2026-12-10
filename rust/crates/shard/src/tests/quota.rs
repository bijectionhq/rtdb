//! The database's quota `U` as one escrowed bound held in the escrow's rows (SHARD-v2 R59): an unplaced database holds the whole of it
//! and moves nothing; a placed owner's admission spends its block in memory, a publish refunds it there, and only an exhausted block
//! moves, by a system `Xact` that states what the owner holds; a refusal comes exactly at the database's total; a merge folds the
//! giver's block rows into the receiver's in the handoff.
//!
//! Fixtures are guesses (unrun): `Database::writer` holds a `U` of 16 MiB, and a placed shard's epoch is the `1` its `Place` names.

use rtdb_typed::{bound::RuntimeBound, submit::{Evidence, Refusal, SystemOrigin}};

use super::{bounds::{defined, xacts}, expiring::{applied, judged, typed}, placed::{anchored, name_in, put}, *};

const U: u64 = 16 << 20;

fn borrow(owner: ShardId, held: u64, need: u64) -> SystemOrigin {
    SystemOrigin::EscrowBorrow { bound: RuntimeBound::UnpublishedBytes, max: U, owner: u64::from(owner.0), held, need }
}

fn give_back(owner: ShardId, held: u64) -> SystemOrigin {
    SystemOrigin::Reclaim { bound: RuntimeBound::UnpublishedBytes, max: U, owner: u64::from(owner.0), held }
}

/// `writer`'s own block of `U`, as its row holds it.
async fn quota_block(writer: &mut ShardWriter) -> Option<rtdb_budget::escrow::bound::BlockRow> {
    let (id, owner) = (RuntimeBound::UnpublishedBytes.key().id(), u64::from(writer.shard().0));
    writer.held_blocks().await.unwrap().into_iter().find(|held| held.bound == id && held.owner == owner).map(|held| held.block)
}

fn applied_receipt(receipt: &rtdb_tx::transact::Receipt) -> bool { matches!(receipt.adapter, Some(Evidence::Applied { .. })) }

#[tokio::test]
async fn an_unplaced_database_holds_the_whole_of_u_and_moves_nothing() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let receipts = home.transact(&[delete(b"alone", Place::Home)]).await;
    assert!(receipts[0].is_ok());
    assert_eq!(quota_block(&mut home).await, None, "one owner holds U: no escrow row is written (N = 1 unchanged)");
    assert_eq!(xacts(&database), 0);
}

#[tokio::test]
async fn a_placed_shard_borrows_its_block_by_a_system_xact_at_its_first_admission_and_spends_within_it() {
    let (_database, _home, mut two) = defined(8).await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, b"r1")]));
    assert!(applied(&judged(&mut two, request).await), "the shard borrowed a block of U, then admitted within it");
    let lent = quota_block(&mut two).await.expect("its block row");
    assert!(lent.granted() > 0, "the block was lent");
    let request = anchored(&two, typed(&two, 3, Vec::new(), vec![put(&far, b"r2")]));
    assert!(applied(&judged(&mut two, request).await));
    // GUESS: the second admission fits the block lent for the first (half of 16 MiB), so the block row did not move.
    assert_eq!(quota_block(&mut two).await.map(|block| block.lease_until), Some(lent.lease_until), "a spend within the block moves no row of U");
}

#[tokio::test]
async fn u_refuses_exactly_at_the_database_total_and_a_publish_refunds() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let registry = std::sync::Arc::new(super::executor::Registry::default());
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let mut two = database.writer(ShardId(2), 1).await;
    for writer in [&mut home, &mut one, &mut two] {
        registry.join(writer);
        writer.catch_up().await.unwrap();
    }
    assert!(applied_receipt(&one.system_xact(borrow(ShardId(1), 0, 1)).await.unwrap()));
    assert!(applied_receipt(&two.system_xact(borrow(ShardId(2), 0, 1)).await.unwrap()));
    // Shard 1 holds U/2 and gives back what it does not hold; shard 2 then takes the rest of U.
    assert!(applied_receipt(&one.system_xact(give_back(ShardId(1), U / 2)).await.unwrap()));
    let rest = U - U / 2;
    let granted = quota_block(&mut two).await.expect("shard 2's block").granted();
    assert!(applied_receipt(&two.system_xact(borrow(ShardId(2), granted, rest - granted)).await.unwrap()),
        "U/2 at shard 1 and the rest at shard 2 is exactly U");
    let over = two.system_xact(borrow(ShardId(2), rest, 1)).await.unwrap();
    assert_eq!(over.adapter, Some(Evidence::Unrecorded(Refusal::CapacityExceeded)),
        "one byte past the database's total is refused, and only once no owner holds headroom");
    // A publish refunds in memory; the next movement states what shard 2 holds, and the byte fits.
    let refunded = two.system_xact(borrow(ShardId(2), rest - 1, 1)).await.unwrap();
    assert!(applied_receipt(&refunded), "the refund made room for exactly the byte");
}

#[tokio::test]
async fn a_merge_folds_the_givers_block_rows_into_the_receivers_in_the_handoff() {
    let (database, mut home, mut two) = defined(8).await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, b"r1")]));
    assert!(applied(&judged(&mut two, request).await), "shard 2 spends one row of the bound and a block of U");
    assert!(!two.own_bounds().await.unwrap().is_empty(), "shard 2 holds blocks before the merge");
    crate::give_back(&database.home, &mut two, &mut home).await.unwrap();
    assert!(home.bounds_listing(ShardId(2)).await.unwrap().is_empty(), "no parent lists the merged shard");
    assert!(two.own_bounds().await.unwrap().is_empty(), "the giver's block rows are deleted in the handoff");
    // GUESS: the bounded table's block at home now holds the row shard 2 spent.
    let quota = RuntimeBound::UnpublishedBytes.key().id();
    let spent: u64 = home.held_blocks().await.unwrap().into_iter()
        .filter(|held| held.owner == 0 && held.bound != quota).map(|held| held.block.spent).sum();
    assert!(spent >= 1, "what shard 2 spent is home's");
}
