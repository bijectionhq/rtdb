//! The database's quota `U` as one escrowed bound held in the escrow's rows (SHARD-v2 R59): an unplaced database holds the whole of it
//! and moves nothing; a placed owner's admission spends its block in memory, a publish refunds it there, and only an exhausted block
//! moves, by a system `Xact` that states what the owner holds; a refusal comes exactly at the database's total; a merge folds the
//! giver's block rows into the receiver's in the handoff.
//!
//! Fixtures are guesses (unrun): `Database::writer` holds a `U` of 16 MiB, and a placed shard's epoch is the `1` its `Place` names.

use rtdb_typed::{bound::RuntimeBound, submit::{self as adapter, Evidence, Refusal, SystemOrigin}};

use super::{bounds::{bounded, defined, denial, spend, xacts}, executor::Registry, expiring::{applied, judged, typed}, placed::{anchored, name_in, put}, *};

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
    assert!(matches!(over.adapter, Some(Evidence::Unrecorded(Refusal::CapacityExceeded(_)))),
        "one byte past the database's total is refused, and only once no owner holds headroom");
    // A publish refunds in memory; the next movement states what shard 2 holds, and the byte fits.
    let refunded = two.system_xact(borrow(ShardId(2), rest - 1, 1)).await.unwrap();
    assert!(applied_receipt(&refunded), "the refund made room for exactly the byte");
}

#[tokio::test]
async fn an_idle_holder_pulls_a_closed_parents_restatement_and_returns_once() {
    let (database, mut home, mut two) = defined(8).await;
    assert!(applied_receipt(&two.system_xact(borrow(ShardId(2), 0, 1)).await.unwrap()));
    let lent = quota_block(&mut two).await.unwrap();
    assert!(lent.headroom > 0);
    home.catch_up().await.unwrap();

    let requested = home.system_xact(borrow(ShardId::HOME, 0, U)).await.unwrap();
    assert!(applied_receipt(&requested));
    two.catch_up().await.unwrap();
    let parent = two.quota_parent_owner().unwrap();
    assert_eq!(parent, ShardId::HOME);
    let before = xacts(&database);
    assert!(two.restate_requested_quota(parent).await.unwrap());
    assert_eq!(quota_block(&mut two).await.map_or(0, |row| row.headroom), 0);
    assert_eq!(xacts(&database), before + 1);

    home.catch_up().await.unwrap();
    assert!(!two.restate_requested_quota(parent).await.unwrap());
    assert_eq!(xacts(&database), before + 1);
}

#[tokio::test]
async fn a_merge_cannot_lend_from_the_givers_block_before_adoption() {
    let (database, mut home, mut two) = defined(8).await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, b"r1")]));
    assert!(applied(&judged(&mut two, request).await), "shard 2 spends one row of the bound and a block of U");
    assert!(!two.own_bounds().await.unwrap().is_empty(), "shard 2 holds blocks before the merge");
    let handoff = crate::give_back(&database.home, &mut two, &mut home).await.unwrap();
    assert!(!home.composed(handoff.place));
    assert!(!two.own_bounds().await.unwrap().is_empty());
    let refused = home.system_xact(borrow(ShardId::HOME, 0, 1)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::MERGE_FOLDING);
}

/// A split keeps the giver's blocks, but not its headroom: the giver folds it back to the parent in the handoff (SHARD-v2 R59), so a
/// refusal at the receiver means the database as a whole reached its bound, never that the giver held headroom it was not using.
///
/// Fixtures are guesses (unrun): `bounded(8)` is the declared bound of at most 8 rows in all, home lends itself half of it (4) at its first
/// spend, and the receiver is the shard `split` names, over an empty head, catching up on the globals.
#[tokio::test]
async fn a_split_gives_the_givers_headroom_back_so_the_receiver_refuses_only_at_the_total() {
    let database = Database::new();
    let registry = std::sync::Arc::new(Registry::default());
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    registry.join(&mut home);
    home.catch_up().await.unwrap();
    let request = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(bounded(8))]);
    assert!(applied(&judged(&mut home, request).await));
    let near = name_in(home.head().snapshot().lineage_keys(), 0x00);
    assert!(applied(&spend(&mut home, 2, &near, b"h1").await), "home borrows a block of the bound and spends 1 of it");
    let quota = RuntimeBound::UnpublishedBytes.key().id();
    let before = home.held_blocks().await.unwrap();
    assert!(before.iter().any(|held| held.owner == 0 && held.bound != quota && held.block.headroom > 0), "home holds headroom before the split");

    let before_split = home.applied_through();
    let handoff = crate::split(&database.home, &mut home, ShardId(1), vec![quarter(0x40)]).await.unwrap();
    let folds: Vec<_> = database.log.stream_end(ShardId::HOME, before_split).await.unwrap().into_iter()
        .filter_map(|frame| {
            let tx = rtdb_tx::transact::TransactionRecord::from_entry(&frame.sections, &rtdb_shard_proof::PlacedRecordFacts).unwrap()?;
            let rtdb_tx::transact::TransactionRecord::Tx(tx) = tx;
            tx.effects().iter().any(rtdb_tx::typed::bound_places::writes_parent).then_some(frame.version)
        }).collect();
    assert!(!folds.is_empty());
    assert!(folds.iter().all(|version| *version < handoff.place));
    let after = home.held_blocks().await.unwrap();
    let own = || after.iter().filter(|held| held.owner == 0 && held.bound != quota);
    assert!(own().all(|held| held.block.headroom == 0), "the giver's headroom went back to the parent in the handoff");
    assert_eq!(own().map(|held| held.block.spent).sum::<u64>(), 1, "what the giver spent stays its own");

    let mut one = database.writer(ShardId(1), handoff.epoch).await;
    registry.join(&mut one);
    one.catch_up().await.unwrap();
    let far = name_in(one.head().snapshot().lineage_keys(), 0x40);
    for (n, retry) in (3u8..10).enumerate() {
        let id = format!("r{n}");
        assert!(applied(&spend(&mut one, retry, &far, id.as_bytes()).await), "the receiver's spend {n} succeeds: 1 + {} of 8 is under the bound", n + 1);
    }
    assert!(denial(&spend(&mut one, 10, &far, b"over").await).is_some(), "the eighth row past the one at home holds the bound: refused");
}

#[tokio::test]
async fn a_split_receiver_base_keeps_the_parent_and_excludes_the_givers_blocks() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    assert!(applied_receipt(&home.system_xact(borrow(ShardId::HOME, 0, 1)).await.unwrap()));
    let parents = rtdb_typed::bound::bounds_table().table.table_ref();
    let blocks = rtdb_typed::bound::bound_blocks_table().table.table_ref();
    assert!(home.head().snapshot().iter_segments(&blocks).next().is_some());

    let key = RuntimeBound::UnpublishedBytes.key().parent_key();
    let rtdb_value::cell::Cell::At(cell) = rtdb_tx::typed::placer::declared_cell(home.head(), &parents, &key) else {
        panic!("a parent's placed IID has a cell")
    };
    let range = PlaceRange::Cells { start: cell.to_be_bytes(), end: cell.checked_add(1).map(u64::to_be_bytes) };
    let receiver = crate::multi::topology::split_receiver_base(
        home.head(), rtdb_value::coord::SpaceId([9; 32]), vec![range],
    ).unwrap();
    assert!(receiver.snapshot().iter_segments(&parents).next().is_some());
    assert!(receiver.snapshot().iter_segments(&blocks).next().is_none());
    assert!(receiver.catalog().tables().all(|table| *table != blocks));
    assert!(home.head().snapshot().iter_segments(&blocks).next().is_some());
}

#[tokio::test]
async fn a_split_seated_on_another_node_folds_before_place_and_does_not_fold_again_on_retry() {
    let loopback = super::remote_topology::Loopback::new();
    let database = &loopback.database;
    let receiver = ShardId(1);
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    assert!(applied_receipt(&home.system_xact(borrow(ShardId::HOME, 0, 1)).await.unwrap()));
    assert!(quota_block(&mut home).await.is_some_and(|block| block.headroom > 0));
    crate::prepare_own(&database.home, receiver, loopback.shards().as_ref(), super::remote_topology::HOME_DATABASE, 16).await.unwrap();
    let before = home.applied_through();
    let handoff = crate::split_remote(&database.home, database.log.as_ref(), &mut home, receiver, vec![quarter(0x40)], "node-b", None)
        .await.unwrap();
    let first = database.log.stream_end(ShardId::HOME, before).await.unwrap();
    let fold = first.iter().find(|frame| {
        let tx = rtdb_tx::transact::TransactionRecord::from_entry(&frame.sections, &rtdb_shard_proof::PlacedRecordFacts).unwrap();
        tx.is_some_and(|rtdb_tx::transact::TransactionRecord::Tx(tx)| tx.effects().iter().any(rtdb_tx::typed::bound_places::writes_parent))
    }).expect("the giver folded headroom");
    assert!(fold.version < handoff.place);
    let again = crate::split_remote(&database.home, database.log.as_ref(), &mut home, receiver, vec![quarter(0x40)], "node-b", None)
        .await.unwrap();
    assert_eq!(again, handoff);
    assert_eq!(database.log.stream_end(ShardId::HOME, before).await.unwrap().len(), first.len());
}
