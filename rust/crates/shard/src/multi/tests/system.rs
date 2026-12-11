//! The shard runtime's system `Xact`s (SHARD-v2 R59): a movement of escrowed bounds outside any client submission, through the same
//! judge, `Xact` and receipt key as a client's cross-shard decision, a local commit at `Home` at N = 1, and never a client's.
//! Written unrun; the fixtures follow `bounds.rs`, and the counts are guesses where marked.

use rtdb_typed::{
    bound::RuntimeBound,
    submit::{self as adapter, Evidence, Refusal, SYSTEM_PRINCIPAL, SystemOrigin},
};

use super::{bounds::{defined, xacts}, expiring::{judged, typed}, *};

const MAX: u64 = 100;

fn borrow(owner: ShardId, held: u64, need: u64) -> SystemOrigin {
    SystemOrigin::EscrowBorrow { bound: RuntimeBound::UnpublishedBytes, max: MAX, owner: u64::from(owner.0), held, need }
}

/// The block `writer`'s head holds of the runtime bound for `owner`.
async fn block(writer: &mut ShardWriter, owner: ShardId) -> Option<rtdb_budget::escrow::bound::BlockRow> {
    let id = RuntimeBound::UnpublishedBytes.key().id();
    writer.held_blocks().await.unwrap().into_iter()
        .find(|held| held.bound == id && held.owner == u64::from(owner.0)).map(|held| held.block)
}

#[tokio::test]
async fn at_one_owner_a_system_xact_is_a_local_commit_at_home() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let receipt = home.system_xact(borrow(ShardId::HOME, 0, 10)).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "the borrow committed");
    assert_eq!(xacts(&database), 0, "N = 1 opens no transaction");
    let lent = block(&mut home, ShardId::HOME).await.expect("home's block row");
    assert_eq!((lent.spent, lent.headroom), (0, MAX / 2), "half of what is free");
}

#[tokio::test]
async fn a_shards_system_borrow_is_an_xact_with_home_where_the_parent_lies() {
    let (database, _home, mut two) = defined(8).await;
    let before = xacts(&database);
    let receipt = two.system_xact(borrow(ShardId(2), 0, 10)).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    assert!(xacts(&database) > before, "the borrow moved the parent at home: an Xact between shard 2 and home");
    let lent = block(&mut two, ShardId(2)).await.expect("shard 2 holds its own block row");
    assert_eq!(lent.headroom, MAX / 2);
    // GUESS: a second borrow within what is free is lent again; a borrow past every block once none holds headroom is refused.
    let refused = two.system_xact(borrow(ShardId(2), MAX, 1)).await.unwrap();
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::CapacityExceeded(_)))), "the owner alone holds all of it, spent");
}

#[tokio::test]
async fn a_client_cannot_move_bounds_and_the_system_principal_carries_nothing_else() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let client = typed(&home, 1, Vec::new(), vec![adapter::Mutation::MoveBounds(borrow(ShardId::HOME, 0, 1))]);
    assert_eq!(judged(&mut home, client).await, Evidence::Unrecorded(Refusal::InvalidMutation { mutation: 0 }));
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(home.head().cut().basis.database_id())).bytes();
    let mut posing = rtdb_tx::transact::GuardedWrite::adapter(SYSTEM_PRINCIPAL, adapter::Submit {
        database_id, retry_key: vec![2; 16], guards: Vec::new(),
        ops: vec![adapter::Mutation::Delete { table: rtdb_typed::bound::bounds_table().table, place: b"bound".to_vec(), id: vec![0; 32] }],
        alternative: None, within: None,
    });
    posing.anchor = rtdb_value::id::Place::Home;
    assert_eq!(judged(&mut home, ShardRequest::Plain(posing)).await, Evidence::Unrecorded(Refusal::InvalidMutation { mutation: 0 }));
}
