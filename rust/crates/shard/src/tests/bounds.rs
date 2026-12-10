//! An escrowed bound on a declared total across shards (SHARD-v2 R59): a spend within the owner's block is its own write, a spend past
//! it borrows from the parent at home by an `Xact`, a refusal comes only after every other owner's headroom is reclaimed at one cut,
//! and at N = 1 every movement is home's own write. Written unrun; the fixtures follow `placed.rs`, and the counts are guesses where
//! marked.

use rtdb_typed::{
    model::{IndexDef, IndexKind, TableDef, TotalBound},
    submit::{self as adapter, Evidence, Refusal},
};

use super::{executor::{Registry, cross_frames}, expiring::{applied, judged, typed}, placed::{anchored, definition, name_in, placed, put}, *};

/// The placed table with one bound over its row count: at most `max` rows in all.
pub(super) fn bounded(max: u64) -> TableDef {
    TableDef {
        indexes: vec![IndexDef {
            name: "rows".to_owned(),
            kind: IndexKind::Total {
                group_by: vec!["owner".to_owned()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
                on_expire: Default::default(), bound: Some(TotalBound { sum: String::new(), max, scope: Vec::new() }),
            },
        }],
        ..definition()
    }
}

/// Home and shard 2, which owns the quarter from `0x80`, reading each other, with the bounded table defined.
pub(super) async fn defined(max: u64) -> (Database, ShardWriter, ShardWriter) {
    let database = Database::new();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let registry = Arc::new(Registry::default());
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    registry.join(&mut home);
    home.catch_up().await.unwrap();
    assert!(applied(&judged(&mut home, typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(bounded(max))])).await));
    let mut two = database.writer(ShardId(2), 1).await;
    registry.join(&mut two);
    two.catch_up().await.unwrap();
    (database, home, two)
}

pub(super) fn xacts(database: &Database) -> usize {
    cross_frames(database).into_iter().filter(|(_, _, record)| matches!(record, ShardRecord::Xact { .. })).count()
}

/// A put of row `id` at `place` by `writer`, anchored at its owner, under retry key `retry`.
pub(super) async fn spend(writer: &mut ShardWriter, retry: u8, place: &[u8], id: &[u8]) -> Evidence {
    let request = anchored(writer, typed(writer, retry, Vec::new(), vec![put(place, id)]));
    judged(writer, request).await
}

#[tokio::test]
async fn a_spend_past_the_block_borrows_by_xact_with_home_and_a_spend_within_it_is_the_owners_own_write() {
    let (database, _home, mut two) = defined(8).await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    assert!(applied(&spend(&mut two, 2, &far, b"r1").await), "the first spend borrows from the parent");
    let borrowed = xacts(&database);
    assert!(borrowed >= 1, "the borrow is an Xact between shard 2 and home, the parent's owner");
    // GUESS: the parent lends half of the 8 free, so shard 2 holds 4 and has spent 1.
    assert!(applied(&spend(&mut two, 3, &far, b"r2").await));
    assert_eq!(xacts(&database), borrowed, "a spend within the block asks nobody");
}

#[tokio::test]
async fn a_refusal_comes_only_after_homes_headroom_is_reclaimed_at_one_cut_and_a_refund_makes_room() {
    let (_database, mut home, mut two) = defined(8).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    assert!(applied(&spend(&mut home, 2, &near, b"h1").await), "home borrows a block of its own and spends 1 of it");
    for (n, retry) in (3u8..10).enumerate() {
        let id = format!("r{n}");
        assert!(applied(&spend(&mut two, retry, &far, id.as_bytes()).await), "shard 2's spend {n} fits once home's unspent headroom is back");
    }
    assert!(matches!(spend(&mut two, 10, &far, b"over").await, Evidence::Unrecorded(Refusal::CapacityExceeded(_))),
        "1 row at home and 7 at shard 2 hold the whole bound: refused, after the reclaim");
    let delete = anchored(&two, typed(&two, 11, Vec::new(), vec![adapter::Mutation::Delete { table: placed(), place: far.clone(), id: b"r0".to_vec() }]));
    assert!(applied(&judged(&mut two, delete).await), "a refund is never refused");
    assert!(applied(&spend(&mut two, 12, &far, b"again").await), "the refund made room for one more");
}

#[tokio::test]
async fn at_one_owner_every_movement_is_homes_own_write_and_the_bound_refuses_exactly() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let unplaced = TableDef { place_by: None, ..bounded(2) };
    assert!(applied(&judged(&mut home, typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(unplaced)])).await));
    for retry in [2u8, 3] {
        assert!(applied(&judged(&mut home, typed(&home, retry, Vec::new(), vec![put(b"home", &[retry])])).await));
    }
    assert!(matches!(judged(&mut home, typed(&home, 4, Vec::new(), vec![put(b"home", b"over")])).await, Evidence::Unrecorded(Refusal::CapacityExceeded(_))));
    assert_eq!(xacts(&database), 0, "N = 1 opens no transaction");
}

/// A drop of a bounded table deletes shard 2's block at shard 2 as it folds the drop, so the table defined anew starts every bound
/// unlent: shard 2's first spend after it borrows again, by an `Xact` with home, instead of spending headroom the dropped table lent.
#[tokio::test]
async fn a_dropped_tables_block_is_deleted_where_it_lies_and_the_table_defined_anew_borrows_afresh() {
    let (database, mut home, mut two) = defined(8).await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    assert!(applied(&spend(&mut two, 2, &far, b"r1").await), "the first spend borrows, leaving shard 2 headroom of the old table");
    let borrowed = xacts(&database);
    let drop = adapter::Mutation::DropTable { table: placed(), permit: [4; 32] };
    assert!(applied(&judged(&mut home, typed(&home, 3, Vec::new(), vec![drop])).await), "the drop deletes the parent and every listed block");
    assert!(applied(&judged(&mut home, typed(&home, 4, Vec::new(), vec![adapter::Mutation::Define(bounded(8))])).await));
    // GUESS: shard 2 folds both globals before its next decision, as its grant carries them.
    assert!(applied(&spend(&mut two, 5, &far, b"r2").await));
    assert_eq!(xacts(&database), borrowed + 1, "the old headroom is gone: shard 2 borrows from the new parent");
}
