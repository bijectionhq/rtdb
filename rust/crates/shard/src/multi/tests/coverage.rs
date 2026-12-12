//! Section coverage for generation activation (SHARD-v2 ix-guard, round-27 E4): a placed table's index generation goes
//! live only when the signed sections of every owner cover it at the one basis the decision reads. Every test here was
//! written unrun; the fixtures follow `executor.rs` (`placed`) and are marked where guessed.

use std::collections::BTreeSet;

use rtdb_fold_persisted::{catalog::Admission, persisted::{ReadKey, ReadSet, prefetch}};
use rtdb_tx::transact::Row;

use super::executor::{id_on, orders, placed, plain};
use super::*;
use crate::owner::writer::{owners_owed, require_every_owner, require_peers_for, split_keys};

fn coverage(table: &TableRef, identity: u8) -> ReadKey {
    ReadKey::Coverage { table: table.clone(), identity: [identity; 32], generation: 1 }
}

fn home_table() -> TableRef { TableRef::new("public", "plain") }

/// One owner's answer: the key read through `writer`'s own head, exactly as `prefetch` answers a shard's keys.
async fn answered(database: &Database, writer: &ShardWriter, key: &ReadKey) -> ReadSet {
    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()));
    let budget = MemoryBudget::new(1 << 24);
    let mut admission = Admission::read(&budget).unwrap();
    let head = writer.head();
    prefetch(head, &storage, &BTreeSet::from([key.clone()]), head.cut(), &mut admission).await.unwrap()
}

fn coverage_of(set: &ReadSet, key: &ReadKey) -> rtdb_fold_persisted::index::SectionCoverage {
    let ReadKey::Coverage { table, identity, generation } = key else { unreachable!("a coverage key") };
    set.coverage(table, identity, *generation).unwrap()
}

/// A coverage request names every owner of a placed table, and home alone for a home table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coverage_read_of_a_placed_table_goes_to_every_owner_and_a_home_table_s_to_home() {
    let (_database, writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let (placed_key, home_key) = (coverage(&orders(), 1), coverage(&home_table(), 2));
    let split = split_keys(writers[0].head(), BTreeSet::from([placed_key.clone(), home_key.clone()]), ShardId::HOME, &BTreeSet::from([ShardId::HOME]));
    assert_eq!(split[&ShardId::HOME], BTreeSet::from([placed_key.clone(), home_key.clone()]));
    assert_eq!(split[&ShardId(1)], BTreeSet::from([placed_key.clone()]), "the placed table's second owner is asked, and not for a home table");
    let owed = owners_owed(&split);
    assert_eq!(owed[&placed_key], 2, "both owners owe an answer");
    assert_eq!(owed[&home_key], 1, "home alone owes the home table's");
}

/// SHARD-v2 R59: an escrowed bound's block is read at the deciding shard alone in its own write and at every participant in a
/// cross-shard transaction, each answering its own; the parent is read at home's owner, which a shard without peers never reads as
/// absent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bound_block_is_read_where_its_owner_decides_and_its_parent_at_home() {
    let (_database, writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let point = |def: rtdb_typed::model::TableDef| ReadKey::Point { table: def.table.table_ref(), iid: rtdb_value::id::Iid([7; 16]) };
    let (block, parent) = (point(rtdb_typed::bound::bound_blocks_table()), point(rtdb_typed::bound::bounds_table()));
    let head = writers[1].head();
    let alone = split_keys(head, BTreeSet::from([block.clone(), parent.clone()]), ShardId(1), &BTreeSet::from([ShardId(1)]));
    assert_eq!(alone[&ShardId(1)], BTreeSet::from([block.clone()]), "a spend reads its own block alone");
    assert_eq!(alone[&ShardId::HOME], BTreeSet::from([parent.clone()]), "the parent lies at home's owner");
    let across = split_keys(head, BTreeSet::from([block.clone()]), ShardId(1), &BTreeSet::from([ShardId(1), ShardId::HOME]));
    assert!(across[&ShardId::HOME].contains(&block) && across[&ShardId(1)].contains(&block), "a reclaim reads every participant's block");
    assert!(require_peers_for(head, &BTreeSet::from([parent]), ShardId(1)).is_err(), "a shard without peers does not read the parent");
}

/// Both owners cover the generation: the conjunction covers it, and holds both answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activation_of_a_placed_table_s_generation_succeeds_when_both_owners_cover_it() {
    let (database, writers) = placed(2, plain, Arc::new(NoClaims)).await;
    // GUESS: `public.plain` holds no row on either shard, so no file or segment owes a section and both cover it.
    let key = coverage(&home_table(), 2);
    let mut joined = answered(&database, &writers[0], &key).await;
    joined.adopt(answered(&database, &writers[1], &key).await).unwrap();
    let both = coverage_of(&joined, &key);
    assert!(both.complete() && both.owners == 2, "two owners answered and none lacks a section");
    let owed = std::collections::BTreeMap::from([(key, 2)]);
    require_every_owner(&joined, &owed).unwrap();
}

/// One owner lacks the section: the conjunction does not cover, and a row count would have said otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activation_refuses_when_one_owner_lacks_coverage() {
    let (database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    // A row on shard 1's place: its live segment holds rows of `orders`, and no head section of the staged index.
    let id = id_on(&writers[1], ShardId(1));
    let put = GuardedWrite {
        then: vec![RowEffect::Put { table: orders(), if_absent: false, rows: vec![Row { id: EntityId::Integer(id), valid: None, cells: Default::default() }] }].into(),
        ..delete(b"coverage-row", ONE)
    };
    writers[1].transact(&[put]).await.remove(0).unwrap();
    let key = coverage(&orders(), 9);
    let (home, one) = (answered(&database, &writers[0], &key).await, answered(&database, &writers[1], &key).await);
    assert!(coverage_of(&home, &key).complete(), "home holds no row of the table: nothing owes a section");
    assert!(!coverage_of(&one, &key).complete(), "shard 1's unflushed segment holds rows with no section of the index");
    let mut joined = home;
    joined.adopt(one).unwrap();
    assert!(!coverage_of(&joined, &key).complete(), "one owner short makes the conjunction short");
}

/// An owner that did not answer is never omitted: the conjunction of one owner does not satisfy a read sent to two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activation_refuses_retryably_when_an_owner_could_not_answer() {
    let (database, writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let key = coverage(&orders(), 1);
    let alone = answered(&database, &writers[0], &key).await;
    let owed = std::collections::BTreeMap::from([(key, 2)]);
    let refused = require_every_owner(&alone, &owed).unwrap_err();
    assert_eq!(refused.code.name, rtdb_writer::errors::INCOMPLETE.name, "the refusal is the retryable incomplete one");
    assert!(refused.is(&rtdb_writer::errors::INCOMPLETE.kind), "a typed retryable Kind");
}

/// Without peers at N = 2, a coverage conjunction over a placed table has no way to ask the other owner: the decision
/// refuses retryably instead of passing on one owner's sections (SHARD-v2 no-peers guard). Written unrun.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coverage_check_of_a_placed_table_without_peers_refuses_at_n2() {
    let (_database, writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let keys = BTreeSet::from([coverage(&orders(), 1)]);
    let refused = require_peers_for(writers[0].head(), &keys, ShardId::HOME).unwrap_err();
    assert_eq!(refused.code.name, rtdb_writer::errors::INCOMPLETE.name);
    assert!(refused.is(&rtdb_writer::errors::INCOMPLETE.kind), "a typed retryable Kind");
}

/// A cross-owner read of a placed table (every shard holds `_id` keys of it) refuses the same way without peers; a
/// home table's coverage at home is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_owner_read_without_peers_refuses_at_n2_and_a_home_table_s_does_not() {
    let (_database, writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let range = ReadKey::Range { table: orders(), lo: Vec::new(), hi: Vec::new() };
    let refused = require_peers_for(writers[0].head(), &BTreeSet::from([range]), ShardId::HOME).unwrap_err();
    assert!(refused.is(&rtdb_writer::errors::INCOMPLETE.kind), "a typed retryable Kind");
    require_peers_for(writers[0].head(), &BTreeSet::from([coverage(&home_table(), 2)]), ShardId::HOME).unwrap();
}

fn declare_search(table: &TableRef, key: &[u8]) -> GuardedWrite {
    use rtdb_tx::transact::{CatalogEffect, Declaration, SideIndexDeclaration};
    GuardedWrite {
        then: vec![CatalogEffect::Declare {
            table: table.clone(),
            change: Declaration::SideIndex(SideIndexDeclaration {
                prepare: None,
                name: "orders_body".to_owned(), kind: rtdb_format::derived::KindId::literal("search"), columns: vec!["body".to_owned()],
                partition_columns: Vec::new(), spec: b"\x01\x00\x06simple".to_vec(),
            }),
        }].into(),
        ..delete(key, Place::Home)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_placed_sql_index_stages_on_both_owners_and_refuses_index_building_until_coverage_holds() {
    let (_database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let id = id_on(&writers[1], ShardId(1));
    let put = GuardedWrite {
        then: vec![RowEffect::Put { table: orders(), if_absent: false, rows: vec![Row { id: EntityId::Integer(id), valid: None, cells: Default::default() }] }].into(),
        ..delete(b"stage-row", ONE)
    };
    writers[1].transact(&[put]).await.remove(0).unwrap();

    let create = declare_search(&orders(), b"stage-create");
    let refusal = writers[0].transact(&[create.clone()]).await.remove(0).unwrap_err();
    assert_eq!(refusal.code, rtdb_tx::errors::SQL_INDEX_BUILDING);
    let mut prepare = declare_search(&orders(), b"prepare-orders-search");
    let rtdb_tx::transact::CatalogEffect::Declare { change: rtdb_tx::transact::Declaration::SideIndex(side), .. }
        = &mut prepare.then.catalog[0] else { panic!("index") };
    side.prepare = Some(rtdb_typed::model::StageLease { owner: b"builder".to_vec(), expires_at_micros: i64::MAX });
    let stage = writers[0].transact(&[prepare]).await.remove(0).unwrap();
    assert_eq!(stage.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then);
    writers[1].catch_up().await.unwrap();
    for writer in &writers {
        let definition = writer.head().meta.table(&orders()).expect("both owners fold the stage definition");
        assert!(definition.staged_side_indexes.contains_key("orders_body"), "the stage lands on every owner on the decision basis");
        assert!(definition.side_indexes.is_empty(), "the release is held: nothing is active until coverage holds");
    }
    let retry = writers[0].transact(&[create]).await.remove(0).unwrap_err();
    assert_eq!(retry.code.name, rtdb_tx::errors::SQL_INDEX_BUILDING.name, "a retry is refused index-building while one owner lacks a section");
}

/// Both owners cover the generation (neither holds a row of the table): the same declaration activates at once, on
/// both owners, with no stage. Unrun, same guesses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_placed_sql_index_whose_every_owner_covers_it_activates_on_both_owners() {
    let (_database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let receipt = writers[0].transact(&[declare_search(&orders(), b"stage-active")]).await.remove(0).unwrap();
    assert!(!matches!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Refused { .. }));
    writers[1].catch_up().await.unwrap();
    for writer in &writers {
        let definition = writer.head().meta.table(&orders()).unwrap();
        assert!(definition.side_indexes.contains_key("orders_body") && definition.staged_side_indexes.is_empty());
    }
}
