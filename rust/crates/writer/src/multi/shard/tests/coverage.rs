//! Section coverage for generation activation (SHARD-v2 ix-guard, round-27 E4): a placed table's index generation goes
//! live only when the signed sections of every owner cover it at the one basis the decision reads. Every test here was
//! written unrun; the fixtures follow `executor.rs` (`placed`) and are marked where guessed.

use std::collections::BTreeSet;

use rtdb_fold_persisted::{catalog::Admission, persisted::{ReadKey, ReadSet, prefetch}};
use rtdb_tx::transact::Row;

use super::executor::{id_on, orders, placed, plain};
use super::*;
use crate::multi::shard::writer::{owners_owed, require_every_owner, require_peers_for, split_keys};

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
    let split = split_keys(writers[0].head(), BTreeSet::from([placed_key.clone(), home_key.clone()]), ShardId::HOME);
    assert_eq!(split[&ShardId::HOME], BTreeSet::from([placed_key.clone(), home_key.clone()]));
    assert_eq!(split[&ShardId(1)], BTreeSet::from([placed_key.clone()]), "the placed table's second owner is asked, and not for a home table");
    let owed = owners_owed(&split);
    assert_eq!(owed[&placed_key], 2, "both owners owe an answer");
    assert_eq!(owed[&home_key], 1, "home alone owes the home table's");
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
    assert_eq!(refused.code.name, crate::errors::INCOMPLETE.name, "the refusal is the retryable incomplete one");
    assert!(refused.is(&crate::errors::INCOMPLETE.kind), "a typed retryable Kind");
}

/// Without peers at N = 2, a coverage conjunction over a placed table has no way to ask the other owner: the decision
/// refuses retryably instead of passing on one owner's sections (SHARD-v2 no-peers guard). Written unrun.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coverage_check_of_a_placed_table_without_peers_refuses_at_n2() {
    let (_database, writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let keys = BTreeSet::from([coverage(&orders(), 1)]);
    let refused = require_peers_for(writers[0].head(), &keys, ShardId::HOME).unwrap_err();
    assert_eq!(refused.code.name, crate::errors::INCOMPLETE.name);
    assert!(refused.is(&crate::errors::INCOMPLETE.kind), "a typed retryable Kind");
}

/// A cross-owner read of a placed table (every shard holds `_id` keys of it) refuses the same way without peers; a
/// home table's coverage at home is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_owner_read_without_peers_refuses_at_n2_and_a_home_table_s_does_not() {
    let (_database, writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let range = ReadKey::Range { table: orders(), lo: Vec::new(), hi: Vec::new() };
    let refused = require_peers_for(writers[0].head(), &BTreeSet::from([range]), ShardId::HOME).unwrap_err();
    assert!(refused.is(&crate::errors::INCOMPLETE.kind), "a typed retryable Kind");
    require_peers_for(writers[0].head(), &BTreeSet::from([coverage(&home_table(), 2)]), ShardId::HOME).unwrap();
}
