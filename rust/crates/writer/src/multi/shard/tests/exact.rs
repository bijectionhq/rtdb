//! Exact reads at a past version across shards (SHARD-v1 §4): a root at or below the version per shard, plus its
//! stream's suffix through it from home's multiplexed log.

use std::collections::BTreeSet;

use logkeeper_contract::Lsn;
use rtdb_budget::kernel::ObjectRef;
use rtdb_fold_persisted::catalog::{ShardRoot, root_name, shard_catalog_id};
use rtdb_tx::replay::StreamIndexes;

use super::*;

/// A listed root of `shard` covering `frontier`.
fn root(shard: ShardId, frontier: Version) -> ShardRoot {
    let catalog_id = shard_catalog_id(DatabaseId([3; 32]), shard);
    let places = vec![if shard == ShardId(1) { quarter(0x40) } else { quarter(0x80) }];
    ShardRoot {
        shard, places,
        root: ObjectRef { name: root_name(catalog_id, rtdb_value::coord::Lsn(frontier.0)), digest: [7; 32] },
        frontier, through: rtdb_value::coord::Lsn(frontier.0),
    }
}

fn empty_state(database: &Database) -> TransactState {
    let head = HeadState::empty(DatabaseId([3; 32]), DbHead::genesis([1; 16]), &database.store, PageCache::new(MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    TransactState::new(head, MemoryBudget::new(1 << 24))
}

#[tokio::test]
async fn an_exact_read_across_shards_starts_each_shard_at_a_root_below_the_version_and_adds_its_stream_through_it() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let mut b = database.writer(ShardId(2), 1).await;
    let a1 = version(&a.transact(&[delete(b"a1", ONE)]).await[0]);
    let b1 = version(&b.transact(&[delete(b"b1", TWO)]).await[0]);
    let a2 = version(&a.transact(&[delete(b"a2", ONE)]).await[0]);
    let h1 = version(&home.transact(&[delete(b"h1", Place::Home)]).await[0]);
    let b2 = version(&b.transact(&[delete(b"b2", TWO)]).await[0]);
    let a3 = version(&a.transact(&[delete(b"a3", ONE)]).await[0]);
    assert!(a1 < b1 && b1 < a2 && a2 < h1 && h1 < b2 && b2 < a3);
    let v = Version(h1);

    let mut indexes = StreamIndexes::default();
    for (lsn, frame) in database.log.frames() {
        indexes.push(lsn, &frame.coordinates).unwrap();
    }
    let candidates = [root(ShardId(1), Version(a1)), root(ShardId(1), Version(a3)), root(ShardId(2), Version(0))];
    let shards = BTreeSet::from([ShardId::HOME, ShardId(1), ShardId(2)]);
    let plan = plan_exact(Version(0), &candidates, &shards, &indexes, v).unwrap();
    let versions = |part: &ExactShard| part.suffix.iter().map(|(_, version)| version.0).collect::<Vec<_>>();

    assert_eq!(plan.iter().map(|part| part.shard).collect::<Vec<_>>(), vec![ShardId::HOME, ShardId(1), ShardId(2)]);
    assert_eq!(versions(&plan[0]), vec![1, 2, h1], "home adds its own stream through v");
    assert_eq!(plan[1].root.as_ref().map(|root| root.frontier), Some(Version(a1)), "the newest root at or below v, not the one past it");
    assert_eq!(versions(&plan[1]), vec![a2, h1], "shard 1 adds its frames above its root and home's, through v");
    assert_eq!(versions(&plan[2]), vec![1, 2, b1, h1]);
    assert!(plan.iter().all(|part| part.suffix.windows(2).all(|pair| pair[0].0 < pair[1].0)), "each suffix is in log order");

    // Any node folds a shard's part from home's log: shard 2 at v holds b1, not b2.
    let (frames, globals) = exact_suffix(&*database.log, &plan[2], v).await.unwrap();
    assert_eq!(frames.iter().map(|frame| frame.version.0).collect::<Vec<_>>(), vec![b1]);
    assert_eq!(globals.iter().map(|global| global.version.0).collect::<Vec<_>>(), vec![1, 2], "the two Place records");
    let mut state = empty_state(&database);
    fold_exact(&mut state, &frames, &globals, v, ShardId(2)).await.unwrap();
    assert_eq!(state.cut().basis.position(), b1);
    assert_eq!(state.head().meta.shard_placement().owner(TWO).shard, ShardId(2));

    let error = plan_exact(Version(0), &[root(ShardId(1), Version(a3))], &BTreeSet::from([ShardId(1)]), &indexes, v).unwrap_err();
    assert_eq!(error.code, SHARD_EXACT_ROOT_MISSING, "a version below every root of the shard needs an older root of roots");
}

/// Shard 1's state at `v`, read exactly from an empty root plus its suffix in home's log.
async fn shard_one_at(database: &Database, indexes: &StreamIndexes, v: Version) -> TransactState {
    let plan = plan_exact(Version(0), &[root(ShardId(1), Version(0))], &BTreeSet::from([ShardId(1)]), indexes, v).unwrap();
    let (frames, globals) = exact_suffix(&*database.log, &plan[0], v).await.unwrap();
    let mut state = empty_state(database);
    fold_exact(&mut state, &frames, &globals, v, ShardId(1)).await.unwrap();
    state
}

#[tokio::test]
async fn an_exact_read_across_a_restore_reads_the_shard_s_undone_batches_as_never_written() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let kept = version(&one.transact(&[delete(b"a1", ONE)]).await[0]);
    let cap = one.head().cut().system_time;
    let undone = version(&one.transact(&[delete(b"a2", ONE)]).await[0]);
    let census = database.persist_empty_census(cap, &[ShardId::HOME, ShardId(1)]).await;
    // Home's global `Restored` back to shard 1's first batch; the shard writer itself never applies it here.
    let restored_entry = rtdb_history::Entry::new(vec![
        rtdb_format::schema::Framed::encode(&rtdb_history::lineage::Restored {
            cap: cap.0, position: Version(kept), at: rtdb_value::coord::Lsn(0), root: [0; 32], kept: None, scope_change: None,
            previous_marker: None,
        }).unwrap().into_untyped(),
        rtdb_format::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot { entries: census }).unwrap().into_untyped(),
    ]).unwrap();
    let restored = database.home.begin_global_sections(restored_entry).unwrap().commit().await.unwrap().through;
    assert!(kept < undone && undone < restored.0);

    let mut indexes = StreamIndexes::default();
    for (lsn, frame) in database.log.frames() {
        indexes.push(lsn, &frame.coordinates).unwrap();
    }
    assert_eq!(shard_one_at(&database, &indexes, Version(undone)).await.cut().basis.position(), undone,
        "below the restore its batch is read");
    let past = shard_one_at(&database, &indexes, restored).await;
    assert_eq!(past.cut().basis.position(), kept, "past the restore the batch in (position, at) reads as never written");
    assert_eq!(past.head().meta.shard_placement().owner(ONE).shard, ShardId(1), "the placement survives the restore");
}

#[test]
fn a_stream_index_gives_the_frames_between_two_versions_in_log_order() {
    let mut index = rtdb_tx::replay::StreamIndex::default();
    for (lsn, version) in [(3, 2), (5, 7), (6, 9), (10, 12)] {
        index.push(Lsn(lsn), Version(version)).unwrap();
    }
    let between = |after, through| index.frames_in(Version(after), Version(through)).iter().map(|(lsn, _)| lsn.0).collect::<Vec<_>>();
    assert_eq!(between(2, 9), vec![5, 6]);
    assert_eq!(between(0, 100), vec![3, 5, 6, 10]);
    assert_eq!(between(9, 11), Vec::<u64>::new());
    assert_eq!(between(12, 2), Vec::<u64>::new());
}

/// SHARD-v1 V6 at N = 2: shard 1 folds home's global records stamped at home's own versions, not at its own head, on
/// each path that folds them: its live writer, a successor replaying its stream, and an exact read from home's log. The
/// definition and the catalog change home made read as made at home's version, against which a basis home issued
/// compares, while shard 1's own cut stays below it and its head still sees the definition. (A custody revocation folds
/// through the same `apply_global`; these test writers decide without row custody, so `fold_meta::tests` cover it.)
#[tokio::test]
async fn each_fold_path_stamps_home_s_global_records_at_home_s_versions() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let own = version(&one.transact(&[delete(b"a", ONE)]).await[0]);
    version(&home.transact(&[delete(b"h", Place::Home)]).await[0]);
    let table = TableRef::new("public", "late");
    let declare = CatalogEffect::Declare { table: table.clone(), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)) };
    let declared = home.transact(&[GuardedWrite { then: declare.into(), ..delete(b"declare", Place::Home) }]).await.remove(0).unwrap();
    assert!(matches!(declared.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{declared:?}");
    let defined = declared.basis.position();
    let after = version(&home.transact(&[delete(b"after", Place::Home)]).await[0]);
    assert!(own + 1 < defined && defined < after);
    one.catch_up().await.unwrap();
    let database_id = one.head().cut().basis.database_id();
    let basis = |position| rtdb_value::coord::Cut::new(database_id, position);

    let check = |meta: &DbHead, path: &str| {
        assert_eq!(meta.head().basis, basis(own), "{path}: the shard's own cut stays");
        assert_eq!(meta.defined_at(&table), Some(basis(defined)), "{path}");
        assert_eq!(meta.changed_catalog(), Some(basis(defined)), "{path}");
        assert!(meta.table(&table).is_some(), "{path}: the shard's head sees the definition");
        assert!(meta.definition(&table, basis(defined - 1)).is_none(), "{path}: a version below home's does not");
        assert!(meta.definition(&table, basis(defined)).is_some(), "{path}");
    };
    check(&one.head().meta, "live");

    let mut indexes = StreamIndexes::default();
    for (lsn, frame) in database.log.frames() {
        indexes.push(lsn, &frame.coordinates).unwrap();
    }
    check(&shard_one_at(&database, &indexes, Version(after)).await.head().meta, "exact");

    assert_eq!(database.home.fence(ShardId(1)).await.unwrap(), 2);
    let successor = database.writer(ShardId(1), 2).await;
    check(&successor.head().meta, "replay");
}
