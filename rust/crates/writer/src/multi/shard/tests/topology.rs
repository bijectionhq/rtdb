use std::sync::Mutex;

use rtdb_budget::kernel::ObjectRef;
use rtdb_format::log_record::shard::AdoptedTail;
use rtdb_fold_persisted::catalog::{ShardRoot, root_name};
use rtdb_log::frame_header::FrameCoordinates;

use super::*;

/// A shard flush this process cannot run: it records what it was asked and refuses.
#[derive(Default)]
struct NoFlush {
    asked: Mutex<Vec<(ShardId, Version)>>,
}

const NO_FLUSH: &str = "rtdb.test/no-flush";

/// A shard flush that publishes a root reaching the version it is asked for, under the shard's catalog id, without
/// rows: what the fork protocol asks of a shard's flush.
struct RootAt;

#[async_trait::async_trait]
impl ShardFlush for RootAt {
    async fn flush(&self, writer: &mut ShardWriter, through: Version) -> Result<ShardRoot> {
        Ok(listed_root(writer.head(), writer.shard(), through))
    }
}

fn listed_root(head: &HeadState, shard: ShardId, frontier: Version) -> ShardRoot {
    let catalog_id = rtdb_fold_persisted::catalog::shard_catalog_id(head.catalog().database_id(), shard);
    ShardRoot {
        shard, places: vec![quarter(0x40)],
        root: ObjectRef { name: root_name(catalog_id, rtdb_value::coord::Lsn(frontier.0)), digest: [7; 32] },
        frontier, through: rtdb_value::coord::Lsn(frontier.0),
    }
}

#[async_trait::async_trait]
impl ShardFlush for NoFlush {
    async fn flush(&self, writer: &mut ShardWriter, through: Version) -> Result<ShardRoot> {
        self.asked.lock().unwrap().push((writer.shard(), through));
        Err(Anomaly::unsupported(NO_FLUSH, "No shard flush in this test"))
    }
}

/// The parts of a writer for `shard` under `epoch` over an empty head: the state at the newest root of a shard that
/// never flushed, whose version frontier is 0.
fn parts(database: &Database, shard: ShardId, epoch: u64) -> ShardWriterParts {
    let head = HeadState::empty(DatabaseId([3; 32]), DbHead::genesis([1; 16]), &database.store, PageCache::new(MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    ShardWriterParts {
        shard, epoch, home_epoch: HOME_EPOCH,
        durable: TransactState::new(head, MemoryBudget::new(1 << 24)),
        unpublished: UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap(),
        buffers: Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic())),
        port: Arc::clone(&database.home) as Arc<dyn ShardPort>,
        claims: Arc::new(NoClaims),
        clock: Arc::new(|| Timestamp(1_000)),
        globals_through: Version(0),
    }
}

fn prefixes(start: u8, end: u8) -> PlaceRange {
    PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([end, 0, 0, 0]) }
}

fn ok(replies: Vec<Result<Receipt>>) -> u64 {
    replies.iter().map(version).max().unwrap()
}

#[tokio::test]
async fn a_split_gives_places_to_a_new_shard_which_adopts_the_giver_s_tail_once() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let written = ok(one.transact(&[delete(b"a", ONE)]).await);

    let refused = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x30, 0x60)]).await.unwrap_err();
    assert_eq!(refused.code, TOPOLOGY_INVALID, "a split gives only places its giver owns");
    let refused = split(&database.home, &mut one, ShardId::HOME, vec![prefixes(0x40, 0x60)]).await.unwrap_err();
    assert_eq!(refused.code, TOPOLOGY_INVALID, "a split gives places to a new shard");

    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    assert!(handoff.place.0 > written);
    assert_eq!(database.home.route(ONE).shard, ShardId(2));
    let moved = one.transact(&[delete(b"b", ONE)]).await;
    let error = moved[0].as_ref().unwrap_err();
    assert_eq!(error.code, SHARD_MOVED, "the giver answers Moved for the moved places above the Place");
    assert_eq!(error.context.get("shard"), Some(&2u32.into()));
    let kept = ok(one.transact(&[delete(b"c", Place::At([0x70, 0, 0, 0]))]).await);
    assert!(kept > handoff.place.0, "the giver goes on serving the places it kept");

    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1)).unwrap();
    let adopted = adopt(&database.home, database.log.as_ref(), &handoff, &mut two, Version(0)).await.unwrap().unwrap();
    assert!(adopted.through > handoff.place);
    assert!(two.adopted(handoff.place));
    assert_eq!(two.applied_through(), Version(written), "the receiver's state is the giver's through the Place (V8)");
    assert_eq!(two.places(), vec![PlacedRange::Prefixes { start: 0x4000_0000, end: Some(0x6000_0000) }]);
    assert_eq!(adopt(&database.home, database.log.as_ref(), &handoff, &mut two, Version(0)).await.unwrap(), None,
        "Adopted is idempotent, keyed by the Place's version");

    let frames = database.log.frames();
    let (_, frame) = frames.iter().find(|(lsn, _)| *lsn == adopted.lsn).unwrap();
    assert!(matches!(frame.coordinates.stream, FrameStream::Shard { shard, epoch: 1, .. } if shard.get() == 2));
    let Record::Shard(ShardRecord::Adopted { place, from, root, tail: AdoptedTail::Reference { first, last } }) = &frame.record else {
        panic!("the receiver's frame is its Adopted: {:?}", frame.record);
    };
    assert_eq!((*place, *from, *root), (handoff.place.0, ShardId(1), None));
    assert_eq!(*last, handoff.place_lsn.0, "the reference spans the giver's tail and the Place, and copies no byte");
    assert!(*first < *last);
    assert_eq!(frames.iter().filter(|(_, frame)| matches!(frame.record, Record::Shard(ShardRecord::Adopted { .. }))).count(), 1);

    let served = ok(two.transact(&[delete(b"b", ONE)]).await);
    assert!(served > adopted.through.0, "the receiver serves the moved places");
}

#[tokio::test]
async fn a_receiver_does_not_adopt_before_the_giver_is_complete_through_the_place() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x50)]).await.unwrap();
    // A version granted to the giver below a later Place and not yet written.
    let mut early = ask(ShardId(1), 1, HOME_EPOCH);
    early.globals_through = handoff.place;
    let granted = database.home.grant(early).await.unwrap();
    let later = Handoff { place: Version(granted.grants[0].version.0 + 1), ..handoff.clone() };
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1)).unwrap();
    let refused = adopt(&database.home, database.log.as_ref(), &later, &mut two, Version(0)).await.unwrap_err();
    assert_eq!(refused.code, GIVER_INCOMPLETE);
    assert!(!two.adopted(later.place));

    let release = FrameBatch { terms: Default::default(),
        shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, frames: Vec::new(), released: vec![granted.grants[0].version],
    };
    database.home.submit(release).await.unwrap();
    assert!(database.home.complete_through(ShardId(1), later.place), "a released version is a hole (V5)");
}

#[tokio::test]
async fn a_merge_gives_a_shard_s_places_back_and_home_adopts_its_tail_before_it_ends() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let written = ok(one.transact(&[delete(b"a", ONE), delete(b"b", ONE)]).await);

    let handoff = give_back(&database.home, &mut one, &mut home).await.unwrap();
    assert_eq!((handoff.giver, handoff.receiver), (ShardId(1), ShardId::HOME));
    assert_eq!(database.home.route(ONE).shard, ShardId::HOME);
    assert!(one.places().is_empty());
    assert_eq!(one.transact(&[delete(b"c", ONE)]).await[0].as_ref().unwrap_err().code, SHARD_MOVED);

    let adopted = take_back(&database.home, database.log.as_ref(), &handoff, &one, &mut home, None).await.unwrap().unwrap();
    assert_eq!(home.applied_through(), Version(written), "home's state holds the merged shard's tail");
    assert!(home.adopted(handoff.place));
    assert_eq!(take_back(&database.home, database.log.as_ref(), &handoff, &one, &mut home, None).await.unwrap(), None,
        "each step of a merge is idempotent");
    let (_, frame) = database.log.frames().into_iter().find(|(lsn, _)| *lsn == adopted.lsn).unwrap();
    assert_eq!(frame.coordinates.stream, FrameStream::Home, "home appends its Adopted on its own stream");

    let Err(refused) = retire(database.writer(ShardId(1), 1).await, &mut one) else { panic!("a shard writer retired the root of roots") };
    assert_eq!(refused.code, TOPOLOGY_INVALID, "only home's writer keeps the root of roots");
    let ended = retire(one, &mut home).unwrap();
    assert_eq!(ended.cut().basis.position(), written);
    let served = ok(home.transact(&[delete(b"c", ONE)]).await);
    assert!(served > adopted.through.0, "home serves the merged places");
}

#[tokio::test]
async fn a_merge_into_a_home_past_the_giver_s_tail_flushes_the_giver_first() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    ok(one.transact(&[delete(b"a", ONE)]).await);
    ok(home.transact(&[delete(b"b", Place::Home)]).await);

    let handoff = give_back(&database.home, &mut one, &mut home).await.unwrap();
    let refused = take_back(&database.home, database.log.as_ref(), &handoff, &one, &mut home, None).await.unwrap_err();
    assert_eq!(refused.code, SHARD_TAIL_BELOW_HEAD, "home's live index grows only at its head");
    assert!(!home.adopted(handoff.place), "a refused adoption appends nothing");

    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    ok(one.transact(&[delete(b"a", ONE)]).await);
    ok(home.transact(&[delete(b"b", Place::Home)]).await);
    let flush = NoFlush::default();
    let refused = merge_into_home(&database.home, database.log.as_ref(), &flush, one, &mut home, None).await.err().unwrap();
    assert_eq!(refused.code, NO_FLUSH);
    let asked = flush.asked.lock().unwrap().clone();
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].0, ShardId(1), "the giver is flushed through the Place before home takes its files");
}

#[tokio::test]
async fn a_database_of_one_shard_parks_as_today_and_wakes_at_offset_zero() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    ok(home.transact(&[delete(b"a", Place::Home), delete(b"b", Place::Home)]).await);
    let merged = merge_for_park(&database.home, database.log.as_ref(), &NoFlush::default(), &mut home, Vec::new(), &[]).await.unwrap();
    assert!(merged.is_empty());
    let frames = database.log.frames();
    assert!(frames.iter().all(|(_, frame)| !matches!(frame.record, Record::Shard(_))), "no Place and no Adopted at N = 1");
    let (_, last) = frames.last().unwrap();
    assert_eq!(last.coordinates.require_aligned().unwrap(), FrameCoordinates::default());
}

#[tokio::test]
async fn a_database_of_two_shards_merges_into_home_to_park_and_wakes_at_one_shard() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    ok(one.transact(&[delete(b"a", ONE)]).await);
    let listed = ShardRoot {
        shard: ShardId(1), places: vec![quarter(0x40)],
        root: ObjectRef { name: root_name(home.head().catalog().database_id(), rtdb_value::coord::Lsn(1)), digest: [7; 32] },
        frontier: Version(1), through: rtdb_value::coord::Lsn(1),
    };
    let catalog = home.head().catalog().with_shard_roots(vec![listed.clone()]).unwrap();
    home.rebase_catalog(catalog).unwrap();

    let merged = merge_for_park(&database.home, database.log.as_ref(), &NoFlush::default(), &mut home, vec![one], &[listed]).await.unwrap();
    assert_eq!(merged.len(), 1);
    assert!(database.home.placement().ranges_of(ShardId(1)).is_empty());
    assert!(home.head().catalog().shard_roots().is_empty(), "the root of roots drops the merged shard");

    let frames = database.log.frames();
    let (_, last) = frames.last().unwrap();
    let Record::Shard(ShardRecord::Adopted { from, root, .. }) = &last.record else { panic!("home's Adopted ends the log: {:?}", last.record) };
    assert_eq!((*from, *root), (ShardId(1), Some([7; 32])), "the Adopted names the merged shard's root");
    assert!(last.coordinates.offset >= 0, "once home alone appends, its frames lie at or above their log positions");
    let map = last.coordinates.require_aligned().unwrap();
    assert_eq!(map.offset, last.coordinates.offset, "a wake reads d from the last frame");
}

#[tokio::test]
async fn a_failover_fences_the_dead_writer_and_ranks_its_successor_s_node_on_the_ring() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut old = database.writer(ShardId(1), 1).await;
    ok(old.transact(&[delete(b"a", ONE)]).await);
    let stranded = database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    assert!(!database.home.complete_through(ShardId(1), stranded));

    let nodes: Vec<String> = ["n1", "n2", "n3", "n4"].map(String::from).to_vec();
    let database_id = uuid::Uuid::from_u128(5);
    let failed = successor_node(database_id, ShardId(1), &nodes, "").unwrap().clone();
    let over = fail_over(&database.home, database_id, ShardId(1), &nodes, &failed).await.unwrap();
    assert_eq!((over.shard, over.epoch), (ShardId(1), 2));
    let node = over.node.clone().unwrap();
    assert_ne!(node, failed, "the successor runs on another node");
    let mut reversed = nodes.clone();
    reversed.reverse();
    assert_eq!(successor_node(database_id, ShardId(1), &reversed, &failed), Some(&node), "the ring chooses, not the list's order");
    assert!(database.home.complete_through(ShardId(1), stranded), "the fence voids the old epoch's unwritten versions (V5)");

    let refused = old.transact(&[delete(b"b", ONE)]).await;
    assert!(is_stale(refused[0].as_ref().unwrap_err()), "the fenced writer's work is refused for good");
    assert!(old.fenced());
    let mut successor = database.writer(ShardId(1), over.epoch).await;
    ok(successor.transact(&[delete(b"b", ONE)]).await);
    assert_eq!(fail_over(&database.home, database_id, ShardId::HOME, &nodes, &node).await.unwrap_err().code,
        rtdb_fold_persisted::history::PLACEMENT_INVALID, "home's own failover is the database's, not a shard's");
}

#[tokio::test]
async fn a_fork_of_two_shards_is_born_at_one_shard_listing_each_shard_s_root() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let c = Version(ok(one.transact(&[delete(b"a", ONE)]).await));
    let placement = database.home.placement();
    let behind = listed_root(one.head(), ShardId(1), Version(1));
    assert_eq!(shards_to_flush(&placement, &[behind.clone()], c), vec![ShardId(1)], "a root below the fork's version is flushed first");
    assert!(shards_to_flush(&placement, &[listed_root(one.head(), ShardId(1), c)], c).is_empty());

    let refused = roots_for_fork(&placement, &RootAt, &mut [], &[behind.clone()], c).await.unwrap_err();
    assert_eq!(refused.code, FORK_UNFLUSHED);
    let roots = roots_for_fork(&placement, &RootAt, std::slice::from_mut(&mut one), &[behind], c).await.unwrap();
    assert_eq!(roots.len(), 1);
    assert!(roots[0].frontier >= c, "every shard reaches the fork's version");

    let child = child_catalog(home.head().catalog(), roots.clone()).unwrap();
    assert_eq!(child.shard_roots(), &roots[..], "the child's catalog lists each parent shard's root");
    assert_eq!(child.places(), None, "the child is born at one shard, owning every place");
    assert!(database.log.frames().iter().all(|(_, frame)| !matches!(frame.record, Record::Shard(ShardRecord::Adopted { .. }))),
        "a fork appends no shard record");

    let alone = Database::new();
    let parent = alone.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let image = child_catalog(parent.head().catalog(), Vec::new()).unwrap();
    assert!(image.shard_roots().is_empty() && image.places().is_none(), "a fork of one shard is today's");
    assert!(roots_for_fork(&alone.home.placement(), &RootAt, &mut [], &[], Version(1)).await.unwrap().is_empty());
}

async fn restored(database: &Database, cap: i64, shards: &[ShardId]) -> rtdb_history::Entry {
    let census = database.persist_empty_census(Timestamp(cap), shards).await;
    rtdb_history::Entry::new(vec![
        rtdb_format::schema::Framed::encode(&rtdb_history::lineage::Restored {
            cap, position: Version(0), at: rtdb_value::coord::Lsn(0), root: [0; 32], kept: None, scope_change: None,
            previous_marker: None,
        }).unwrap().into_untyped(),
        rtdb_format::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot { entries: census }).unwrap().into_untyped(),
    ]).unwrap()
}

#[tokio::test]
async fn a_restore_of_shards_is_a_global_record_each_applies_before_a_later_version() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let mut two = database.writer(ShardId(2), 1).await;
    ok(two.transact(&[delete(b"a", TWO)]).await);

    // A shard holding unflushed rows is flushed first; when it cannot be, the record is released and nothing waits on it.
    let flush = NoFlush::default();
    let refused = restore(&database.home, &flush, std::slice::from_mut(&mut two), restored(&database, 500, &[ShardId::HOME, ShardId(1), ShardId(2)]).await).await.unwrap_err();
    assert_eq!(refused.code, NO_FLUSH);
    let granted = tokio::time::timeout(std::time::Duration::from_secs(5), database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)))
        .await.expect("a released Restored gates no grant").unwrap();
    let release = FrameBatch { terms: Default::default(),
        shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, frames: Vec::new(), released: vec![granted.grants[0].version],
    };
    database.home.submit(release).await.unwrap();
    assert_eq!(restore(&database.home, &flush, &mut [], rtdb_history::Entry::default()).await.unwrap_err().code, TOPOLOGY_INVALID);

    // Restored to a time after every batch: no shard has a row to undo, and each takes the record at its version.
    let bound = restore(&database.home, &flush, std::slice::from_mut(&mut one), restored(&database, 1_000_000_000, &[ShardId::HOME, ShardId(1), ShardId(2)]).await).await.unwrap();
    assert_eq!(one.globals_through(), bound.through, "a given writer applies the Restored at once");
    let later = ok(two.transact(&[delete(b"b", TWO)]).await);
    assert!(later > bound.through.0);
    assert!(two.globals_through() >= bound.through, "a shard applies the Restored before its next version (V6)");
}

fn declare(key: &[u8], table: &TableRef) -> GuardedWrite {
    GuardedWrite {
        then: vec![CatalogEffect::Declare { table: table.clone(), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)) }].into(),
        ..delete(key, Place::Home)
    }
}

#[tokio::test]
async fn a_restore_undoes_a_definition_an_idle_shard_applied_after_the_cap() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let written = ok(one.transact(&[delete(b"a", ONE)]).await);
    let cap = one.head().cut().system_time;

    let table = TableRef::new("public", "late");
    let declared = home.transact(&[declare(b"ddl", &table)]).await;
    let defined_at = declared[0].as_ref().unwrap().system_time;
    assert!(defined_at > cap, "the definition comes after every batch of shard 1");
    one.catch_up().await.unwrap();
    let meta = Arc::clone(&one.head().meta);
    assert!(meta.defined_at(&table).is_some(), "shard 1 applied home's definition as a global record (V6)");
    assert!(meta.definition_at(&table, cap).is_none() && meta.definition_at(&table, defined_at).is_some(),
        "the shard's replica is stamped at the time home's record took");

    // Shard 1 is idle since before the cap: it has no row to undo, but the definition it applied after the cap is undone.
    let bound = restore(&database.home, &RootAt, std::slice::from_mut(&mut one), restored(&database, cap.0, &[ShardId::HOME, ShardId(1)]).await).await.unwrap();
    assert_eq!(one.globals_through(), bound.through);
    assert_eq!(one.head().cut().basis.position(), written, "the idle shard's own rows stay");
    assert!(one.head().meta.defined_at(&table).is_none(), "the restore takes the shard's definitions back to the cap, as home's");
    assert!(one.head().meta.tables_at(Timestamp::MAX).all(|(defined, _)| defined != &table));
}

#[tokio::test]
async fn home_refuses_overloaded_the_frames_of_shards_other_than_the_laggard_past_two_u() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let ledger = TrimLedger::new(1, rtdb_value::coord::Lsn(3));
    let gate = Arc::new(TrimGate::new(Arc::clone(&database.home) as Arc<dyn ShardPort>, ledger));
    let port = Arc::clone(&gate) as Arc<dyn ShardPort>;
    let mut one = ShardWriter::open(ShardWriterParts { port: Arc::clone(&port), ..parts(&database, ShardId(1), 1) }).await.unwrap();
    let mut two = ShardWriter::open(ShardWriterParts { port, ..parts(&database, ShardId(2), 1) }).await.unwrap();

    let first = ok(one.transact(&[delete(b"a", ONE)]).await);
    assert_eq!(gate.ledger().laggard(), Some(ShardId(1)));
    assert_eq!(gate.ledger().must_flush(), vec![ShardId(1)], "a shard whose own frames exceed U is flushed");
    let refused = two.transact(&[delete(b"b", TWO)]).await;
    assert_eq!(refused[0].as_ref().unwrap_err().overload(), Some(rtdb_value::error::Overload::UnpublishedBytes),
        "past 2U a shard other than the laggard is refused");
    let again = ok(one.transact(&[delete(b"c", ONE)]).await);
    assert!(again > first, "the laggard is admitted so its flush can land");
    assert!(database.home.complete_through(ShardId(2), Version(again)), "the refused frame's version is a hole");

    let roots = gate.enforce(&RootAt, std::slice::from_mut(&mut one)).await.unwrap();
    assert_eq!(roots.iter().map(|root| root.shard).collect::<Vec<_>>(), vec![ShardId(1)]);
    let mut ledger = gate.ledger();
    assert_eq!(ledger.trim(), ledger.replay_start(ShardId(1)), "the flushed laggard counts as the log tail");
    assert_eq!(ledger.above(), 0);
    gate.commit_trim(gate.begin_trim());
    ok(two.transact(&[delete(b"b", TWO)]).await);
}

#[tokio::test]
async fn a_restore_raises_home_time_above_cap_across_live_grants_and_resume() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let mut two = database.writer(ShardId(2), 1).await;
    ok(two.transact(&[delete(b"a", TWO)]).await);

    let cap = 1_000_000_000;
    let bound = restore(&database.home, &NoFlush::default(), std::slice::from_mut(&mut one),
        restored(&database, cap, &[ShardId::HOME, ShardId(1), ShardId(2)]).await).await.unwrap();
    assert_eq!(one.head().meta.census_fold().time(), Timestamp(cap));

    let (resume, _) = HomeResume::of_frames(&database.log.frames(), DbHead::genesis([1; 16])).unwrap();
    assert_eq!(resume.last_time, Some(Timestamp(cap)));

    let after = ok(two.transact(&[delete(b"b", TWO)]).await);
    assert!(after > bound.through.0);
    assert!(two.head().cut().system_time > Timestamp(cap));
    assert_eq!(two.head().meta.census_fold().time(), two.head().cut().system_time);
}

/// SHARD-v1 §5, §8: a shard merged back into home before sleep leaves its last frame in the log, and a home resumed
/// over the log, whose `Adopted` folds the shard's tail, grants above the merged shard's last time and version.
#[tokio::test]
async fn a_resumed_home_grants_above_a_merged_shard_s_last_time() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let written = ok(one.transact(&[delete(b"a", ONE), delete(b"b", ONE)]).await);
    let last = one.head().cut().system_time;
    merge_into_home(&database.home, database.log.as_ref(), &NoFlush::default(), one, &mut home, None).await.unwrap();
    assert!(home.head().cut().system_time >= last, "home's cut time covers the adopted frames the merge folded");

    // Asleep: only home's log remains. Its `Adopted` is the last frame, and the shard's frames lie below it.
    let (resume, _) = HomeResume::of_frames(&database.log.frames(), DbHead::genesis([1; 16])).unwrap();
    assert!(resume.last_time.is_some_and(|time| time >= last), "the resume reads the merged shard's last time");
    let reseated = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    let epoch = reseated.home_epoch();
    let mut first = ask(ShardId::HOME, epoch.0, epoch);
    first.asks[0].floor = Timestamp(1);
    first.asks[0].time = TimeReq::Observed(1);
    let granted = reseated.grant(first).await.unwrap();
    assert!(granted.grants[0].version.0 > written, "the first grant lies above the merged shard's last version");
    assert!(granted.grants[0].time.unwrap() > last, "and above its last frame's time");
}

/// A shard writer under `epoch` over `head`, a state that already applied the global records through `globals`.
async fn writer_over(database: &Database, shard: ShardId, epoch: u64, head: HeadState, globals: Version) -> ShardWriter {
    ShardWriter::open(ShardWriterParts {
        durable: TransactState::new(head, MemoryBudget::new(1 << 24)), globals_through: globals, ..parts(database, shard, epoch)
    }).await.unwrap()
}

crate::multi::shard::model::matrix::shard_matrix! {
    /// N shards write the places a random placement gives them through one home log, concurrently; above N = 1 one
    /// shard fails over between two halves of the work, its fenced writer is refused for good and its successor
    /// carries on. The log, read back as the N-shard model's history (`crate::multi::shard::model::runtime::frame_record`),
    /// keeps V1, V9, V3, V4, V2 and the serial fold's answers; at N = 1 it is today's.
    async fn n_shards_write_their_own_places_through_one_home_log_and_a_successor_carries_on(topology) {
        use crate::multi::shard::model::{history::{Ack, History}, laws, rng::{Rng, component}, runtime, workload::Shape};

        let database = Database::new();
        let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
        let declared = Version(ok(home.transact(&[runtime::declare_orders()]).await));
        let seed = home.head().clone();
        for &(span, owner) in topology.placement(HOME_EPOCH.0).spans() {
            if owner.shard != ShardId::HOME { database.home.place(vec![span.range()], owner.shard, owner.epoch).await.unwrap(); }
        }
        let mut writers = std::collections::BTreeMap::from([(ShardId::HOME, home)]);
        for shard in (1..topology.shards).map(ShardId) {
            writers.insert(shard, writer_over(&database, shard, 1, seed.clone(), declared).await);
        }

        let shape = Shape { transactions: 32, localities: 6, rows: 3, max_ops: 1 };
        let writes = runtime::workload(shape, &mut Rng::of(topology.seed, component::WORKLOAD));
        let txns: Vec<_> = writes.iter().map(runtime::Write::txn).collect();
        let mut history = History {
            shards: topology.shards, seals: vec![(logkeeper_contract::Lsn(1), HOME_EPOCH.0)], ..History::default()
        };
        let mut step = 0u64;
        for (index, half) in writes.chunks(writes.len().div_ceil(2)).enumerate() {
            let mut queues: std::collections::BTreeMap<ShardId, Vec<runtime::Write>> = Default::default();
            for write in half {
                queues.entry(database.home.route(write.key().place).shard).or_default().push(*write);
                history.submitted.insert(write.txn, step);
                step += 1;
            }
            let batches: Vec<_> = writers.iter_mut().filter_map(|(shard, writer)| queues.remove(shard).map(|queue| (writer, queue))).collect();
            let answered = futures::future::join_all(batches.into_iter().map(|(writer, queue)| async move {
                let requests: Vec<GuardedWrite> = queue.iter().map(runtime::Write::request).collect();
                let replies = writer.transact(&requests).await;
                (queue, replies)
            })).await;
            for (queue, replies) in answered {
                for (write, reply) in queue.into_iter().zip(replies) {
                    let receipt = reply.unwrap_or_else(|error| panic!("{topology:?}: transaction {} failed: {error}", write.txn.0));
                    let results = write.answer(&receipt).unwrap();
                    history.acks.push(Ack { txn: write.txn, version: Version(receipt.basis.position()), results, step });
                }
            }
            step += 1;

            // Above N = 1, shard 1 fails over between the halves: its writer is fenced and its successor runs on.
            if index == 0 && topology.shards > 1 {
                let nodes: Vec<String> = ["n1", "n2", "n3"].map(String::from).to_vec();
                let over = fail_over(&database.home, uuid::Uuid::from_u128(11), ShardId(1), &nodes, "n1").await.unwrap();
                let mut old = writers.remove(&ShardId(1)).unwrap();
                let globals = old.globals_through();
                if let Some(late) = writes.iter().find(|write| database.home.route(write.key().place).shard == ShardId(1)) {
                    let refused = old.transact(&[late.request()]).await;
                    assert!(is_stale(refused[0].as_ref().unwrap_err()), "{topology:?}: the fenced writer's work is refused for good");
                }
                writers.insert(ShardId(1), writer_over(&database, ShardId(1), over.epoch, old.head().clone(), globals).await);
            }
        }

        for (lsn, frame) in database.log.frames() {
            history.log.push(runtime::frame_record(lsn, frame.coordinates, &frame.record, &frame.sections, &history.seals, &txns, step).unwrap());
        }
        assert_eq!(history.acks.len(), writes.len(), "{topology:?}: every write was answered");
        laws::check(&history).unwrap_or_else(|violation| panic!("{topology:?}: {violation}"));
        if topology.is_base_case() {
            laws::n1_is_today(&history).unwrap();
        }
    }
}
