use std::sync::Mutex;

use rtdb_value::{coord::{Lsn as RootLsn, SpaceId}, object::ObjectRef};
use rtdb_format::log_record::shard::AdoptedTail;
use rtdb_fold_persisted::catalog::{ShardRoot, root_name};
use rtdb_history::frame_header::FrameCoordinates;

use super::*;
use crate::{OwnerListing, birth_owner_databases, child_catalog};
use crate::multi::{fork::birth_listings, registered_roots::RegisteredHomeRoot};
use rtdb_fold_persisted::history::PlacedRange;
use rtdb_value::cell::CellMask;

/// The origin a fixture's kept-count state is set under (SHARD-v2 R60 P1 K2): a versioned replace by shard 0 at version 0, so
/// the head view is exactly the carries set and no own entry of the fixture is superseded.
const FIXTURE_CARRY: (u32, u64) = (0, 0);

/// A shard flush that publishes a root reaching the version it is asked for, under the shard's catalog id, without
/// rows: what the fork protocol asks of a shard's flush.
struct RootAt;

#[async_trait::async_trait]
impl ShardFlush for RootAt {
    async fn flush(&self, writer: &mut ShardWriter, through: Version) -> Result<ShardRoot> {
        Ok(listed_root(writer.head(), writer.shard(), through))
    }
}

pub(super) fn listed_root(head: &HeadState, shard: ShardId, frontier: Version) -> ShardRoot {
    let catalog_id = rtdb_fold_persisted::catalog::shard_catalog_id(head.catalog().database_id(), shard);
    ShardRoot {
        shard, places: vec![quarter(0x40)],
        root: ObjectRef { name: root_name(catalog_id, rtdb_value::coord::Lsn(frontier.0)), digest: [7; 32] },
        frontier, through: rtdb_value::coord::Lsn(frontier.0),
    }
}

/// The parts of a writer for `shard` under `epoch` over an empty head: the state at the newest root of a shard that
/// never flushed, whose version frontier is 0.
pub(super) async fn parts(database: &Database, shard: ShardId, epoch: u64) -> ShardWriterParts {
    let port = database.port(shard).await;
    let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis([1; 16]), &database.store, PageCache::new(MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    ShardWriterParts {
        shard, epoch, home_epoch: HOME_EPOCH,
        durable: TransactState::new(head, MemoryBudget::new(1 << 24)),
        unpublished: UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap(),
        buffers: Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic())),
        port,
        claims: Arc::new(NoClaims),
        clock: Arc::new(|| Timestamp(1_000)),
        globals_through: Version(0),
        family: crate::FamilyClosure::alone(),
    }
}

/// The port of `shard`, which writes its own in-memory database ([`Database::port`]).
async fn own_port(database: &Database, shard: ShardId) -> Arc<OwnLogPort> {
    database.port(shard).await;
    database.ports.lock().unwrap().get(&shard).cloned().expect("the shard's own port")
}

/// The log `shard`'s stream lives in, as its giver hands over its tail from.
pub(super) async fn own_log_of(database: &Database, shard: ShardId) -> Arc<dyn HomeLog> { own_port(database, shard).await.log() }

/// The versions an `Adopted` frame carries copied.
fn copied_versions(record: &Record) -> Vec<u64> {
    let Record::Shard(ShardRecord::Adopted { tail: AdoptedTail::Copied(copies), .. }) = record else { panic!("a copied Adopted: {record:?}") };
    copies.iter().map(|bytes| rtdb_tx::log_entry::decode_copied(bytes).unwrap().0.0).collect()
}

pub(super) const ROOMY: u64 = 16 << 20;

fn prefixes(start: u8, end: u8) -> PlaceRange {
    PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([end, 0, 0, 0]) }
}

pub(super) fn ok(replies: Vec<Result<Receipt>>) -> u64 {
    replies.iter().map(version).max().unwrap()
}

#[tokio::test]
async fn home_s_mark_commits_to_tables_declared_on_both_sides_of_the_first_place() {
    use rtdb_history::mark_fold::{TableLeaf, TrailKind, tree_of};
    use rtdb_typed::{model::TableName, submit::Mutation};
    use super::{expiring::{applied, judged, typed}, placed};

    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let before = placed::definition();
    let before_name = before.table.table_ref();
    let define = typed(&home, 1, Vec::new(), vec![Mutation::Define(before)]);
    assert!(applied(&judged(&mut home, define).await));
    let before_oid = home.head().snapshot().table_entry(&before_name).unwrap().oid;
    let place = database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    home.catch_up().await.unwrap();

    let mut after = placed::definition();
    after.table = TableName::new("app", "placed_later").unwrap();
    let after_name = after.table.table_ref();
    let define = typed(&home, 2, Vec::new(), vec![Mutation::Define(after)]);
    assert!(applied(&judged(&mut home, define).await));
    let after_oid = home.head().snapshot().table_entry(&after_name).unwrap().oid;
    let declared = home.head().cut().basis.position();

    database.home.certified_cut().await.unwrap();
    let placement = database.home.placement();
    let trail = placement.mark_fold_state().trail();
    let first = trail.values().find(|leaf| leaf.version == place.through.0).unwrap();
    assert_eq!(first.kind, TrailKind::Place);
    assert_eq!(first.tables, tree_of(&[TableLeaf { oid: before_oid }]));
    let later = trail.values().find(|leaf| leaf.version == declared).unwrap();
    assert_eq!(later.kind, TrailKind::Tables);
    let mut tables = [TableLeaf { oid: before_oid }, TableLeaf { oid: after_oid }];
    tables.sort();
    assert_eq!(later.tables, tree_of(&tables));

    let frames = database.log.frames();
    let mark = frames.iter().rev().find_map(|(_, frame)| match &frame.record {
        Record::Shard(ShardRecord::Mark { w, lease_v, lease_t, home_epoch, fold, .. }) =>
            Some((*w, *lease_v, *lease_t, *home_epoch, *fold)),
        _ => None,
    }).unwrap();
    let folded = placement.mark_fold(mark.0, mark.1, mark.2, mark.3);
    assert_eq!(folded.tables, tree_of(&tables));
    assert_eq!(folded.digest(), mark.4);
    home.catch_up().await.unwrap();
    assert_eq!(home.head().meta.shard_placement().trail_root(), placement.trail_root());
}

#[tokio::test]
async fn a_split_gives_places_to_a_new_shard_which_adopts_the_giver_s_tail_once() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let written = ok(one.transact(&[delete(b"a", ONE)]).await);

    let refused = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x30, 0x60)]).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::TOPOLOGY_INVALID, "a split gives only places its giver owns");
    let refused = split(&database.home, &mut one, ShardId::HOME, vec![prefixes(0x40, 0x60)]).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::TOPOLOGY_INVALID, "a split gives places to a new shard");

    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    assert!(handoff.place.0 > written);
    assert_eq!(database.home.route(ONE).shard, ShardId(2));
    let moved = one.transact(&[delete(b"b", ONE)]).await;
    let error = moved[0].as_ref().unwrap_err();
    assert_eq!(error.code, crate::errors::SHARD_MOVED, "the giver answers Moved for the moved places above the Place");
    assert_eq!(error.context.get("shard"), Some(&2u32.into()));
    let kept = ok(one.transact(&[delete(b"c", Place::At([0x70, 0, 0, 0]))]).await);
    assert!(kept > handoff.place.0, "the giver goes on serving the places it kept");

    let giver_log = own_log_of(&database, ShardId(1)).await;
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap();
    let adopted = adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None)
        .await.unwrap().unwrap();
    assert!(adopted.through > handoff.place);
    assert!(two.adopted(handoff.place));
    assert_eq!(two.applied_through(), Version(written), "the receiver's state is the giver's through the Place (V8)");
    assert_eq!(two.places(), vec![PlacedRange::Prefixes { start: 0x4000_0000, end: Some(0x6000_0000) }]);
    assert_eq!(adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap(), None,
        "Adopted is idempotent, keyed by the Place's version");

    let frames = database.own_frames(ShardId(2));
    let (_, frame) = frames.iter().find(|(lsn, _)| *lsn == adopted.lsn).unwrap();
    assert!(matches!(frame.coordinates.stream, FrameStream::Shard { shard, epoch: 1, .. } if shard.get() == 2));
    let Record::Shard(ShardRecord::Adopted { place, from, root, .. }) = &frame.record else {
        panic!("the receiver's frame is its Adopted: {:?}", frame.record);
    };
    assert_eq!((*place, *from, *root), (handoff.place.0, ShardId(1), None));
    assert!(copied_versions(&frame.record).contains(&written), "the giver's tail is copied into the receiver's own log");
    assert_eq!(frames.iter().filter(|(_, frame)| matches!(frame.record, Record::Shard(ShardRecord::Adopted { .. }))).count(), 1);
    assert!(!database.log.frames().iter().any(|(_, frame)| matches!(frame.record, Record::Shard(ShardRecord::Adopted { .. }))),
        "home's log holds none of the receiver's stream");

    let served = ok(two.transact(&[delete(b"b", ONE)]).await);
    assert!(served > adopted.through.0, "the receiver serves the moved places");
}

/// SHARD-v2 R60 P1 §6 (unrun): a split receiver refers to its giver's own database, through home's root of roots; a giver whose
/// stream lives in home's log, every giver of a database's first split, is referred to by nothing, so N = 1 writes no reference.
#[tokio::test]
async fn a_split_receiver_refers_to_a_giver_with_a_database_of_its_own_and_to_no_giver_in_home_s_log() {
    let database = Database::new();
    let receiver = uuid::Uuid::from_u128(0x5ec0);
    crate::multi::own::own_log::refer_to_giver(&database.home, database.databases.as_ref(), ShardId::HOME, Some(receiver)).await.unwrap();
    assert!(database.databases.references().is_empty(), "home's files are home's own collection's: no reference to home");
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let _one = database.writer(ShardId(1), 1).await;
    let _port = own_port(&database, ShardId(1)).await;
    crate::multi::own::own_log::refer_to_giver(&database.home, database.databases.as_ref(), ShardId(1), Some(receiver)).await.unwrap();
    assert_eq!(database.databases.references(), vec![(Some(receiver), shard_database(ShardId(1)))]);
}

#[tokio::test]
async fn a_receiver_does_not_adopt_before_the_giver_is_complete_through_the_place() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let giver = own_port(&database, ShardId(1)).await;
    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x50)]).await.unwrap();
    // A version granted to the giver below a later Place and not yet written.
    let mut early = ask(ShardId(1), 1, HOME_EPOCH);
    early.globals_through = handoff.place;
    let granted = giver.grant(early).await.unwrap();
    let later = Handoff { place: Version(granted.grants[0].version.0 + 1), ..handoff.clone() };
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap();
    let refused = adopt_own(&database.home, database.log.as_ref(), giver.log().as_ref(), one.head(), &later, &mut two, Version(0), ROOMY, None).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::GIVER_INCOMPLETE);
    assert!(!two.adopted(later.place));

    let release = FrameBatch { terms: Default::default(),
        shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, frames: Vec::new(), released: vec![granted.grants[0].version],
    };
    giver.submit(release).await.unwrap();
    assert!(database.home.complete_through(ShardId(1), later.place), "a released version is a hole (V5)");
}

#[tokio::test]
async fn a_merge_gives_a_shard_s_places_back_and_home_adopts_its_tail_before_it_ends() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let port = own_port(&database, ShardId(1)).await;
    let written = ok(one.transact(&[delete(b"a", ONE), delete(b"b", ONE)]).await);

    let stray = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap();
    let Err(refused) = retire(stray, &mut one) else { panic!("a shard writer retired the root of roots") };
    assert_eq!(refused.code, crate::errors::TOPOLOGY_INVALID, "only home's writer keeps the root of roots");

    let giver_root = super::listed_root(&home, one.shard());
    let merged = merge_own_into_home(&database.home, &port, database.databases.as_ref(), one, &mut home, giver_root, u64::MAX, None).await.unwrap();
    assert_eq!((merged.handoff.giver, merged.handoff.receiver), (ShardId(1), ShardId::HOME));
    assert_eq!(database.home.route(ONE).shard, ShardId::HOME);
    assert_eq!(home.applied_through(), Version(written), "home's state holds the merged shard's tail");
    assert!(home.adopted(merged.handoff.place));
    assert_eq!(merged.ended.cut().basis.position(), written);
    assert!(database.databases.live(shard_database(ShardId(1))), "the merged shard's database is retired, kept seatable until P2′ holds");
    assert_eq!(database.databases.references(), vec![(None, shard_database(ShardId(1)))],
        "home's reference to the giver's database stands before the Place, so the giver's disposal keeps what home composed (R60 P1 §6)");
    let adopted = merged.adopted.unwrap();
    let (_, frame) = database.log.frames().into_iter().find(|(lsn, _)| *lsn == adopted.lsn).unwrap();
    assert_eq!(frame.coordinates.stream, FrameStream::Home, "home appends its Adopted on its own stream");
    assert!(copied_versions(&frame.record).contains(&written), "the Adopted copies the giver's tail");
    let served = ok(home.transact(&[delete(b"c", ONE)]).await);
    assert!(served > adopted.through.0, "home serves the merged places");
}

#[tokio::test]
async fn a_merge_into_a_home_past_the_giver_s_tail_is_refused_and_a_tail_past_u_waits_for_a_flush() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let port = own_port(&database, ShardId(1)).await;
    ok(one.transact(&[delete(b"a", ONE)]).await);
    ok(home.transact(&[delete(b"b", Place::Home)]).await);
    let giver_root = super::listed_root(&home, one.shard());
    let refused = merge_own_into_home(&database.home, &port, database.databases.as_ref(), one, &mut home, giver_root, u64::MAX, None).await.err().unwrap();
    assert_eq!(refused.code, crate::errors::SHARD_TAIL_BELOW_HEAD, "home's live index grows only at its head");
    assert!(database.databases.live(shard_database(ShardId(1))), "a refused merge disposes of nothing");

    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let port = own_port(&database, ShardId(1)).await;
    ok(one.transact(&[delete(b"a", ONE)]).await);
    let giver_root = super::listed_root(&home, one.shard());
    let refused = merge_own_into_home(&database.home, &port, database.databases.as_ref(), one, &mut home, giver_root, 1, None).await.err().unwrap();
    assert_eq!(refused.code, crate::errors::SHARD_TAIL_OVER_U, "the giver flushes first where its tail is past U");
    assert!(!home.adopted(refused_place(&database)), "nothing was adopted");
}

/// The version of the newest `Place` home holds.
fn refused_place(database: &Database) -> Version { Version(database.home.placement().version()) }

#[tokio::test]
async fn a_database_of_one_shard_parks_as_today_and_wakes_at_offset_zero() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    ok(home.transact(&[delete(b"a", Place::Home), delete(b"b", Place::Home)]).await);
    parks_as_one(&database.home, &home).unwrap();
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
    let port = own_port(&database, ShardId(1)).await;
    ok(one.transact(&[delete(b"a", ONE)]).await);
    let listed = ShardRoot {
        shard: ShardId(1), places: vec![quarter(0x40)],
        root: ObjectRef { name: root_name(home.head().catalog().database_id(), rtdb_value::coord::Lsn(1)), digest: [7; 32] },
        frontier: Version(1), through: rtdb_value::coord::Lsn(1),
    };
    let catalog = home.head().catalog().with_shard_roots(vec![listed.clone()]).unwrap();
    home.rebase_catalog(catalog).unwrap();
    assert_eq!(parks_as_one(&database.home, &home).unwrap_err().code, crate::errors::TOPOLOGY_INVALID, "a shard that still owns a place parks nothing");
    // Guessed fixture: `own_port` names the shard's database in a `Stream`. A park leaves none (SHARD-v2 R46).
    assert!(database.home.placement().independent_streams().next().is_some(), "the shard's stream lives in its own database until it merges");

    let merged = merge_own_into_home(&database.home, &port, database.databases.as_ref(), one, &mut home, Some(listed), u64::MAX, None).await.unwrap();
    assert!(database.home.placement().ranges_of(ShardId(1)).is_empty());
    assert!(home.head().catalog().shard_roots().is_empty(), "the root of roots drops the merged shard");
    assert!(database.home.placement().independent_streams().next().is_none(), "a merge leaves no independent stream for a pool move to carry");
    parks_as_one(&database.home, &home).unwrap();

    let frames = database.log.frames();
    let adopted = merged.adopted.unwrap();
    let (_, frame) = frames.iter().find(|(lsn, _)| *lsn == adopted.lsn).unwrap();
    let Record::Shard(ShardRecord::Adopted { from, root, .. }) = &frame.record else { panic!("home's Adopted: {:?}", frame.record) };
    assert_eq!((*from, *root), (ShardId(1), Some([7; 32])), "the Adopted names the merged shard's root");
    let (_, last) = frames.last().unwrap();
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
    let stranded = own_port(&database, ShardId(1)).await.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    assert!(!database.home.complete_through(ShardId(1), stranded));

    let nodes: Vec<String> = ["n1", "n2", "n3", "n4"].map(String::from).to_vec();
    let database_id = uuid::Uuid::from_u128(5);
    let failed = successor_node(database_id, ShardId(1), 2, &nodes, "").unwrap().clone();
    let databases = Arc::clone(&database.databases) as Arc<dyn ShardDatabases>;
    let (over, successor_port) = fail_over_own(&database.home, Arc::clone(&databases), shard_database(ShardId(1)), ShardId(1), 1, &nodes, &failed)
        .await.unwrap();
    assert_eq!((over.shard, over.epoch), (ShardId(1), 2));
    let node = over.node.clone().unwrap();
    assert_ne!(node, failed, "the successor runs on another node");
    let mut reversed = nodes.clone();
    reversed.reverse();
    assert_eq!(successor_node(shard_database(ShardId(1)), ShardId(1), 2, &reversed, &failed), successor_node(shard_database(ShardId(1)), ShardId(1), 2, &nodes, &failed),
        "the ring chooses, not the list's order");
    assert!(database.home.complete_through(ShardId(1), stranded), "the fence voids the old epoch's unwritten versions (V5)");

    let refused = old.transact(&[delete(b"b", ONE)]).await;
    assert!(is_stale(refused[0].as_ref().unwrap_err()), "the fenced writer's work is refused for good");
    assert!(old.fenced());
    let mut successor = database.writer_on(ShardId(1), over.epoch, Arc::new(successor_port) as Arc<dyn ShardPort>).await;
    ok(successor.transact(&[delete(b"b", ONE)]).await);
    let home_over = fail_over_own(&database.home, databases, shard_database(ShardId::HOME), ShardId::HOME, 1, &nodes, &node).await.err().unwrap();
    assert_eq!(home_over.code, crate::errors::TOPOLOGY_INVALID, "home's own failover is the database's, not a shard's");
}

#[tokio::test]
async fn a_fork_below_a_shard_s_last_adopted_place_flushes_it_to_that_place() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    ok(one.transact(&[delete(b"a", ONE)]).await);
    let placement = database.home.placement();
    // GUESSED fixture: the receiver's writer adopted its Place as it opened, so the placement names it among its adopted places.
    let last = Version(placement.adopted_places(ShardId(1)).max().expect("the receiver adopted its Place"));
    let c = Version(last.0.saturating_sub(1));
    assert_eq!(crate::fork_frontier(&placement, ShardId(1), c), last, "R60 P1 §4: a fork below the last Place needs the root at it");
    assert_eq!(crate::fork_frontier(&placement, ShardId(1), Version(last.0 + 5)), Version(last.0 + 5), "and the fork's version above it");
    assert_eq!(shards_to_flush(&placement, &[listed_root(one.head(), ShardId(1), c)], c), vec![ShardId(1)],
        "a root at the fork's version but below the shard's last adopted Place is flushed first");
    assert!(shards_to_flush(&placement, &[listed_root(one.head(), ShardId(1), last)], c).is_empty());
}

#[tokio::test]
async fn a_fork_of_two_shards_is_born_at_one_shard_composing_each_owner_s_root_at_its_share() {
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
    assert_eq!(refused.code, crate::errors::FORK_UNFLUSHED);
    let roots = roots_for_fork(&placement, &RootAt, std::slice::from_mut(&mut one), &[behind], c).await.unwrap();
    assert_eq!(roots.len(), 1);
    assert!(roots[0].frontier >= c, "every shard reaches the fork's version");

    // GUESSED fixture: the owner's listing is its head, as the root `RootAt` answers installs it, at its share in P*.
    let share = CellMask::of(placement.cells_of_at(ShardId(1), placement.version()).unwrap());
    assert_eq!(share, CellMask::of(PlacedRange::from(&quarter(0x40)).cells()), "an owner's share is the cells it holds at u = w");
    let listings = vec![OwnerListing { shard: ShardId(1), root: roots[0].clone(), head: one.head().clone(), share }];
    let born = child_catalog(home.head().catalog(), &listings, SpaceId([9; 32]), RootLsn(c.0)).await.unwrap();
    assert!(born.catalog.shard_roots().is_empty(), "SHARD-v2 R60 P1 §4: the child lists no shard root; it composes each by mask");
    assert_eq!(born.catalog.places(), None, "the child is born at one shard, owning every place");
    assert!(born.catalog.pending_merges().is_empty() && born.catalog.composed_merges().is_empty(), "a birth folds no merge");
    assert!(database.log.frames().iter().all(|(_, frame)| !matches!(frame.record, Record::Shard(ShardRecord::Adopted { .. }))),
        "a fork appends no shard record");

    // R80: the child's generation floors are the maximum of every listing's register: an owner's floor above home's reaches it.
    // GUESSED fixture: the owner's floor is written into its listing's head directly, the birth point is the fork's own cut.
    {
        use rtdb_typed::generation_floor::{GenerationFloor, GenerationFloors};
        let mut raised = GenerationFloors::default();
        raised.raise([7; 32], GenerationFloor::AtLeast(4));
        let floored = one.head().clone().with_meta(std::sync::Arc::new(one.head().meta.with_generation_floors(&raised)));
        let listings = vec![OwnerListing { head: floored, ..listings[0].clone() }];
        let composed = child_catalog(home.head().catalog(), &listings, SpaceId([9; 32]), RootLsn(c.0)).await.unwrap();
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], c.0), system_time: home.head().cut().system_time };
        let root_time = home.head().cut().system_time.max(one.head().cut().system_time);
        let point = crate::BirthPoint { parent: uuid::Uuid::from_bytes([1; 16]), at: RootLsn(c.0), root: [4; 32], cut, capped: c, root_time };
        let locator = rtdb_tx::typed::placer::Locator::new(home.head(), slot_places);
        let child = crate::birth_head(home.head(), &listings, composed, &placement, &locator, point, uuid::Uuid::from_bytes([9; 16]),
            rtdb_fold_persisted::meta::HeadLimits::default()).unwrap();
        assert_eq!(child.meta.generation_floors().get(&[7; 32]), GenerationFloor::AtLeast(4), "an owner's floor reaches the child");
        assert!(home.head().meta.generation_floors().is_empty(), "home's register alone would have admitted the stale generation");
    }

    let alone = Database::new();
    let parent = alone.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let image = child_catalog(parent.head().catalog(), &[], SpaceId([9; 32]), RootLsn(1)).await.unwrap();
    assert!(image.catalog.shard_roots().is_empty() && image.catalog.places().is_none(), "a fork of one shard is today's");
    assert_eq!(image.cap_floor, Version(0));
    assert!(roots_for_fork(&alone.home.placement(), &RootAt, &mut [], &[], Version(1)).await.unwrap().is_empty());
}

#[tokio::test]
async fn placed_fork_deadlines_use_the_pinned_placement_version() -> Result<()> {
    use rtdb_fold_persisted::catalog::{catalog_id, roots::write_root};
    use rtdb_value::coord::{Cut, TimedCut};

    let database = Database::new();
    let parent = uuid::Uuid::from_bytes([1; 16]);
    let owner_db = uuid::Uuid::from_bytes([2; 16]);
    let shard = ShardId(1);
    let places = vec![quarter(0x40)];
    let at = RootLsn(7);
    let cut = |version| TimedCut { basis: Cut::new(*parent.as_bytes(), version), system_time: Timestamp(200) };
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let keys = rtdb_keys::memory::lineage_keys();
    let head = |shard, meta| HeadState::empty(catalog_id(parent, shard), meta, &database.store, cache.clone(), Default::default(), keys.clone());
    let place = |shard, places| ShardRecord::Place { places, shard, epoch: 1, seat: None };

    let parent_meta = DbHead::genesis(*parent.as_bytes())
        .fold_shard_record(&ShardRecord::Prepare { shard, database: owner_db }, 38)?
        .fold_shard_record(&ShardRecord::Stream { shard, database: owner_db }, 39)?
        .fold_shard_record(&place(shard, places.clone()), 40)?
        .fold_shard_record(&place(ShardId::HOME, vec![PlaceRange::Home]), 43)?
        .advance(cut(44))?;
    let home = head(ShardId::HOME, parent_meta.clone());
    let owner = head(shard, DbHead::genesis(*parent.as_bytes()).advance(cut(42))?);
    let owner_through = RootLsn(3);
    let frontier = Version(42);
    let (root, _) = write_root(&owner.image()?.with_frontier(frontier, owner_through), owner.catalog(), owner_through, &database.store).await?;
    let catalog = home.catalog().with_shard_roots(vec![ShardRoot { shard, places: places.clone(), root, frontier, through: owner_through }])?;
    let home = home.with_catalog(Arc::new(catalog));
    let (pinned, _) = write_root(&home.image()?.with_frontier(Version(44), at), home.catalog(), at, &database.store).await?;

    let latest = parent_meta.fold_shard_record(&place(ShardId::HOME, places), 60)?;
    let home = home.with_meta(Arc::new(latest));
    let refused = rtdb_fold_persisted::placed_roots::retained::RegisteredRetainedRoot::require(
        &database.store, parent, Lsn(at.0), pinned.digest,
    ).await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::BASIS_RETIRED);
    let registered = fixture_registration(&database.store, parent, at.0, pinned.digest).await;
    let placement = crate::BirthPlacementVersion::from_root(home.catalog(), registered).await?;
    let sources = crate::BirthDeadlineSources::of_fork(home, parent, placement, cut(42)).await?.unwrap();
    assert_eq!(sources.u, Version(43));
    assert_eq!(sources.cut, cut(42));
    assert_eq!(sources.owners[0].shard, shard);
    assert_eq!(sources.deadlines.listings[1].database, owner_db);
    Ok(())
}

#[tokio::test]
async fn birth_root_listed_fork_caps_at_the_owner_version_even_when_home_lsn_is_higher() -> Result<()> {
    use rtdb_fold_persisted::{
        catalog::{catalog_id, roots::write_root}, meta::HeadLimits, persisted::history::ForkFrom, read, sections::HistoryWindow,
    };
    use rtdb_value::{coord::{Cut, Lsn, TimedCut}, schema::Framed};

    let database = Database::new();
    let parent = uuid::Uuid::from_bytes([1; 16]);
    let child = uuid::Uuid::from_bytes([9; 16]);
    let shard = ShardId(1);
    let owner_db = uuid::Uuid::from_bytes([2; 16]);
    let places = vec![quarter(0x40)];
    let at = Lsn(40);
    let owner_through = Lsn(6);
    let frontier = Version(8);
    let cut = |version, time| TimedCut { basis: Cut::new(*parent.as_bytes(), version), system_time: Timestamp(time) };
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let keys = rtdb_keys::memory::lineage_keys();
    let head = |shard, meta| HeadState::empty(catalog_id(parent, shard), meta, &database.store, cache.clone(), Default::default(), keys.clone());
    let window = Framed::encode(&HistoryWindow { micros: 60 })?.into_untyped();
    let home = head(ShardId::HOME, DbHead::genesis(*parent.as_bytes())
        .fold_shard_record(&ShardRecord::Prepare { shard, database: owner_db }, 1)?
        .fold_shard_record(&ShardRecord::Stream { shard, database: owner_db }, 2)?
        .fold_shard_record(&ShardRecord::Place { places: places.clone(), shard, epoch: 1, seat: None }, 3)?
        .fold_control(&window, 3)?
        .advance(cut(4, 200))?);
    let owner = head(shard, DbHead::genesis(*parent.as_bytes()).advance(cut(frontier.0, 350))?);
    let image = owner.image()?.with_frontier(frontier, owner_through);
    let (root, _) = write_root(&image, owner.catalog(), owner_through, &database.store).await?;
    let catalog = home.catalog().with_shard_roots(vec![ShardRoot { shard, places, root, frontier, through: owner_through }])?;
    let home = home.with_catalog(Arc::new(catalog));
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()));

    let (home_root, _) = write_root(&home.image()?.with_frontier(Version(4), at), home.catalog(), at, &database.store).await?;
    let registered = fixture_registration(&database.store, parent, at.0, home_root.digest).await;
    let birth = crate::multi::fork::compose_listed(&home, child, ForkFrom::Head, registered, &buffers, HeadLimits::default()).await?;
    assert_eq!(birth.cut, owner.cut());
    assert_eq!(birth.head.meta.birth_root_lsn(), Some(at));
    assert_eq!(birth.head.meta.inherited_birth_version(), Some(frontier));
    assert_eq!(birth.head.meta.fork_caps()[0].at, frontier.0);
    assert_eq!(birth.at, at);
    assert!(birth.cut.system_time > home.cut().system_time);
    let as_of = TimedCut { basis: Cut::new(*child.as_bytes(), at.0), system_time: birth.cut.system_time };
    assert_eq!(birth.head.cut(), as_of);
    assert_eq!(birth.head.live().flushed().unwrap().system_time, as_of.system_time);
    assert_eq!(birth.head.catalog().fold().read_floor(), Timestamp(290));
    assert_eq!(read::read(&birth.head, None, as_of)?.cut(), as_of);
    Ok(())
}

#[tokio::test]
async fn restore_fork_and_dprime_install_home_prefix_anchors_at_home() {
    use rtdb_fold_persisted::{catalog::{BoundedCatalog, database_id, roots::write_root}, history::{AnchorChange, RestoreRecord}, meta::HeadLimits};
    use rtdb_value::{coord::{Cut, Lsn, TimedCut}, timestamp::Timestamp, unit_digest::UnitAnchorKey};

    let database = Database::new();
    let parent = uuid::Uuid::from_bytes([1; 16]);
    let top = PlaceRange::Prefixes { start: [0xff; 4], end: None };
    let cut = |version| TimedCut { basis: Cut::new(*parent.as_bytes(), version), system_time: Timestamp(version as i64) };
    let unit = UnitAnchorKey::of(&[0xff; 8]).unwrap();
    let numeric = UnitAnchorKey::of(&[0; 8]).unwrap();
    let meta = DbHead::genesis(*parent.as_bytes())
        .fold_anchor(&unit, &AnchorChange::Register { place: Place::Home }).unwrap()
        .fold_anchor(&numeric, &AnchorChange::Register { place: Place::Home }).unwrap()
        .fold_shard_record(&ShardRecord::Place { places: vec![top], shard: ShardId(1), epoch: 1, seat: None }, 1).unwrap()
        .advance(cut(2)).unwrap();
    let home = HeadState::empty(database_id(parent), meta, &database.store, PageCache::new(MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    let (_, parent_image) = write_root(&home.image().unwrap(), home.catalog(), Lsn(2), &database.store).await.unwrap();
    let home = home.with_catalog(Arc::new(parent_image));
    let assert_home = |head: &HeadState, version: Version| {
        let image = head.image().unwrap();
        assert!(image.anchor_table().rows().contains_key(&unit));
        let opened = image.head_image().unwrap().unwrap();
        assert!(opened.shard_placement().unit_scopes().anchor(&unit).is_some());
        assert_eq!(opened.shard_placement().unit_anchor_owner_at(unit, version.0).unwrap().shard, ShardId::HOME);
    };
    let restored = home.restored(RestoreRecord {
        position: 1, cap: cut(1).system_time, at: 3, through: 2, root: [7; 32], kept: None, scope_change: None, previous_marker: None,
    }).unwrap();
    assert_home(&restored, Version(3));
    let (root, _) = write_root(&restored.image().unwrap(), home.catalog(), Lsn(3), &database.store).await.unwrap();
    let keys = restored.snapshot().lineage_keys().object_names().clone();
    let installed = BoundedCatalog::install(root, Arc::clone(&database.store), keys, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
    assert!(installed.anchor_table().rows().contains_key(&unit));

    let placement = home.meta.shard_placement();
    let remote = HeadState::empty(rtdb_fold_persisted::catalog::catalog_id(parent, ShardId(1)), DbHead::genesis(*parent.as_bytes()),
        &database.store, PageCache::new(MemoryBudget::new(1 << 20)), rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    let owner = OwnerListing { shard: ShardId(1), root: listed_root(&home, ShardId(1), Version(2)),
        head: remote, share: CellMask::of(placement.cells_of_at(ShardId(1), 2).unwrap()) };
    let listings = [owner];
    let locator = rtdb_tx::typed::placer::Locator::new(&home, slot_places);
    let point = crate::BirthPoint { parent, at: RootLsn(2), root: [7; 32], cut: cut(2), capped: Version(2), root_time: cut(2).system_time };
    let fork = uuid::Uuid::from_bytes([9; 16]);
    let composed = child_catalog(home.catalog(), &listings, database_id(fork), point.at).await.unwrap();
    let fork = crate::birth_head(&home, &listings, composed, placement, &locator, point, fork, HeadLimits::default()).unwrap();
    let successor = crate::multi::loss::home_loss::successor_head(&home, &listings, placement, &locator,
        point, uuid::Uuid::from_bytes([10; 16]), HeadLimits::default()).await.unwrap();
    for child in [fork, successor] {
        assert_home(&child, Version(2));
        let (root, _) = write_root(&child.image().unwrap(), child.catalog(), Lsn(2), &database.store).await.unwrap();
        let keys = child.snapshot().lineage_keys().object_names().clone();
        let installed = BoundedCatalog::install(root, Arc::clone(&database.store), keys, PageCache::new(MemoryBudget::new(1 << 20))).await.unwrap();
        assert!(installed.anchor_table().rows().contains_key(&unit));
        assert!(!installed.anchor_table().rows().contains_key(&numeric));
        assert!(child.meta.shard_placement().unit_scopes().anchor(&numeric).is_none());
        let placed = child.meta.fold_shard_record(&ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0xff; 4], end: None }], shard: ShardId(1), epoch: 1, seat: None,
        }, 3).unwrap();
        assert_eq!(placed.shard_placement().unit_anchor_owner_at(unit, 3).unwrap().shard, ShardId::HOME);
    }
}

#[tokio::test]
async fn a_fork_child_s_catalog_at_one_shard_is_the_parent_s_image_byte_for_byte() {
    let alone = Database::new();
    let parent = alone.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let listings = Vec::new();
    assert!(listings.is_empty(), "a database of one shard has no owner but home");
    let image = child_catalog(parent.head().catalog(), &listings, SpaceId([9; 32]), RootLsn(1)).await.unwrap().catalog;
    assert_eq!(image.top_digest().unwrap(), parent.head().catalog().top_digest().unwrap(),
        "N = 1: the child's catalog is the parent's image, byte for byte (R60 §8)");
    assert!(!image.writes_masked_format().unwrap() && image.pending_merges().is_empty() && image.composed_merges().is_empty()
        && !image.holds_masked_files(), "N = 1: a never-placed child never composes or masks (R60 P1 §8, BYTES)");
    assert!(birth_owner_databases(&alone.home.placement()).is_empty(), "N = 1: a birth references no owner database (§6)");
}

#[tokio::test]
async fn a_birth_lists_every_p_star_owner_and_refuses_one_whose_root_falls_short() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let one = database.writer(ShardId(1), 1).await;
    let c = Version(1);
    let placement = database.home.placement();
    assert!(!birth_owner_databases(&placement).is_empty(), "the child references every owner database of the parent (§6)");

    // GUESSED fixture: a root of shard 2, which P* does not place (a merged giver's last root), and shard 1's root below its frontier.
    let merged = ShardRoot { shard: ShardId(2), places: vec![quarter(0xc0)], ..listed_root(one.head(), ShardId(1), c) };
    async fn home_listing(database: &Database, home: &HeadState, roots: Vec<ShardRoot>, at: RootLsn) -> RegisteredHomeRoot {
        use rtdb_fold_persisted::catalog::{database_id, roots::write_root};
        let parent = uuid::Uuid::from_bytes([1; 16]);
        let catalog = home.image().unwrap().with_catalog_id(database_id(parent)).with_shard_roots(roots).unwrap();
        let (root, _) = write_root(&catalog, &catalog, at, &database.store).await.unwrap();
        let registered = fixture_registration(&database.store, parent, at.0, root.digest).await;
        RegisteredHomeRoot::open(&catalog, registered).await.unwrap()
    }
    let registered = home_listing(&database, home.head(), vec![merged], RootLsn(10)).await;
    let refused = birth_listings(home.head(), &registered, &placement, c).await.err().expect("a merged owner is refused");
    assert_eq!(refused.code, crate::errors::FORK_UNFLUSHED, "a P* owner with no listed root is refused; another shard's root stands for none");
    let behind = ShardRoot { frontier: Version(0), ..listed_root(one.head(), ShardId(1), c) };
    let registered = home_listing(&database, home.head(), vec![behind], RootLsn(11)).await;
    let refused = birth_listings(home.head(), &registered, &placement, c).await.err().expect("an owner behind the cut is refused");
    assert_eq!(refused.code, crate::errors::FORK_UNFLUSHED, "every P* owner lists a root at or above its fork frontier");
    let registered = home_listing(&database, home.head(), vec![], RootLsn(12)).await;
    let refused = birth_listings(home.head(), &registered, &placement, c).await.err().expect("a missing owner is refused");
    assert_eq!(refused.code, crate::errors::FORK_UNFLUSHED, "a placed owner with no listed root is refused");
}

pub(super) async fn restore_with_fixture(database: &Database, writers: &mut [ShardWriter], entry: rtdb_history::Entry) -> Result<Bound> {
    let root = fixture_registration(&database.store, uuid::Uuid::from_bytes([1; 16]), 0, [0; 32]).await;
    crate::multi::fork::restore(&database.home, writers, root, entry).await
}

async fn restored(database: &Database, cap: i64, position: Version, shards: &[ShardId]) -> rtdb_history::Entry {
    let census = database.persist_empty_census(Timestamp(cap), shards).await;
    rtdb_history::Entry::new(vec![
        rtdb_value::schema::Framed::encode(&rtdb_history::lineage::Restored {
            cap, position, at: rtdb_value::coord::Lsn(0), root: [0; 32], kept: None, scope_change: None,
            previous_marker: None,
        }).unwrap().into_untyped(),
        rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot { entries: census }).unwrap().into_untyped(),
    ]).unwrap()
}

#[tokio::test]
async fn registered_roots_restore_refuses_a_registered_digest_for_another_position() {
    let database = Database::new();
    let predecessor = fixture_registration(&database.store, uuid::Uuid::from_bytes([1; 16]), 1, [0; 32]).await;
    let entry = restored(&database, 500, Version(0), &[ShardId::HOME]).await;
    let before = database.log.frames().len();
    let error = crate::multi::fork::restore(&database.home, &mut [], predecessor, entry).await.unwrap_err();
    assert_eq!(error.code, rtdb_fold_persisted::errors::BASIS_RETIRED);
    assert_eq!(database.log.frames().len(), before);
}

#[tokio::test]
async fn a_restore_of_shards_is_a_global_record_each_applies_before_a_later_version() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let mut two = database.writer(ShardId(2), 1).await;
    ok(two.transact(&[delete(b"a", TWO)]).await);

    // SHARD-v2 R60 A2: a shard holding rows above the cut is refused before any record is begun, so nothing waits on it.
    let refused = restore_with_fixture(&database, std::slice::from_mut(&mut two), restored(&database, 500, Version(0), &[ShardId::HOME, ShardId(1), ShardId(2)]).await).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::RESTORE_UNFLUSHED);
    let granted = tokio::time::timeout(std::time::Duration::from_secs(5), own_port(&database, ShardId(1)).await.grant(ask(ShardId(1), 1, HOME_EPOCH)))
        .await.expect("a released Restored gates no grant").unwrap();
    let release = FrameBatch { terms: Default::default(),
        shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, frames: Vec::new(), released: vec![granted.grants[0].version],
    };
    own_port(&database, ShardId(1)).await.submit(release).await.unwrap();
    assert_eq!(restore_with_fixture(&database, &mut [], rtdb_history::Entry::default()).await.unwrap_err().code, crate::errors::TOPOLOGY_INVALID);

    // Restored to a time after every batch: no shard has a row to undo, and each takes the record at its version.
    let bound = restore_with_fixture(&database, std::slice::from_mut(&mut one), restored(&database, 1_000_000_000, Version(u64::from(u32::MAX)), &[ShardId::HOME, ShardId(1), ShardId(2)]).await).await.unwrap();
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
async fn an_owner_folds_a_published_bulk_mask_before_acknowledging_a_restore() {
    use rtdb_fold_persisted::ledger::erase_ledger::{BulkImport, EraseLedger};

    let database = Database::new();
    let shard = ShardId(1);
    database.home.place(vec![quarter(0x40)], shard, 1).await.unwrap();
    let mut owner = database.writer(shard, 1).await;
    let issuer = uuid::Uuid::from_u128(0xa6);
    let (family, marks) = super::executor::family_over(&database, issuer, &[issuer]).await;
    owner.with_family(family);
    let ledger = EraseLedger::new(Arc::clone(&database.store), database.store.as_ref().clone(), "test".into(), issuer, Some(marks));
    let unit = [5; 32];
    ledger.write_bulk(database.store.as_ref(), BulkImport {
        position: 14, id: [7; 32], t_e: Timestamp(60), erase_by: Timestamp(95), scope: vec![issuer], shards: Vec::new(),
        inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT, digests: &[unit], excluded: &[], edep_stamp: None,
    }).await.unwrap();
    ledger.publish_and_mark(14).await.unwrap();
    assert!(!owner.held_erasures().closes(&unit));

    let at = owner.head().cut().basis.version();
    let entry = restored(&database, 500, at, &[ShardId::HOME, shard]).await;
    let bound = restore_with_fixture(&database, std::slice::from_mut(&mut owner), entry).await.unwrap();
    assert!(owner.held_erasures().closes(&unit));
    let admitted = crate::admit_owner(owner.head(), owner.held_erasures());
    assert!(admitted.snapshot().lineage_erasures().closes(&unit));
    assert_eq!(owner.globals_through(), bound.through);
    assert!(database.home.unacknowledged(bound.through).is_empty());
}

#[tokio::test]
async fn named_global_stream_reopens_at_the_restore_marker_without_a_home_batch() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let key = b"installed-program".to_vec();
    let keys = std::collections::BTreeSet::from([key.clone()]);
    let request = super::expiring::typed(&home, 20, Vec::new(), vec![
        rtdb_typed::submit::Mutation::SetGlobal { key: key.clone(), value_digest: [8; 32] },
    ]);
    let written = home.run(&[request]).await.remove(0).unwrap();
    let before = home.reader().named_global_changes(&keys, Version(0), None).await.unwrap().cursor;
    one.catch_up().await.unwrap();
    let kept = one.transact(&[delete(b"kept", ONE)]).await.remove(0).unwrap();
    // A Home-only restore participant leaves its own batch below the cut, but must still expose the new marker.
    let entry = restored(&database, kept.system_time.0, kept.basis.version(), &[ShardId::HOME, ShardId(1)]).await;
    let bound = restore_with_fixture(&database, std::slice::from_mut(&mut home), entry).await.unwrap();
    assert_eq!(home.head().cut().basis.version(), written.basis.version());
    let reader = home.reader();
    let error = reader.named_global_changes(&keys, Version(0), Some(before)).await.unwrap_err();
    assert_eq!(error.kind, rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::IncarnationChanged));
    let reopened = reader.named_global_changes(&keys, Version(0), None).await.unwrap();
    assert_eq!(reopened.cursor.position, bound.through);
    assert_eq!(reopened.cursor.incarnation.marker, bound.through);
    assert_eq!(home.head().meta.named_generation(&key, reopened.cursor.position), Some(written.basis.version()));
    assert!(reopened.changes.is_empty());

    let request = super::expiring::typed(&home, 21, Vec::new(), vec![
        rtdb_typed::submit::Mutation::SetGlobal { key: key.clone(), value_digest: [9; 32] },
    ]);
    let next = home.run(&[request]).await.remove(0).unwrap();
    let page = reader.named_global_changes(&keys, Version(0), Some(reopened.cursor)).await.unwrap();
    assert_eq!(page.changes, [rtdb_typed::submit::global_changes::Change { generation: next.basis.version(), key }]);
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
    let bound = restore_with_fixture(&database, std::slice::from_mut(&mut one), restored(&database, cap.0, Version(written), &[ShardId::HOME, ShardId(1)]).await).await.unwrap();
    assert_eq!(one.globals_through(), bound.through);
    assert_eq!(one.head().cut().basis.position(), written, "the idle shard's own rows stay");
    assert!(one.head().meta.defined_at(&table).is_none(), "the restore takes the shard's definitions back to the cap, as home's");
    assert!(one.head().meta.tables_at(Timestamp::MAX).all(|(defined, _)| defined != &table));
}

#[tokio::test]
async fn a_shard_over_u_flushes_and_no_shard_is_refused_for_another_s_frames() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let one_gate = Arc::new(UnpublishedGate::new(database.port(ShardId(1)).await, 1));
    let two_gate = Arc::new(UnpublishedGate::new(database.port(ShardId(2)).await, 1 << 40));
    let mut one = ShardWriter::open(ShardWriterParts { port: Arc::clone(&one_gate) as Arc<dyn ShardPort>, ..parts(&database, ShardId(1), 1).await }).await.unwrap();
    let mut two = ShardWriter::open(ShardWriterParts { port: Arc::clone(&two_gate) as Arc<dyn ShardPort>, ..parts(&database, ShardId(2), 1).await }).await.unwrap();

    ok(one.transact(&[delete(b"a", ONE)]).await);
    assert!(one_gate.must_flush(), "a shard whose own frames exceed U is flushed");
    ok(two.transact(&[delete(b"b", TWO)]).await);
    assert!(!two_gate.must_flush(), "another shard's bytes do not enter its count (V10)");
    ok(one.transact(&[delete(b"c", ONE)]).await);

    let (_, last) = one.last_frame().expect("the shard noted its last frame");
    one_gate.rooted_at(rtdb_value::coord::Lsn(last.0));
    assert!(!one_gate.must_flush(), "the flushed shard's frames are all below its root");
    assert_eq!(one_gate.account().above(), 0);
    ok(two.transact(&[delete(b"d", TWO)]).await);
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
    let bound = restore_with_fixture(&database, std::slice::from_mut(&mut one),
        restored(&database, cap, Version(u64::from(u32::MAX)), &[ShardId::HOME, ShardId(1), ShardId(2)]).await).await.unwrap();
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
    let port = own_port(&database, ShardId(1)).await;
    let written = ok(one.transact(&[delete(b"a", ONE), delete(b"b", ONE)]).await);
    let last = one.head().cut().system_time;
    let giver_root = super::listed_root(&home, one.shard());
    merge_own_into_home(&database.home, &port, database.databases.as_ref(), one, &mut home, giver_root, u64::MAX, None).await.unwrap();
    assert!(home.head().cut().system_time >= last, "home's cut time covers the adopted frames the merge folded");

    // Asleep: only home's log remains. Its `Adopted` carries the shard's frames copied.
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

/// A merge that crashed between its `Place` and its `Adopted` rolls forward when repeated (SHARD-v2 R60 P1 §3): the repeat
/// adopts the tail above the giver's listed root, composes at its `Adopted`, and retires the giver's database, kept undisposed and
/// seatable until P2′ holds (SHARD-v2 R60 P1 §4).
/// GUESSED fixture (unrun): that the receiver's base root is listed in home's root of roots once the split adopted.
#[tokio::test]
async fn an_own_merge_crashed_between_its_place_and_its_adopted_rolls_forward_when_repeated() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let port = own_port(&database, ShardId(1)).await;
    let written = ok(one.transact(&[delete(b"a", ONE)]).await);
    let giver_root = super::listed_root(&home, ShardId(1)).expect("the receiver's root is listed");

    let handoff = give_back(&database.home, &mut one, &mut home).await.unwrap();
    assert_eq!(crate::merged_at(&database.home.placement(), ShardId(1)), None);
    assert!(!home.adopted(handoff.place) && !home.composed(handoff.place), "the crash point: the Place alone is durable");
    assert!(home.head().catalog().pending_merges().contains_key(&handoff.place), "home's catalog holds the merge pending");
    assert!(database.databases.live(shard_database(ShardId(1))));

    let merged = crate::multi::own::own_log::finish_merge_own(
        &database.home, &port, one, &mut home, giver_root, u64::MAX, handoff.clone(), None, None).await.unwrap();
    assert!(home.composed(handoff.place), "the repeat composes the giver's root at its Adopted");
    assert!(home.head().catalog().pending_merges().is_empty());
    assert!(merged.adopted.is_some(), "and appends the one Adopted");
    assert_eq!(home.applied_through(), Version(written), "every row is readable from home");
    assert!(database.databases.live(shard_database(ShardId(1))),
        "the giver's database is retired, not disposed of: it is kept seatable until P2′ holds (R60 P1 §4)");
    assert!(database.home.placement().merged_stream(shard_database(ShardId(1))).is_some_and(|merged| merged.ended().is_some()),
        "the placement records the finished merge that retired it");
    let placement = database.home.placement();
    let reopened = rtdb_fold_persisted::history::ShardPlacement::decode_placement(&placement.encode_placement().unwrap()).unwrap();
    assert_eq!(reopened.changes(0, reopened.version()), placement.changes(0, placement.version()));
    assert_eq!(crate::merged_at(&reopened, ShardId(1)), Some(handoff.place));
}

// A row's deadline slot is part of the state of the place the row lies at, so it moves with the place (SHARD-v2 R12,
// SHARD-v1 V8). Typed places lie at home today, so these tests locate each typed row name at a place of their own.

/// The places the tests' typed rows lie at: `moved` in the prefixes a split gives away, `kept` and `ended` in the giver's
/// quarter outside them, and every other name at home.
pub(super) fn slot_places(_: &HeadState, _: &TableRef, name: &[u8]) -> Place {
    match name {
        b"moved" => ONE,
        b"kept" => Place::At([0x70, 0, 0, 0]),
        b"ended" => Place::At([0x60, 0, 0, 0]),
        _ => Place::Home,
    }
}

fn slot_row(name: &[u8]) -> rtdb_history::row_deadline::RowAddress {
    rtdb_history::row_deadline::RowAddress { table: TableRef::new("public", "seats"), row_key: rtdb_value::place::row_key(name, b"id") }
}

fn armed_slots(at_micros: i64, event: u128) -> rtdb_history::row_deadline::Slots {
    let mut slots = rtdb_history::row_deadline::Slots::default();
    slots.edit("ready", rtdb_history::row_deadline::Edit::Set { at_micros }, || uuid::Uuid::from_u128(event)).unwrap();
    slots
}

/// Every place there is: what the tests read a database's slots, and seed them, through.
fn everywhere() -> crate::MovedPlaces {
    // A head that places no table: `slot_places` ignores the head and the table, as every seam of these tests does.
    let store: Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
    let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis([1; 16]), &store, PageCache::new(MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    crate::MovedPlaces::new(
        &[PlaceRange::Home, PlaceRange::Prefixes { start: [0; 4], end: None }],
        rtdb_tx::typed::placer::Locator::new(&head, slot_places),
    )
}

/// Makes the slots `log`'s database holds exactly `rows`, each armed at the time given.
async fn seeded(log: &dyn HomeLog, rows: &[(&[u8], i64, u128)]) {
    let slots = rows.iter().map(|&(name, at, event)| (slot_row(name), armed_slots(at, event))).collect();
    log.adopt_slots(&everywhere(), slots, Default::default()).await.unwrap();
}

/// The armed time of each row's slot `log`'s database holds, by row key.
async fn slots_of(log: &dyn HomeLog) -> std::collections::BTreeMap<Vec<u8>, i64> {
    log.moved_slots(&everywhere()).await.unwrap().into_iter()
        .flat_map(|(row, slots)| slots.armed().map(|(_, armed)| (row.row_key.clone(), armed.at_micros)).collect::<Vec<_>>())
        .collect()
}

#[tokio::test]
async fn a_split_carries_the_deadline_slots_of_the_moved_places_to_the_receiver_and_only_those() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    seeded(giver_log.as_ref(), &[(b"moved", 10, 1), (b"kept", 20, 2)]).await;

    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);
    let receiver_log = own_log_of(&database, ShardId(2)).await;
    assert!(slots_of(receiver_log.as_ref()).await.is_empty(), "the receiver holds no slot before it adopts");

    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap().unwrap();
    assert_eq!(
        slots_of(receiver_log.as_ref()).await,
        std::collections::BTreeMap::from([(slot_row(b"moved").row_key, 10)]),
        "the receiver's state for the moved places equals the giver's, deadline slots included (V8), and no other",
    );

    // Adopted once per Place: asked again, the handoff changes nothing, even where the receiver re-armed the slot since.
    seeded(receiver_log.as_ref(), &[(b"moved", 77, 1)]).await;
    assert_eq!(adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap(), None);
    assert_eq!(slots_of(receiver_log.as_ref()).await, std::collections::BTreeMap::from([(slot_row(b"moved").row_key, 77)]));
    assert!(slots_of(giver_log.as_ref()).await.contains_key(&slot_row(b"kept").row_key), "the giver keeps the slots of the places it keeps");
}

fn expiry(name: &[u8], at_micros: i64) -> rtdb_fold_persisted::row_deadlines::ExpiryDeadline {
    rtdb_fold_persisted::row_deadlines::ExpiryDeadline::row(slot_row(name), at_micros)
}

/// Every automatic expiry `log`'s database's index holds.
async fn expiries_of(log: &dyn HomeLog) -> crate::HandedExpiries { log.moved_expiries(&everywhere()).await.unwrap() }

#[tokio::test]
async fn a_split_carries_the_moved_cells_automatic_expiries_to_the_receiver_and_the_giver_releases_them_once() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let linked = rtdb_fold_persisted::row_deadlines::ExpiryDeadline {
        escrow: Some(rtdb_fold_persisted::row_deadlines::EscrowDeadline {
            cell: rtdb_value::cell::Cell::At(0x4000_0000_0000_0001),
            account: rtdb_typed::escrow::AccountId { issuer: [1; 32], account: [2; 32] },
            generation: 1, reservation: [3; 32], role_bound: [4; 32], authored: 7, bound: Vec::new(),
        }),
        ..expiry(b"kept", 30)
    };
    giver_log.stage_automatic_expiries(vec![rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits::adopting([
        expiry(b"moved", 10), expiry(b"moved", 40), expiry(b"kept", 20), linked.clone(),
    ])]).await.unwrap();

    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);
    let receiver_log = own_log_of(&database, ShardId(2)).await;
    assert!(expiries_of(receiver_log.as_ref()).await.is_empty(), "the receiver holds no expiry before the handoff");

    two.carry_slots(giver_log.as_ref(), handoff.place, &handoff.places).await.unwrap();
    let moved = crate::HandedExpiries::from([expiry(b"moved", 10), expiry(b"moved", 40), linked]);
    assert_eq!(expiries_of(receiver_log.as_ref()).await, moved, "the moved cells' automatic expiries travel with their slots, by cell (R69, R57)");
    assert_eq!(receiver_log.next_automatic_expiry().await.unwrap(), Some(rtdb_value::timestamp::Timestamp(10)), "the receiver arms from its own index's minimum");
    assert_eq!(expiries_of(giver_log.as_ref()).await, crate::HandedExpiries::from([expiry(b"kept", 20)]),
        "the giver released what it handed over, and keeps the expiries of the cells it keeps");

    // Repeated after the giver's release, as a handoff that crashed before its `Adopted` is: the receiver keeps what it adopted.
    two.carry_slots(giver_log.as_ref(), handoff.place, &handoff.places).await.unwrap();
    assert_eq!(expiries_of(receiver_log.as_ref()).await, moved, "a repeated handoff adopts nothing new and loses nothing");
    assert_eq!(expiries_of(giver_log.as_ref()).await, crate::HandedExpiries::from([expiry(b"kept", 20)]));
}

/// A giver whose slots a fire changes under the handoff: it answers `script` in turn, then the last answer for ever
/// (SHARD-v2 R63). Fixture: the scripted slot values are guesses, `armed_slots(at, event)`.
struct FiringGiver {
    inner: Arc<dyn HomeLog>,
    script: Vec<crate::DeadlineSlots>,
    reads: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl HomeLog for FiringGiver {
    fn next(&self) -> logkeeper_contract::Lsn { self.inner.next() }

    async fn version_ceiling(&self) -> Result<Option<Version>> { self.inner.version_ceiling().await }

    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> { self.inner.raise_version_ceiling(ceiling).await }
    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> { self.inner.append(frames).await }
    async fn moved_slots(&self, _: &crate::MovedPlaces) -> Result<crate::DeadlineSlots> {
        let read = self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(self.script[read.min(self.script.len() - 1)].clone())
    }
}

#[tokio::test]
async fn a_handoff_binds_the_givers_slot_snapshot_so_a_fire_after_it_is_taken_again_and_never_lost() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);
    let receiver_log = own_log_of(&database, ShardId(2)).await;

    let armed = || crate::DeadlineSlots::from([(slot_row(b"moved"), armed_slots(10, 1))]);
    let fired = || crate::DeadlineSlots::from([(slot_row(b"moved"), armed_slots(10, 1)), (slot_row(b"other"), armed_slots(30, 2))]);
    // The first snapshot is overtaken by a fire; the second is the giver's final state.
    let giver = FiringGiver { inner: giver_log.clone(), script: vec![armed(), fired(), fired(), fired()], reads: Default::default() };
    two.carry_slots(&giver, handoff.place, &handoff.places).await.unwrap();
    assert_eq!(giver.reads.load(std::sync::atomic::Ordering::SeqCst), 4, "two snapshots, each read again after the receiver held it");
    assert_eq!(slots_of(receiver_log.as_ref()).await, std::collections::BTreeMap::from([(slot_row(b"moved").row_key, 10), (slot_row(b"other").row_key, 30)]),
        "the receiver holds the snapshot the giver still showed, not the one a fire overtook");

    // A giver that changes under every snapshot is refused retryably, and the receiver was never told it had adopted.
    let restless = FiringGiver {
        inner: giver_log, reads: Default::default(),
        script: (0..16).map(|at| crate::DeadlineSlots::from([(slot_row(b"moved"), armed_slots(at, 1))])).collect(),
    };
    let refused = two.carry_slots(&restless, handoff.place, &handoff.places).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::HANDOFF_SLOTS_RACED);
    assert!(!two.adopted(handoff.place));
}

#[tokio::test]
async fn a_merge_brings_the_giver_s_slots_home_over_the_stale_copy_home_kept_and_clears_a_row_the_giver_ended() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await.with_typed_places(slot_places);
    let one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let port = own_port(&database, ShardId(1)).await;
    // Home gave these places away earlier and kept what it held: shard 1 re-armed `moved` and ended `ended` since.
    seeded(database.log.as_ref(), &[(b"moved", 10, 1), (b"ended", 11, 3), (b"home", 30, 4)]).await;
    seeded(port.log().as_ref(), &[(b"moved", 99, 5)]).await;

    let giver_root = super::listed_root(&home, one.shard());
    let merged = merge_own_into_home(&database.home, &port, database.databases.as_ref(), one, &mut home, giver_root, u64::MAX, None).await.unwrap();
    assert!(merged.adopted.is_some());
    assert_eq!(
        slots_of(database.log.as_ref()).await,
        std::collections::BTreeMap::from([(slot_row(b"moved").row_key, 99), (slot_row(b"home").row_key, 30)]),
        "home's state for the merged places is the giver's: the re-armed slot replaces the stale one, the ended one is gone, home's own stays",
    );
}

#[tokio::test]
async fn a_receiver_whose_database_holds_no_deadline_store_refuses_the_slots_it_cannot_hold() {
    // A log that settles no deadlines takes none quietly and refuses what it cannot hold: a handoff never drops a slot.
    struct Bare;
    #[async_trait::async_trait]
    impl HomeLog for Bare {
        fn next(&self) -> logkeeper_contract::Lsn { logkeeper_contract::Lsn(1) }
        async fn append(&self, _: Vec<LoggedFrame>) -> Result<HomeAppended> { unreachable!("no append in this test") }
    }
    let bare = Bare;
    bare.adopt_slots(&everywhere(), Default::default(), Default::default()).await.unwrap();
    let refused = bare.adopt_slots(&everywhere(), [(slot_row(b"moved"), armed_slots(1, 1))].into(), Default::default()).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::ROW_DEADLINE_TIMER);
}

// A router generation is a place's, not a shard's (SHARD-v2 ix-routers, I3): only the place's current owner stages or
// activates one, behind its own epoch and seat, and the generations of a place follow it through a split. Typed places lie
// at home today, so these tests locate the router place `alpha` at `ONE`.

use rtdb_index::generation::{Coverage, RouterGenerationId, RouterScope};
use rtdb_tx::typed::routers::{RouterChange, RouterCommit, RouterTraining};

fn router_places(_: &HeadState, _: &TableRef, name: &[u8]) -> Place {
    if name == b"alpha" { ONE } else { Place::Home }
}

fn kept_places(_: &HeadState, _: &TableRef, name: &[u8]) -> Place {
    if name == b"kept" { Place::At([0x70, 0, 0, 0]) } else { ONE }
}

fn router_scope(place: &[u8]) -> RouterScope {
    RouterScope { table: TableRef::new("app", "items"), projection: [1; 32], table_generation: 0, place: place.to_vec() }
}

fn covered() -> Coverage { Coverage { segments: 0, built: 0 } }

/// Orders `change` on `writer` planned against its own head and the ledgers it reads now.
async fn router_change(writer: &mut ShardWriter, change: RouterChange) -> Result<Receipt> {
    let planned = writer.plan_routers().await?;
    writer.commit_router(planned, RouterCommit { basis: writer.router_basis(), change }).await
}

async fn stage_router(writer: &mut ShardWriter, place: &[u8]) -> Result<Receipt> {
    let training = RouterTraining { model: vec![1], units: Default::default() };
    router_change(writer, RouterChange::Stage { scope: router_scope(place), training }).await
}

fn generation_staged_by(staged: &Receipt, place: &[u8]) -> RouterGenerationId {
    RouterGenerationId { scope: router_scope(place), staged_at: Version(staged.basis.position()) }
}

#[tokio::test]
async fn a_stale_owner_is_refused_the_stage_and_the_activation_of_a_place_it_gave_away() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(router_places);
    let staged = stage_router(&mut one, b"alpha").await.unwrap();
    let refused = stage_router(&mut one, b"beta").await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::SHARD_STALE, "a place home owns is not shard 1's to stage");

    split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let id = generation_staged_by(&staged, b"alpha");
    let stage = stage_router(&mut one, b"alpha").await.unwrap_err();
    let activate = router_change(&mut one, RouterChange::Activate { id, coverage: covered() }).await.unwrap_err();
    assert_eq!((stage.code, activate.code), (rtdb_writer::errors::SHARD_STALE, rtdb_writer::errors::SHARD_STALE),
        "the giver no longer owns the place, so it neither stages nor activates a generation of it");
}

#[tokio::test]
async fn a_seat_taken_over_at_a_later_epoch_refuses_the_old_seat_its_router_changes() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut old = database.writer(ShardId(1), 1).await.with_typed_places(router_places);
    database.home.bar_owner_epoch(ShardId(1), 1).await.unwrap();
    assert_eq!(database.home.fence(ShardId(1), 1, None).await.unwrap(), 2);
    let refused = stage_router(&mut old, b"alpha").await.unwrap_err();
    assert!(is_stale(&refused), "the old epoch's grant is refused for good: {refused:?}");
    assert!(old.fenced());

    let mut successor = database.writer(ShardId(1), 2).await.with_typed_places(router_places);
    stage_router(&mut successor, b"alpha").await.unwrap();
}

#[tokio::test]
async fn a_router_stage_retried_under_the_same_plan_answers_the_one_receipt() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(router_places);
    let planned = one.plan_routers().await.unwrap();
    let request = RouterCommit {
        basis: one.router_basis(),
        change: RouterChange::Stage { scope: router_scope(b"alpha"), training: RouterTraining { model: vec![1], units: Default::default() } },
    };
    let staged = one.commit_router(planned.clone(), request.clone()).await.unwrap();
    let retried = one.commit_router(planned, request).await.unwrap();
    assert_eq!(staged.basis, retried.basis);
    assert!(retried.replayed);
}

#[tokio::test]
async fn a_generation_follows_its_place_through_a_split_and_only_the_receiver_may_activate_it() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(router_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let staged = stage_router(&mut one, b"alpha").await.unwrap();
    let id = generation_staged_by(&staged, b"alpha");

    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(router_places);
    assert!(two.held_router_generations().await.unwrap().is_empty(), "a receiver holds nothing of the place before it adopts it");

    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap().unwrap();
    let held = two.held_router_generations().await.unwrap();
    assert_eq!(held.iter().map(|(generation, _)| generation.id().clone()).collect::<Vec<_>>(), [id.clone()],
        "the receiver holds the generation of the place it was given");
    router_change(&mut two, RouterChange::Activate { id: id.clone(), coverage: covered() }).await.unwrap();
    let refused = router_change(&mut one, RouterChange::Activate { id, coverage: covered() }).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::SHARD_STALE, "the giver kept its copy of the rows and none of the place");
}

// SHARD-v2 ix-routers, b69ed7c605 at N > 1: the exact-cosine calibration of an activated generation is measured and published at
// the place's owner, through its router port under its own epoch, and moves with the place. The fixtures are guesses (written
// unrun): the model is trained over 512 two-dimensional vectors as the unsharded writer's test does.

use rtdb_tx::typed::routers::{RouterCalibrationCommit, RouterSample};
use rtdb_index::router::{RouterCalibration, RouterModel};

fn trained_model() -> (RouterTraining, RouterModel, Vec<[f32; 2]>) {
    let vectors: Vec<[f32; 2]> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
    let units = std::collections::BTreeSet::from([[2u8; 32]]);
    let samples: Vec<_> = vectors.iter().map(|components| RouterSample { components, units: &units }).collect();
    let training = RouterTraining::fit(2, &samples).unwrap().unwrap();
    let model = RouterModel::decode(&training.model).unwrap();
    (training, model, vectors)
}

/// Stages and activates the generation of `place` on `writer`, trained over the fixture's vectors.
async fn activated_router(writer: &mut ShardWriter, place: &[u8]) -> (RouterGenerationId, Receipt) {
    let (training, ..) = trained_model();
    let staged = router_change(writer, RouterChange::Stage { scope: router_scope(place), training }).await.unwrap();
    let id = generation_staged_by(&staged, place);
    let activated = router_change(writer, RouterChange::Activate { id: id.clone(), coverage: covered() }).await.unwrap();
    (id, activated)
}

/// The calibration of `id` measured at the activation cut `activated`, ordered on `writer`.
fn calibration_of(id: &RouterGenerationId, activated: &Receipt) -> (RouterCalibrationCommit, RouterCalibration) {
    let (_, model, vectors) = trained_model();
    let inputs: Vec<&[f32]> = vectors.iter().map(|vector| vector.as_slice()).collect();
    let calibration = RouterCalibration::measure(&model, activated.basis.version(), &inputs).unwrap();
    let commit = RouterCalibrationCommit {
        basis: activated.basis, id: id.clone(), calibration: calibration.clone(), units: std::collections::BTreeSet::from([[3u8; 32]]),
    };
    (commit, calibration)
}

async fn calibrate(writer: &mut ShardWriter, commit: RouterCalibrationCommit) -> Result<Receipt> {
    let planned = writer.plan_routers().await?;
    writer.commit_router_calibration(planned, commit).await
}

#[tokio::test]
async fn activation_on_a_non_home_owner_commits_its_calibration_there_and_only_the_owner_may() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(router_places);
    let (id, activated) = activated_router(&mut one, b"alpha").await;
    assert!(one.calibration_due(), "an activation the owner ordered makes its calibration pass due");
    let (commit, calibration) = calibration_of(&id, &activated);
    let published = calibrate(&mut one, commit.clone()).await.unwrap();
    assert!(published.basis.position() > activated.basis.position(), "the calibration is ordered on the owner's own stream");
    assert!(calibrate(&mut one, commit.clone()).await.unwrap().replayed, "a retry under the same plan answers the one receipt");
    let routers = one.committed_routers().await.unwrap();
    assert_eq!(routers.iter().map(|router| router.calibration.clone()).collect::<Vec<_>>(), [Some(calibration)],
        "the owner's head holds the calibration of the generation it activated");

    // Home owns no part of `alpha`: its router port refuses the calibration of a place another shard owns.
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await.with_typed_places(router_places);
    let refused = calibrate(&mut home, commit).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::SHARD_STALE);
}

#[tokio::test]
async fn a_calibration_follows_its_place_through_a_split_and_the_giver_may_no_longer_publish_one() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(router_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let (id, activated) = activated_router(&mut one, b"alpha").await;
    let (commit, calibration) = calibration_of(&id, &activated);
    calibrate(&mut one, commit.clone()).await.unwrap();

    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(router_places);
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap().unwrap();
    let routers = two.committed_routers().await.unwrap();
    assert_eq!(routers.iter().map(|router| router.calibration.clone()).collect::<Vec<_>>(), [Some(calibration)],
        "the receiver holds the calibration with the generation it was given");
    let (giver_db, receiver_db) = (one.head().cut().basis.database_id(), two.head().cut().basis.database_id());
    assert!(routers[0].calibrated_by(giver_db) && !routers[0].calibrated_by(receiver_db),
        "the copied calibration names the giver's database: it only seeds the receiver (SHARD-v2 R57 §3)");
    assert!(two.calibration_due(), "an adopted place makes the receiver's calibration pass due again");
    // GUESS (unrun): the place holds no vector rows, so the receiver's measurement is the empty one `measure` gives under two samples.
    assert!(two.calibrate_routers(&|| false).await.unwrap(), "the receiver measures its own calibration on its own rows");
    let routers = two.committed_routers().await.unwrap();
    assert!(routers[0].calibrated_by(receiver_db), "the receiver's own calibration replaced the seed");
    assert!(!two.calibrate_routers(&|| false).await.unwrap(), "nothing is left to calibrate: the receiver publishes none twice");
    assert!(!two.calibration_due(), "a pass that found nothing clears the flag");
    let refused = calibrate(&mut one, commit).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::SHARD_STALE, "the giver no longer owns the place, so it publishes no calibration of it");
}

#[tokio::test]
async fn a_generation_of_a_place_the_giver_keeps_stays_with_it_through_a_split() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(kept_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let kept = stage_router(&mut one, b"kept").await.unwrap();
    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(kept_places);
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap().unwrap();
    assert!(two.held_router_generations().await.unwrap().is_empty(), "the receiver holds no generation of a place it was not given");
    router_change(&mut one, RouterChange::Activate { id: generation_staged_by(&kept, b"kept"), coverage: covered() }).await.unwrap();
}

#[tokio::test]
async fn a_shard_reports_retirement_only_of_what_its_stream_ordered_and_a_shard_holding_nothing_reports_after_the_erase() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(router_places);
    let staged = stage_router(&mut one, b"alpha").await.unwrap();
    let id = generation_staged_by(&staged, b"alpha");
    let model = one.held_router_generations().await.unwrap().remove(0).1;
    let tainted = router_change(&mut one, RouterChange::Taint { id }).await.unwrap();
    let erased_at = Version(tainted.basis.position());

    // The model's stored row still stands: the shard cannot report a retirement the purge has not made true.
    let refused = one.retire_routers(erased_at, &std::collections::BTreeSet::from([model])).await.unwrap_err();
    assert_eq!(refused.code, rtdb_index::errors::STAGED_INDEX_UNCOVERED);

    // A shard that holds no copy reports once it applied the erase, and not before.
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut two = database.writer(ShardId(2), 1).await;
    let pending = two.retire_routers(erased_at, &std::collections::BTreeSet::from([model])).await.unwrap_err();
    assert_eq!(pending.code, rtdb_index::errors::STAGED_INDEX_UNCOVERED, "a shard that has not applied the erase owes its report");
}

fn two_places(_: &HeadState, _: &TableRef, _: &[u8]) -> Place { Place::At([0x80, 0, 0, 0]) }

#[tokio::test]
async fn a_shard_reports_its_own_witness_naming_the_database_its_stream_lives_in() {
    let database = Database::new();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut two = database.writer(ShardId(2), 1).await.with_typed_places(two_places);
    let (stream, model) = (uuid::Uuid::from_u128(0x77), rtdb_value::id::Iid([7; 16]));
    let models = std::collections::BTreeSet::from([model]);
    let erased_at = two.applied_through();
    let pending = two.router_witnesses(stream, erased_at, &models).await.unwrap_err();
    assert_eq!(pending.code, rtdb_index::errors::STAGED_INDEX_UNCOVERED, "a shard that has not applied the erase owes its report");

    stage_router(&mut two, b"alpha").await.unwrap();
    let applied = two.applied_through();
    let witnesses = two.router_witnesses(stream, erased_at, &models).await.unwrap();
    assert_eq!(witnesses, std::collections::BTreeSet::from([
        rtdb_index::generation::RouterRetirement { database: *stream.as_bytes(), model, retired_at: applied },
    ]), "a shard holding no copy of the model witnesses its own database at the version it applied above the erase");
}

/// SHARD-v2 ix-guard (R28): a shard confirms the totals an erase kept under its own stream database once it applied the
/// erase, and a shard that has not owes its confirmation retryably. An erase that kept none owes nothing.
#[tokio::test]
async fn a_shard_confirms_the_kept_totals_of_an_erase_under_the_database_its_stream_lives_in() {
    use rtdb_index::kept_total::KeptTotalIdentity;
    let database = Database::new();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut two = database.writer(ShardId(2), 1).await.with_typed_places(two_places);
    let (issuer, stream) = ([1; 16], uuid::Uuid::from_u128(0x77));
    let total = KeptTotalIdentity {
        database: issuer, table: rtdb_value::id::TableRef::new("app", "events"), index: "total".into(), generation: 2, projection: [3; 32],
    };
    let carried = std::collections::BTreeSet::from([total.clone()]);
    let erased_at = two.applied_through();
    let pending = two.kept_total_witnesses(stream, erased_at, &carried).await.unwrap_err();
    assert_eq!(pending.code, rtdb_writer::errors::KEPT_TOTAL_UNCONFIRMED, "a shard that has not applied the erase owes its confirmation");
    assert!(two.kept_total_witnesses(stream, erased_at, &Default::default()).await.unwrap().is_empty(), "an erase that kept no total owes none");

    stage_router(&mut two, b"alpha").await.unwrap();
    assert!(two.applied_through() > erased_at);
    let confirmed = two.kept_total_witnesses(stream, erased_at, &carried).await.unwrap();
    assert_eq!(confirmed, std::collections::BTreeSet::from([KeptTotalIdentity { database: *stream.as_bytes(), ..total }]),
        "the shard names its own database, the one its stream lives in, for each total the erase kept");
}

/// A kept-total carry is part of the state of the place it lies at, so it moves with the place from the giver's head, its
/// root and its tail alike (SHARD-v2 ix-guard, R28, SHARD-v1 V8): a giver whose log was trimmed past the erase leaves no
/// frame for the receiver to replay, and the receiver's carry for the moved places still equals the giver's.
#[tokio::test]
async fn a_split_carries_the_kept_totals_of_the_moved_places_though_the_givers_log_was_trimmed_past_the_erase() {
    use rtdb_fold_persisted::history::KeptCarries;
    use rtdb_value::timestamp::Timestamp;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    // The erase that counted these lies below the giver's root: no frame of its log holds it, so a replay of the tail finds none.
    let key = rtdb_index::section::SectionKey { table: TableRef::new("app", "items"), identity: [7; 32], generation: 1 };
    let at = |place: &[u8]| (key.clone(), place.to_vec(), (Timestamp(100), 1));
    let giver_holds: KeptCarries = KeptCarries::from([(at(b"moved"), 3), (at(b"kept"), 1)]);
    let head = one.head().clone();
    let meta = head.meta.with_handed_carries(|_, _| true, FIXTURE_CARRY, &giver_holds).unwrap();
    one.rebase(head.with_meta(std::sync::Arc::new(meta))).unwrap();
    assert_eq!(one.head().meta.moved_carries(|_, _| true), giver_holds);

    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);
    assert!(two.head().meta.moved_carries(|_, _| true).is_empty(), "the receiver holds no carry before it adopts");

    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap().unwrap();
    assert_eq!(
        two.head().meta.moved_carries(|_, _| true), KeptCarries::from([(at(b"moved"), 3)]),
        "the receiver's carry for the moved places equals the giver's, and no other place's",
    );
    assert_eq!(two.head().meta.kept_erased_total(&key, b"moved", (Timestamp(100), 1), Timestamp::MAX).unwrap().count, 3,
        "a purge reads the moved place's total at its new owner");
    assert_eq!(one.head().meta.moved_carries(|_, _| true), giver_holds, "the giver keeps what it held");

    // Keyed by the Place: asked again, the handoff changes nothing, even where the receiver's count moved since.
    let changed = KeptCarries::from([(at(b"moved"), 9)]);
    let head = two.head().clone();
    let meta = head.meta.with_handed_carries(|_, _| true, FIXTURE_CARRY, &changed).unwrap();
    two.rebase(head.with_meta(std::sync::Arc::new(meta))).unwrap();
    two.carry_kept_totals(one.head(), handoff.place, &[prefixes(0x40, 0x60)]).unwrap();
    assert_eq!(two.head().meta.moved_carries(|_, _| true), changed);
}

/// SHARD-v2 R38, R45: an answer guard's exact total sums the signed kept-count partial of each owner of a place at the one pinned
/// predecessor, listed once, and never a partial a non-owner still shows (a giver's remnant). (Fixture guessed, unrun: shard 1 owns
/// `moved` by `slot_places`, home owns `other`.)
#[tokio::test]
async fn an_answer_guards_kept_total_sums_the_partials_of_the_places_owners_only() {
    use rtdb_fold_persisted::history::KeptCarries;
    use rtdb_tx::transact::OwnerKept;
    use crate::owner::writer::OwnerPartials;
    use rtdb_value::timestamp::Timestamp;
    fn hold(writer: &mut ShardWriter, carries: &KeptCarries) {
        let head = writer.head().clone();
        let meta = head.meta.with_handed_carries(|_, _| true, FIXTURE_CARRY, carries).unwrap();
        writer.rebase(head.with_meta(std::sync::Arc::new(meta))).unwrap();
    }
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await.with_typed_places(slot_places);
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    one.catch_up().await.unwrap();
    let key = rtdb_index::section::SectionKey { table: TableRef::new("app", "items"), identity: [7; 32], generation: 1 };
    let at = |place: &[u8], time: i64, version| (key.clone(), place.to_vec(), (Timestamp(time), version));
    // Home shows a stale partial of `moved`, which shard 1 owns at the cut, and holds `other`'s own.
    hold(&mut home, &KeptCarries::from([(at(b"moved", 100, 1), 7), (at(b"other", 100, 1), 2)]));
    hold(&mut one, &KeptCarries::from([(at(b"moved", 100, 1), 3), (at(b"moved", 100, 2), 4)]));
    let before = one.head().cut().basis.version();
    let partials = OwnerPartials {
        heads: vec![(ShardId::HOME, home.head().clone()), (ShardId(1), one.head().clone())],
        placement: database.home.placement(),
        locator: rtdb_tx::typed::placer::Locator::new(home.head(), slot_places),
        before,
    };
    let through = (Timestamp(100), 2);
    assert_eq!(partials.places(&key, through), vec![b"moved".to_vec(), b"other".to_vec()], "each place is listed once");
    assert_eq!(partials.timeline(&key, b"moved", through).unwrap(), vec![(Timestamp(100), 7)],
        "the owner's partial alone: a non-owner's remnant is never summed");
    assert_eq!(partials.timeline(&key, b"other", through).unwrap(), vec![(Timestamp(100), 2)]);
    assert_eq!(partials.timeline(&key, b"moved", (Timestamp(100), 1)).unwrap(), vec![(Timestamp(100), 3)], "the later admission at the same time is excluded");
}

/// A receiver holds nothing before the `Place` that names it (`require_placed`), carries included.
#[tokio::test]
async fn a_receiver_holds_no_carry_before_its_place() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let mut three = ShardWriter::new(parts(&database, ShardId(3), 1).await).unwrap().with_typed_places(slot_places);
    let refused = three.carry_kept_totals(one.head(), Version(1), &[prefixes(0x40, 0x60)]).unwrap_err();
    assert_eq!(refused.code, crate::errors::TOPOLOGY_INVALID, "no carry is written before the Place");
}

/// R80: the receiver of a split joins the giver's generation floor register before its `Adopted`, by maximum: a floor the giver
/// raised (here directly in its head, as a raise or an exact purge it folded below its root would leave it) refuses the stale
/// generation at the receiver, the receiver's own higher floor stands, and a repeat of the carry changes nothing.
/// (Fixture guessed, unrun: the floors are written into the giver's head directly rather than by a folded raise.)
#[tokio::test]
async fn a_split_carries_the_givers_generation_floors_to_the_receiver() {
    use rtdb_typed::generation_floor::{GenerationFloor, GenerationFloors};
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let mut raised = GenerationFloors::default();
    raised.raise([7; 32], GenerationFloor::AtLeast(8));
    raised.raise([8; 32], GenerationFloor::AtLeast(2));
    let head = one.head().clone();
    one.rebase(head.clone().with_meta(std::sync::Arc::new(head.meta.with_generation_floors(&raised)))).unwrap();

    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);
    let mut own = GenerationFloors::default();
    own.raise([8; 32], GenerationFloor::AtLeast(5));
    let head = two.head().clone();
    two.rebase(head.clone().with_meta(std::sync::Arc::new(head.meta.with_generation_floors(&own)))).unwrap();

    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap().unwrap();
    let floors = two.head().meta.generation_floors().clone();
    assert_eq!(floors.get(&[7; 32]), GenerationFloor::AtLeast(8), "the giver's floor reaches the receiver");
    assert!(!floors.get(&[7; 32]).admits(7), "the receiver refuses a generation below the carried floor");
    assert!(floors.get(&[7; 32]).admits(8), "the at-floor successor is admitted");
    assert_eq!(floors.get(&[8; 32]), GenerationFloor::AtLeast(5), "the receiver's own higher floor stands: the join is a maximum");
    assert_eq!(one.head().meta.generation_floors(), &raised, "the giver keeps its register");

    // Keyed by the Place: once adopted, a repeat carries nothing.
    assert!(!two.carry_kept_totals(one.head(), handoff.place, &[prefixes(0x40, 0x60)]).unwrap());
    assert_eq!(two.head().meta.generation_floors(), &floors);
}

/// SHARD-v2 R85: a split moves the exact Total clearance contributions of the moved rows from the giver's owner image to the
/// receiver's before its `Adopted`, expiry and unit attachments with them: the giver stops counting them at the `Place`, and
/// afterwards the two owners' answers sum to the one owner's.
/// (Fixture guessed, unrun: the giver's image is recorded directly; iids `0x50…` lie in the moved range, `0x70…` stay with it.)
#[tokio::test]
async fn a_split_moves_the_exact_total_clearance_contributions_to_the_receiver() {
    use rtdb_index::{projection::VersionId, section::{SectionKey, Sign, SignedEntry, Summary}, total::clearance::{ClearanceIndex, GroupSupport}};
    use rtdb_value::{id::{KEY_PLACE_COLUMN, PlacementClass}, index_key::ordered_place, labels::ReaderScopeToken, timestamp::Timestamp};
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let table = TableRef::new("app", "charges");
    let declared = [(table.clone(), PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() })].into();
    let declare = |head: &HeadState| head.with_declared_placements(&declared).unwrap();
    one.rebase(declare(one.head())).unwrap();

    let key = SectionKey { table: table.clone(), identity: [2; 32], generation: 1 };
    let token = ReaderScopeToken([3; 32]);
    let mut image = ClearanceIndex::default();
    for (first, expires) in [(0x50u8, 50i64), (0x70, i64::MAX)] {
        for slot in [vec![0], [vec![1], token.0.to_vec()].concat()] {
            image.section_mut(key.clone()).apply(&SignedEntry {
                key: [ordered_place(b"group"), slot].concat(),
                version: VersionId { iid: [first; 16], system_from: 1, version: 1, ordinal: 0 },
                at: 1, time: 1, sign: Sign::Plus,
                payload: [[first; 32].as_slice(), expires.to_be_bytes().as_slice()].concat(),
                summary: Summary { rows: 1, length: 0, sums: Vec::new() },
            }).unwrap();
        }
    }
    let head = one.head().clone();
    let mut meta = head.meta.as_ref().clone();
    meta.record_total_clearance(image, None);
    one.rebase(head.with_meta(std::sync::Arc::new(meta))).unwrap();
    let support = |head: &HeadState, at: i64| head.meta.total_clearance().section(&key)
        .map(|section| section.support(b"group", token, Timestamp(at)));
    assert_eq!(support(one.head(), 2), Some(GroupSupport { presence: 2, support: 2 }));

    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    assert_eq!(support(one.head(), 2), Some(GroupSupport { presence: 1, support: 1 }), "the giver stops counting the moved row at the Place");
    assert!(one.head().meta.handed_total_clearance(handoff.place.0).is_some(), "the moved contributions are handed under the Place");

    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);
    two.rebase(declare(two.head())).unwrap();
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap().unwrap();
    assert_eq!(support(two.head(), 2), Some(GroupSupport { presence: 1, support: 1 }), "the receiver counts the moved row once");
    assert_eq!(support(two.head(), 60), Some(GroupSupport::default()), "with its expiry instant");
    let mut closed = two.head().meta.total_clearance().clone();
    closed.close_unit(&[0x50; 32]).unwrap();
    assert_eq!(closed.section(&key).unwrap().support(b"group", token, Timestamp(2)), GroupSupport::default(), "and its unit attachment");
    // Keyed by the Place: a repeat installs nothing twice.
    two.carry_kept_totals(one.head(), handoff.place, &[prefixes(0x40, 0x60)]).unwrap();
    assert_eq!(support(two.head(), 2), Some(GroupSupport { presence: 1, support: 1 }));
}

/// R86: a witness that names a dynamic place family is pinned at every owner of its window: the current owners and the giver of a
/// `Place` inside it, which no longer owns any cell. A window with no `Place` holds the current owners alone.
/// (Fixture guessed, unrun: the readers map is empty, as `owners_across` reads only the placement map.)
#[tokio::test]
async fn a_dynamic_family_witness_pins_every_owner_of_its_window() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let since = Version(database.home.placement().version());
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x80)]).await.unwrap();
    let reads = crate::ShardReads {
        readers: Default::default(), placement: database.home.placement(), born: Default::default(), certificate_logs: None, reaction_deadlines: None,
        family: crate::FamilyClosure::alone(),
    };
    assert!(!reads.every_shard().contains(&ShardId(1)), "the giver owns no cell after the Place");
    assert_eq!(reads.owners_across(since, handoff.place).unwrap(), std::collections::BTreeSet::from([ShardId::HOME, ShardId(1), ShardId(2)]),
        "a witness minted before the Place holds the giver, whose history its family may read");
    assert_eq!(reads.owners_across(handoff.place, handoff.place).unwrap(), reads.every_shard());
}

/// SHARD-v2 R85: a receiver whose giver handed nothing under the `Place` (its image was unavailable, or it reopened) holds no
/// clearance section after the carry, rather than an image missing the moved rows: it fails closed. (Fixture guessed, unrun.)
#[tokio::test]
async fn a_receiver_without_the_givers_handed_clearance_fails_closed() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);
    // The giver's head as a reopened giver holds it: nothing handed.
    let mut reopened = one.head().meta.as_ref().clone();
    reopened.release_handed_total_clearance(handoff.place.0);
    let reopened = one.head().clone().with_meta(std::sync::Arc::new(reopened));
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), &reopened, &handoff, &mut two, Version(0), ROOMY, None).await.unwrap().unwrap();
    assert!(two.head().meta.total_clearance().keys().next().is_none(), "the reception stays owed: no section answers");
    assert!(two.head().meta.maintained_total_clearance().keys().next().is_none());
}

/// What a flush saw in the head it published: the carries it held, and whether the `Place` at `place` was adopted yet.
struct SnapshotFlush {
    place: Version,
    seen: Mutex<Vec<(rtdb_fold_persisted::history::KeptCarries, bool)>>,
    events: Option<Arc<Mutex<Vec<String>>>>,
}

#[async_trait::async_trait]
impl ShardFlush for SnapshotFlush {
    async fn flush(&self, writer: &mut ShardWriter, through: Version) -> Result<ShardRoot> {
        let carries = writer.head().meta.moved_carries(|_, _| true);
        if let Some(events) = &self.events {
            events.lock().unwrap().push(format!("flush {}", carries.len()));
        }
        self.seen.lock().unwrap().push((carries, writer.adopted(self.place)));
        Ok(listed_root(writer.head(), writer.shard(), through))
    }
}

/// Shard databases that note each disposal in the order events happened, beside the flushes.
struct JournalDatabases<'a> {
    inner: &'a dyn crate::ShardDatabases,
    events: Arc<Mutex<Vec<String>>>,
}

impl crate::HeldParts for JournalDatabases<'_> {
    fn held(&self, database: uuid::Uuid) -> Option<rtdb_unit_store::held_answers::HeldAnswers> { self.inner.held(database) }
}

#[async_trait::async_trait]
impl crate::ShardDatabases for JournalDatabases<'_> {
    async fn create(&self, database: uuid::Uuid) -> Result<Arc<dyn HomeLog>> { self.inner.create(database).await }
    async fn take_over(&self, database: uuid::Uuid) -> Result<Arc<dyn HomeLog>> { self.inner.take_over(database).await }
    async fn dispose(&self, database: uuid::Uuid) -> Result<()> {
        self.events.lock().unwrap().push("dispose".to_owned());
        self.inner.dispose(database).await
    }
    async fn reader(&self, database: uuid::Uuid) -> Result<Arc<dyn HomeLog>> { self.inner.reader(database).await }
    async fn retained_floor(&self, database: uuid::Uuid) -> Result<Version> { self.inner.retained_floor(database).await }
    async fn reference(&self, referrer: Option<uuid::Uuid>, owner: uuid::Uuid) -> Result<()> { self.inner.reference(referrer, owner).await }
}

/// The carries a giver holds below its root, as its head holds them: the places `moved` and `kept` of `slot_places`.
fn giver_carries() -> rtdb_fold_persisted::history::KeptCarries {
    let key = rtdb_index::section::SectionKey { table: TableRef::new("app", "items"), identity: [7; 32], generation: 1 };
    rtdb_fold_persisted::history::KeptCarries::from([
        ((key.clone(), b"moved".to_vec(), (Timestamp(100), 1)), 3), ((key, b"kept".to_vec(), (Timestamp(100), 1)), 1),
    ])
}

fn with_carries(writer: &mut ShardWriter, carries: &rtdb_fold_persisted::history::KeptCarries) {
    let head = writer.head().clone();
    let meta = head.meta.with_handed_carries(|_, _| true, FIXTURE_CARRY, carries).unwrap();
    writer.rebase(head.with_meta(Arc::new(meta))).unwrap();
}

/// SHARD-v2 ix-guard (R28): a receiver's carries are in the root it publishes before its `Adopted` is appended, so a crash
/// between the two keeps them, and the handoff run again over the same giver finds the same carries and changes none.
#[tokio::test]
async fn the_carries_are_published_before_the_receivers_adopted_so_a_crash_between_keeps_them() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    with_carries(&mut one, &giver_carries());
    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);

    let complete = database.home.complete_through(handoff.giver, handoff.place);
    let (_, carried) = crate::multi::own::own_log::stage_adoption(
        complete, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, &rtdb_writer::plane::NamedFloors::none(),
    ).await.unwrap();
    assert!(carried, "the moved places hold carries");
    let flush = SnapshotFlush { place: handoff.place, seen: Mutex::new(Vec::new()), events: None };
    assert!(two.publish_carries(Some(&flush), carried).await.unwrap());
    let moved = rtdb_fold_persisted::history::KeptCarries::from_iter(giver_carries().into_iter().filter(|((_, place, _), _)| place == b"moved"));
    assert_eq!(*flush.seen.lock().unwrap(), vec![(moved.clone(), false)],
        "the root published before the Adopted holds exactly the moved places' carries");
    assert!(!two.adopted(handoff.place), "the receiver crashes here: nothing has appended its Adopted yet");

    // The repeat after the crash stages the same handoff again and changes no carry, then appends the Adopted.
    let (again, carried) = crate::multi::own::own_log::stage_adoption(
        complete, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, &rtdb_writer::plane::NamedFloors::none(),
    ).await.unwrap();
    assert!(carried);
    assert_eq!(two.head().meta.moved_carries(|_, _| true), moved);
    two.append_adopted(handoff.place, handoff.giver, None, again).await.unwrap().unwrap();
    assert_eq!(two.head().meta.moved_carries(|_, _| true), moved);
    let unpublished = two.publish_carries(None, true).await.unwrap();
    assert!(unpublished, "a caller with no flush has nothing to publish");
}

/// R76: a receiver keeps every named history hold of the database as a durable floor of its own before its `Adopted`, so a moved
/// place's history is held where it now lies before the giver can let it go, and a handoff run again after a crash lands it once.
/// Unrun; the hold is `named_floors::feed`'s (GUESS: its cursor 1, recorded at 2, lies below the receiver's control frame).
#[tokio::test]
async fn a_receiver_keeps_the_named_holds_before_its_adopted_and_a_repeat_lands_them_once() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);
    let floors = super::named_floors::holding(9, vec![super::named_floors::feed(1, 2)]);

    let complete = database.home.complete_through(handoff.giver, handoff.place);
    crate::multi::own::own_log::stage_adoption(
        complete, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, &floors,
    ).await.unwrap();
    assert_eq!(two.named_floor(), Some(Version(1)), "the receiver keeps the hold");
    assert!(!two.adopted(handoff.place), "before its Adopted");

    let taken = two.head().meta.pin("feed");
    let (again, _) = crate::multi::own::own_log::stage_adoption(
        complete, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, &floors,
    ).await.unwrap();
    assert_eq!(two.head().meta.pin("feed"), taken, "the repeat after a crash finds the hold kept, at the position it first landed");
    two.append_adopted(handoff.place, handoff.giver, None, again).await.unwrap().unwrap();
    assert_eq!(two.named_floor(), Some(Version(1)), "the adopted receiver keeps it");
}

/// SHARD-v2 ix-guard (R28): home publishes the carries a merge folded, flushing before it appends its `Adopted`. The merge
/// disposes of nothing: the giver's database is retired, and the retired-database pass disposes of it once P2′ holds, home's
/// checkpoint covering the merge first (R60 P1 §4).
#[tokio::test]
async fn a_merged_giver_is_not_disposed_of_before_home_publishes_the_carries() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await.with_typed_places(slot_places);
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let port = own_port(&database, ShardId(1)).await;
    with_carries(&mut one, &giver_carries());
    let events = Arc::new(Mutex::new(Vec::new()));
    let databases = JournalDatabases { inner: database.databases.as_ref(), events: Arc::clone(&events) };
    let flush = SnapshotFlush { place: Version(0), seen: Mutex::new(Vec::new()), events: Some(Arc::clone(&events)) };

    let giver_root = super::listed_root(&home, one.shard());
    let merged = merge_own_into_home(&database.home, &port, &databases, one, &mut home, giver_root, u64::MAX, Some(&flush)).await.unwrap();
    assert!(merged.adopted.is_some());
    assert_eq!(*events.lock().unwrap(), vec!["flush 2".to_owned()],
        "home publishes the two carries it folded, and the merge disposes of no database (P2′ waits for home's checkpoint)");
    assert_eq!(home.head().meta.moved_carries(|_, _| true), giver_carries(), "home's carries for the merged places are the giver's");
}

pub(super) fn epoch_key() -> rtdb_index::section::SectionKey {
    rtdb_index::section::SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 }
}

/// One place's epoch set over a corpus of `documents`, opaque to the shard layer.
fn epoch_set(documents: u32) -> rtdb_index::text::epochs::PlaceEpochs {
    use rtdb_index::text::epochs::{CorpusDelta, PlaceEpochs};
    PlaceEpochs::from_corpus(Version(1), CorpusDelta {
        documents: documents.into(), length: (documents * 10).into(), frequencies: Default::default(),
    }).unwrap()
}

/// Gives `writer`'s head the epoch set of each `(place, documents)`.
pub(super) fn with_epochs(writer: &mut ShardWriter, sets: &[(&[u8], u32)]) {
    let head = writer.head().clone();
    let mut meta = head.meta.as_ref().clone();
    for (place, documents) in sets {
        meta.install_text_epochs(epoch_key(), place.to_vec(), epoch_set(*documents));
    }
    writer.rebase(head.with_meta(Arc::new(meta))).unwrap();
}

/// The places whose epoch set a head holds.
pub(super) fn epoch_places(head: &rtdb_fold_persisted::history::DbHead) -> Vec<Vec<u8>> {
    head.moved_text_epochs(|_, _| true).into_iter().map(|(_, place, _)| place).collect()
}

/// What a head's epoch set at `place` answers, for comparing the receiver's with the giver's.
pub(super) fn documents_at(head: &rtdb_fold_persisted::history::DbHead, place: &[u8]) -> Option<(Version, u64)> {
    head.text_epochs(&epoch_key(), place)?.statistics(Version(1), &[]).map(|(at, statistics)| (at, u64::try_from(statistics.documents).unwrap()))
}

/// A flush that notes the places whose epoch sets the head it published held and whether the `Place` was adopted yet,
/// and refuses its first call when told to (a crash before the `Adopted`).
pub(super) struct EpochFlush {
    pub(super) place: Version,
    pub(super) seen: Mutex<Vec<(Vec<Vec<u8>>, bool)>>,
    pub(super) fail_first: std::sync::atomic::AtomicBool,
}

impl EpochFlush {
    pub(super) fn new(place: Version, fail_first: bool) -> Self {
        Self { place, seen: Mutex::new(Vec::new()), fail_first: std::sync::atomic::AtomicBool::new(fail_first) }
    }
}

#[async_trait::async_trait]
impl ShardFlush for EpochFlush {
    async fn flush(&self, writer: &mut ShardWriter, through: Version) -> Result<ShardRoot> {
        self.seen.lock().unwrap().push((epoch_places(&writer.head().meta), writer.adopted(self.place)));
        if self.fail_first.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "the flush was lost"));
        }
        Ok(listed_root(writer.head(), writer.shard(), through))
    }
}

/// SHARD-v2 ix-stats (R27): a place's epoch set moves whole with its place from the giver's head, replaces the receiver's
/// stale copy, is in the root published before the `Adopted` (the epochs alone make the handoff carry), and a crash
/// between the two finds the same set again.
#[tokio::test]
async fn an_epoch_set_follows_its_place_across_a_split_and_survives_a_crash_before_adopted() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    with_epochs(&mut one, &[(b"moved", 640), (b"kept", 90)]);
    let handoff = split(&database.home, &mut one, ShardId(2), vec![prefixes(0x40, 0x60)]).await.unwrap();
    let mut two = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);
    assert!(epoch_places(&two.head().meta).is_empty(), "the receiver holds no epoch set before it adopts");
    with_epochs(&mut two, &[(b"moved", 1)]);

    let complete = database.home.complete_through(handoff.giver, handoff.place);
    let (_, carried) = crate::multi::own::own_log::stage_adoption(
        complete, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, &rtdb_writer::plane::NamedFloors::none(),
    ).await.unwrap();
    assert!(carried, "a moved place's epoch set alone makes the handoff carry, so its flush runs");
    let flush = EpochFlush::new(handoff.place, false);
    assert!(two.publish_carries(Some(&flush), carried).await.unwrap());
    assert_eq!(*flush.seen.lock().unwrap(), vec![(vec![b"moved".to_vec()], false)],
        "the root published before the Adopted holds the moved place's set, and not the kept place's");
    assert!(!two.adopted(handoff.place), "the receiver crashes here");

    // The repeat stages the same handoff again, changes nothing, and appends the Adopted.
    let (again, carried) = crate::multi::own::own_log::stage_adoption(
        complete, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, &rtdb_writer::plane::NamedFloors::none(),
    ).await.unwrap();
    assert!(carried);
    two.append_adopted(handoff.place, handoff.giver, None, again).await.unwrap().unwrap();
    assert_eq!(epoch_places(&two.head().meta), vec![b"moved".to_vec()]);
    assert_eq!(documents_at(&two.head().meta, b"moved"), documents_at(&one.head().meta, b"moved"),
        "the receiver's statistics for the moved place are the giver's, not its stale copy's");
    assert_eq!(documents_at(&two.head().meta, b"moved").map(|(_, documents)| documents), Some(640));
    assert_eq!(epoch_places(&one.head().meta).len(), 2, "the giver keeps what it held");
}

/// SHARD-v2 ix-stats (R27): a merge publishes the epoch sets it folded home before the `Adopted`; the giver's database is
/// retired, never disposed of by the merge (R60 P1 §4 P2′).
#[tokio::test]
async fn a_merged_giver_s_epoch_sets_are_published_by_home_before_the_giver_is_disposed_of() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await.with_typed_places(slot_places);
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let port = own_port(&database, ShardId(1)).await;
    with_epochs(&mut one, &[(b"moved", 640)]);
    let events = Arc::new(Mutex::new(Vec::new()));
    let databases = JournalDatabases { inner: database.databases.as_ref(), events: Arc::clone(&events) };
    let flush = SnapshotFlush { place: Version(0), seen: Mutex::new(Vec::new()), events: Some(Arc::clone(&events)) };

    let giver_root = super::listed_root(&home, one.shard());
    merge_own_into_home(&database.home, &port, &databases, one, &mut home, giver_root, u64::MAX, Some(&flush)).await.unwrap();
    assert_eq!(*events.lock().unwrap(), vec!["flush 0".to_owned()],
        "home flushes for the epoch set though it folded no kept count, and the merge disposes of no database");
    assert_eq!(documents_at(&home.head().meta, b"moved").map(|(_, documents)| documents), Some(640));
}

// SHARD-v2 R57 §3.1: per-owner kept-count partials of a place split between two shards. GUESSED fixtures (unrun): `split` lies at
// place 0x50, in shard 1's quarter, and home's `Place` gives the upper half of its cells to shard 2 before the tests start.

const SPLIT: Place = Place::At([0x50, 0, 0, 0]);

fn split_places(_: &HeadState, _: &TableRef, name: &[u8]) -> Place {
    if name == b"split" { SPLIT } else { Place::Home }
}

/// The lower (`false`) or upper half of the cells of `SPLIT`.
fn split_half(upper: bool) -> PlaceRange {
    let first = 0x5000_0000u64 << 32;
    let middle = first | 0x8000_0000;
    let (start, end) = if upper { (middle, first + (1 << 32)) } else { (first, middle) };
    PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }
}

fn hold_carries(writer: &mut ShardWriter, carries: &rtdb_fold_persisted::history::KeptCarries) {
    let head = writer.head().clone();
    let meta = head.meta.with_handed_carries(|_, _| true, FIXTURE_CARRY, carries).unwrap();
    writer.rebase(head.with_meta(std::sync::Arc::new(meta))).unwrap();
}

/// A place split between a giver and a receiver keeps one partial at each: the giver's counts the erases it decided before the
/// split, the receiver's the erase of a moved row it decided after. A total of the place sums both at the cut, and neither
/// owner's alone is the place's.
#[tokio::test]
async fn a_split_place_s_kept_total_sums_the_giver_s_and_the_receiver_s_partials_after_an_erase_at_the_receiver() {
    use rtdb_fold_persisted::history::KeptCarries;
    use crate::owner::writer::OwnerPartials;
    use rtdb_tx::transact::OwnerKept;
    use rtdb_value::timestamp::Timestamp;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![split_half(true)], ShardId(2), 1).await.unwrap();
    let home = database.writer(ShardId::HOME, HOME_EPOCH.0).await.with_typed_places(split_places);
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(split_places);
    let mut two = database.writer(ShardId(2), 1).await.with_typed_places(split_places);
    one.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let key = rtdb_index::section::SectionKey { table: TableRef::new("app", "items"), identity: [7; 32], generation: 1 };
    let at = |time: i64, version| (key.clone(), b"split".to_vec(), (Timestamp(time), version));
    hold_carries(&mut one, &KeptCarries::from([(at(100, 1), 3)]));
    hold_carries(&mut two, &KeptCarries::from([(at(200, 2), 1)]));
    let partials = OwnerPartials {
        heads: vec![(ShardId::HOME, home.head().clone()), (ShardId(1), one.head().clone()), (ShardId(2), two.head().clone())],
        placement: database.home.placement(),
        locator: rtdb_tx::typed::placer::Locator::new(home.head(), split_places),
        before: two.head().cut().basis.version(),
    };
    assert_eq!(partials.timeline(&key, b"split", (Timestamp(1_000), 2)).unwrap(), vec![(Timestamp(100), 3), (Timestamp(200), 1)],
        "the place's total is the giver's partial and the receiver's, each counted once");
    assert_eq!(partials.timeline(&key, b"split", (Timestamp(150), 2)).unwrap(), vec![(Timestamp(100), 3)],
        "the receiver's erase is not counted at a time before it");
}

/// The giver hands its last cell of a split place to the receiver, which owns the other half: the receiver absorbs the giver's
/// partial under (giver, `Place` version) beside its own, end to end through the handoff, and a replay of the handoff sets the
/// same entry rather than adding it again.
#[tokio::test]
async fn an_absorbed_partial_is_set_once_by_a_handoff_and_its_replay() {
    use rtdb_fold_persisted::history::KeptCarries;
    use rtdb_value::timestamp::Timestamp;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![split_half(true)], ShardId(2), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(split_places);
    let mut two = database.writer(ShardId(2), 1).await.with_typed_places(split_places);
    one.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let key = rtdb_index::section::SectionKey { table: TableRef::new("app", "items"), identity: [7; 32], generation: 1 };
    let at = |time: i64, version| (key.clone(), b"split".to_vec(), (Timestamp(time), version));
    hold_carries(&mut one, &KeptCarries::from([(at(100, 1), 3)]));
    hold_carries(&mut two, &KeptCarries::from([(at(200, 2), 2)]));
    let total = |writer: &ShardWriter| writer.head().meta.kept_erased_total(&key, b"split", (Timestamp(1_000), 2), Timestamp::MAX).unwrap().count;

    let handoff = split(&database.home, &mut one, ShardId(2), vec![split_half(false)]).await.unwrap();
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None)
        .await.unwrap().unwrap();
    assert_eq!(total(&two), 5, "the receiver's own partial and the giver's absorbed one");
    two.carry_kept_totals(one.head(), handoff.place, &[split_half(false)]).unwrap();
    assert_eq!(total(&two), 5, "a replay of the handoff sets the absorbed entry again, never adds it twice");
}

/// SHARD-v2 R44: an event the giver settled at a place is settled at the receiver once the handoff touches the place, so the
/// receiver, now owning the erased row's cell, settles nothing when the event is presented again (a replayed share, a copy,
/// another ending of it), and a replay of the handoff changes nothing. GUESSED fixtures (unrun), as the absorption test's.
#[tokio::test]
async fn a_kept_event_the_giver_settled_settles_nothing_at_the_receiver_after_a_handoff() {
    use rtdb_fold_persisted::history::SettledEvents;
    use rtdb_index::kept_total::KeptEvent;
    use rtdb_value::timestamp::Timestamp;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![split_half(true)], ShardId(2), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(split_places);
    let mut two = database.writer(ShardId(2), 1).await.with_typed_places(split_places);
    one.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let key = rtdb_index::section::SectionKey { table: TableRef::new("app", "items"), identity: [7; 32], generation: 1 };
    let event = KeptEvent {
        database: [0; 16], ended_at: 1, owner: 1, table: TableRef::new("app", "items"), generation: 1, projection: [7; 32],
        place: b"split".to_vec(), row: [0x50; 16], version: (100, 1, 0), deadline: None,
    };
    let settled = SettledEvents::from([((key.clone(), b"split".to_vec(), event.id()), (Timestamp(100), 1))]);
    let head = one.head().clone();
    let meta = head.meta.with_carried_settlements(|_, _| true, &settled);
    one.rebase(head.with_meta(std::sync::Arc::new(meta))).unwrap();
    assert!(!two.head().meta.kept_event_settled(&event));

    let handoff = split(&database.home, &mut one, ShardId(2), vec![split_half(false)]).await.unwrap();
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None)
        .await.unwrap().unwrap();
    assert!(two.head().meta.kept_event_settled(&event), "the giver's settle-once ledger moved with the place");
    let total = |meta: &rtdb_fold_persisted::history::DbHead| meta.kept_erased_total(&key, b"split", (Timestamp::MAX, u64::MAX), Timestamp::MAX).unwrap().count;
    let again = two.head().meta.settle_kept_event(&KeptEvent { owner: 2, ended_at: 9, ..event.clone() }, Timestamp::MIN).unwrap();
    assert_eq!(total(&again), total(&*two.head().meta), "the receiver settles nothing for an event the giver settled");
    two.carry_kept_totals(one.head(), handoff.place, &[split_half(false)]).unwrap();
    assert!(two.head().meta.kept_event_settled(&event), "a replay of the handoff changes nothing");
}

/// SHARD-v2 R57 §3.1: a shared place's published history moves with its anchor cell. The giver held the place whole (640);
/// a handoff of some of its cells that holds the anchor cell sets the receiver the giver's set as published, without its
/// source records, beside the receiver's own share, and a replay sets the same history again. A later handoff of cells that
/// do not hold the anchor cell moves no history. GUESSED fixtures (unrun), as the absorption test's.
#[tokio::test]
async fn a_shared_place_s_published_history_moves_with_its_anchor_cell_and_is_set_not_added() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(split_places);
    one.catch_up().await.unwrap();
    let giver_log = own_log_of(&database, ShardId(1)).await;
    with_epochs(&mut one, &[(b"split", 640)]);
    let published = documents_at(&one.head().meta, b"split");

    // Guessed fixture: the first sixteenth of the place, which holds its anchor cell, goes to the new shard 3.
    let first = 0x5000_0000u64 << 32;
    let anchored = PlaceRange::Cells { start: first.to_be_bytes(), end: Some((first | 0x1000_0000).to_be_bytes()) };
    let moved = split(&database.home, &mut one, ShardId(3), vec![anchored.clone()]).await.unwrap();
    let mut three = database.writer(ShardId(3), 1).await.with_typed_places(split_places);
    three.catch_up().await.unwrap();
    assert!(three.head().meta.text_epochs(&epoch_key(), b"split").is_none(), "the receiver holds no history before");
    assert!(three.carry_kept_totals(one.head(), moved.place, &[anchored.clone()]).unwrap());
    let history = |writer: &ShardWriter| writer.head().meta.text_epochs(&epoch_key(), b"split")
        .map(|set| (set.is_history(), documents_at(&writer.head().meta, b"split")));
    assert_eq!(history(&three), Some((true, published)), "the receiver holds the giver's history as published");
    assert!(three.head().meta.text_partials(&epoch_key(), b"split").unwrap().is_empty(), "a history is no partial: none moved with it");
    assert!(three.carry_kept_totals(one.head(), moved.place, &[anchored]).unwrap());
    assert_eq!(history(&three), Some((true, published)), "a replay sets the same history, never adds");

    let away = PlaceRange::Cells { start: (first | 0x1000_0000).to_be_bytes(), end: Some((first | 0x2000_0000).to_be_bytes()) };
    let later = split(&database.home, &mut one, ShardId(4), vec![away.clone()]).await.unwrap();
    let mut four = database.writer(ShardId(4), 1).await.with_typed_places(split_places);
    four.catch_up().await.unwrap();
    four.carry_kept_totals(one.head(), later.place, &[away]).unwrap();
    assert!(four.head().meta.text_epochs(&epoch_key(), b"split").is_none(), "cells without the anchor cell move no history");
    drop(giver_log);
}

/// SHARD-v2 R57 §3.1: a giver that handed off a place's anchor cell drops its copy of the published history once the receiver
/// adopted, and keeps only its share, the partial of the set it held; the receiver's history is untouched. A giver whose
/// handoff moved no anchor cell drops nothing. GUESSED fixtures (unrun), as the anchor-cell test's.
#[tokio::test]
async fn a_giver_drops_its_copy_of_the_history_once_the_receiver_of_its_anchor_cell_adopted() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(split_places);
    one.catch_up().await.unwrap();
    let giver_log = own_log_of(&database, ShardId(1)).await;
    with_epochs(&mut one, &[(b"split", 640)]);

    let first = 0x5000_0000u64 << 32;
    let anchored = PlaceRange::Cells { start: first.to_be_bytes(), end: Some((first | 0x1000_0000).to_be_bytes()) };
    let moved = split(&database.home, &mut one, ShardId(3), vec![anchored.clone()]).await.unwrap();
    let mut three = database.writer(ShardId(3), 1).await.with_typed_places(split_places);
    three.catch_up().await.unwrap();
    assert!(three.carry_kept_totals(one.head(), moved.place, &[anchored]).unwrap());
    one.catch_up().await.unwrap();
    assert!(one.head().meta.text_epochs(&epoch_key(), b"split").is_some(), "until the Adoption the receiver reads the giver's history");

    one.release_handed_histories(moved.place.0, ShardId(3)).unwrap();
    assert!(one.head().meta.text_epochs(&epoch_key(), b"split").is_none(), "the giver drops its copy of the history");
    let share = one.head().meta.text_partials(&epoch_key(), b"split").unwrap();
    assert_eq!(share.iter().map(|(_, partial)| partial.label(None).documents).collect::<Vec<_>>(), vec![640],
        "the giver keeps its share: the exact counts of the set it held, as its own partial");
    assert!(three.head().meta.text_epochs(&epoch_key(), b"split").is_some_and(|set| set.is_history()), "the receiver keeps the history");
    one.release_handed_histories(moved.place.0, ShardId(3)).unwrap();
    assert_eq!(one.head().meta.text_partials(&epoch_key(), b"split").unwrap().len(), 1, "a repeat changes nothing");
    one.release_handed_histories(moved.place.0, ShardId(4)).unwrap();
    drop(giver_log);
}

/// SHARD-v2 R57 §3.1 (the lane-2 bug): a handoff of some cells of a place leaves the receiver's own text partial of it in
/// place, never dropped and never replaced by the giver's, and the giver keeps its own; a handoff of the giver's last cell
/// absorbs the giver's partial beside the receiver's under (giver shard, `Place` version), and a replay sets it again.
#[tokio::test]
async fn a_partial_text_handoff_keeps_the_receiver_s_own_partial_and_absorbs_the_giver_s_last() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![split_half(true)], ShardId(2), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(split_places);
    let mut two = database.writer(ShardId(2), 1).await.with_typed_places(split_places);
    one.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let giver_log = own_log_of(&database, ShardId(1)).await;
    with_epochs(&mut one, &[(b"split", 640)]);
    with_epochs(&mut two, &[(b"split", 90)]);
    let partials = |writer: &ShardWriter| writer.head().meta.text_partials(&epoch_key(), b"split").unwrap().into_iter()
        .map(|(origin, partial)| (origin, partial.label(None).documents))
        .collect::<Vec<_>>();
    assert_eq!(partials(&two), vec![(None, 90)]);

    // Guessed fixture: the lower quarter of the lower half moves first, so the giver keeps a cell of the place. It holds the
    // place's anchor cell, so the published history moves with it, and no partial does.
    let first = 0x5000_0000u64 << 32;
    let quarter_of_half = PlaceRange::Cells { start: first.to_be_bytes(), end: Some((first | 0x4000_0000).to_be_bytes()) };
    let some = split(&database.home, &mut one, ShardId(2), vec![quarter_of_half.clone()]).await.unwrap();
    two.catch_up().await.unwrap();
    assert!(two.carry_kept_totals(one.head(), some.place, &[quarter_of_half]).unwrap(), "the anchor cell's handoff moves the history");
    assert_eq!(partials(&two), vec![(None, 90)], "the receiver keeps its own partial of the place it now shares");
    assert_eq!(partials(&one), vec![(None, 640)], "the giver keeps its own, which still counts the rows it handed off");

    let rest = PlaceRange::Cells { start: (first | 0x4000_0000).to_be_bytes(), end: Some((first | 0x8000_0000).to_be_bytes()) };
    let last = split(&database.home, &mut one, ShardId(2), vec![rest.clone()]).await.unwrap();
    two.catch_up().await.unwrap();
    assert!(two.carry_kept_totals(one.head(), last.place, &[rest.clone()]).unwrap(), "the giver's last cell moves its partial");
    let absorbed = vec![(None, 90), (Some((1, last.place.0)), 640)];
    assert_eq!(partials(&two), absorbed, "absorbed beside the receiver's own, under the giver and the Place version");
    assert!(two.carry_kept_totals(one.head(), last.place, &[rest]).unwrap());
    assert_eq!(partials(&two), absorbed, "a replay sets the absorbed partial again, never adds it twice");
    drop(giver_log);
}

/// SHARD-v2 R37, R57 §7 (c1cba72496), end to end through a split: the staged parts whose cells lie in the moved range travel
/// with it. The receiver reads them from the giver's sealed staging root into its own, with their stock, before its `Adopted`;
/// the parts that stay are not copied; asked again nothing changes; the giver retires what moved once the receiver adopted, and
/// the stock of the two shards adds up to the giver's before the split. A receiver whose database holds no staging pages
/// refuses the split rather than leaving the giver's parts behind. GUESSED fixtures (unrun): `Directory::stage` is `pub` only
/// so this builds the giver's root; the table is declared on both heads' snapshots; places are found by search so one part's
/// cell lies in `0x40..0x60` and the other's outside it.
#[tokio::test]
async fn a_split_moves_the_staged_parts_of_the_moved_cells_and_the_giver_retires_them_after_adopted() {
    use rtdb_fold_persisted::{cow_tree::PackedPageStore, history::StagingRoot};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::{model::TableName, submit::Mutation};
    use rtdb_value::{coord::LogId, id::{KEY_PLACE_COLUMN, PlacementClass}};
    use rtdb_writer::publication::Directory;

    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;

    // Both shards know the table, placed by its key's place, so the receiver can authenticate a part's cell span under its catalog.
    let table = TableName::new("app", "counter").unwrap();
    let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
    let declared = [(table.table_ref(), class.clone())].into();
    let declare = |head: &HeadState| head.with_declared_placements(&declared).unwrap();
    let head = declare(one.head());
    one.rebase(head.clone()).unwrap();

    // One part at a cell inside the moved range and one outside it.
    let keys = head.snapshot().lineage_keys();
    let cell_of = |place: &[u8]| {
        let at = rtdb_tx::typed::placer::place_in(keys, &class, place);
        rtdb_tx::typed::placer::cell_in(keys, &table.table_ref(), at, &rtdb_value::place::row_key(place, b"row"))
    };
    let place_where = |inside: bool| -> Vec<u8> {
        (0u32..).map(|n| format!("place-{n}").into_bytes())
            .find(|place| ((cell_of(place).number().unwrap() >> 56) as u8 >= 0x40 && ((cell_of(place).number().unwrap() >> 56) as u8) < 0x60) == inside)
            .unwrap()
    };
    let (inside, outside) = (place_where(true), place_where(false));
    let pages = Arc::new(PackedPageStore::default());
    let memory = MemoryBudget::new(1 << 22);
    let directory = Directory::new(pages.as_ref(), &memory);
    let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
    let stage = |root: StagingRoot, place: Vec<u8>, name: u8| {
        let (directory, id, table, cell) = (&directory, &id, table.clone(), cell_of(&place));
        async move {
            let part = Part::new(Vec::new(), vec![Mutation::Delete { table, place, id: b"row".to_vec() }], None).unwrap();
            let address = PartKey { cell: PartCell::at(cell), name: vec![name] };
            directory.stage(&root, id, address, None, part, 1 << 20, None).await.unwrap().1.unwrap().next
        }
    };
    let moving = stage(StagingRoot::EMPTY, inside.clone(), 1).await;
    let giver_root = stage(moving.clone(), outside.clone(), 2).await;
    assert!(moving.charged_bytes() > 0 && giver_root.charged_bytes() > moving.charged_bytes(), "each part is charged");
    let meta = one.head().meta.with_handed_staging(&StagingRoot::EMPTY, giver_root.clone()).unwrap();
    one.rebase(one.head().clone().with_meta(Arc::new(meta))).unwrap();
    let places = [prefixes(0x40, 0x60)];

    // A receiver whose port holds no staging pages refuses the split: the giver's parts must not be left behind.
    let handoff = split(&database.home, &mut one, ShardId(2), places.to_vec()).await.unwrap();
    let mut bare = ShardWriter::new(parts(&database, ShardId(2), 1).await).unwrap().with_typed_places(slot_places);
    bare.rebase(declare(bare.head())).unwrap();
    let refused = adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut bare, Version(0), ROOMY, None)
        .await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::SHARD_UNSUPPORTED, "no staging ground: the handoff is refused before Adopted");
    assert_eq!(bare.head().meta.staging_root(), &StagingRoot::EMPTY, "nothing was installed");

    // With a ground the moved part arrives, whole and charged, and the one outside the range does not.
    let two_parts = parts(&database, ShardId(2), 1).await;
    let ground = crate::StagingGround { pages: Arc::clone(&pages) as Arc<_>, memory: Arc::clone(&memory), limit: 1 << 20 };
    let mut two = ShardWriter::new(two_parts).unwrap().with_typed_places(slot_places);
    two.supply_staging(Some(ground));
    two.rebase(declare(two.head())).unwrap();
    assert_eq!(two.head().meta.staging_root(), &StagingRoot::EMPTY, "the receiver holds no staged part before the handoff");
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap().unwrap();
    assert_eq!(two.head().meta.staging_root().charged_bytes(), moving.charged_bytes(), "the receiver holds the moved part's stock, and only it");
    assert_eq!(one.head().meta.staging_root(), &giver_root, "the giver keeps everything until the receiver's Adopted is durable");
    assert!(!two.carry_staged_parts(one.head(), handoff.place, &places).await.unwrap(), "once adopted, the handoff edits nothing again");

    // The giver retires what moved, once; the stock of both adds up to what the giver held.
    assert!(one.retire_staged_parts(&places).await.unwrap(), "the giver retires the wholly moved part");
    assert_eq!(one.head().meta.staging_root().charged_bytes() + two.head().meta.staging_root().charged_bytes(), giver_root.charged_bytes());
    assert!(one.head().meta.staging_root().charged_bytes() > 0, "the part outside the range stays with the giver");
    assert!(!one.retire_staged_parts(&places).await.unwrap(), "repeated, the giver finds none left");
    drop(giver_log);
}

/// SHARD-v2 R37, R57 §7 (c1cba72496 carry, d0c527867b `retire_unheld_payloads`): the custody of a protected part's payload keys
/// across a real split handoff. A key is retired exactly once, and only when no owner's root names it: while the receiver holds
/// the moved part (before or after the giver retired its copy) its key survives a retirement judged over both roots; once the
/// receiver's part is released a retirement over the giver alone retires it, one time, and a repeat retires nothing more; the
/// part that never moved keeps its key until its own root drops it. GUESSED fixtures (unrun): `staged::Custody` stands for the
/// writer's ground (claims taken from the roots shown to it), the protected parts are prepared with `at_attach_grant` over the
/// giver's placement and no anchors, and the part rows are puts with no columns.
#[tokio::test]
async fn a_split_keeps_a_protected_part_s_keys_while_any_owner_holds_it_and_retires_them_once() {
    use rtdb_fold_persisted::history::StagingRoot;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::{model::TableName, submit::{Mutation, PutRow}};
    use rtdb_value::{coord::LogId, id::{KEY_PLACE_COLUMN, PlacementClass}};
    use rtdb_writer::publication::PreparedStagePart;

    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    let giver_log = own_log_of(&database, ShardId(1)).await;
    let table = TableName::new("app", "counter").unwrap();
    let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
    let declared = [(table.table_ref(), class.clone())].into();
    let declare = |head: &HeadState| head.with_declared_placements(&declared).unwrap();
    let head = declare(one.head());
    one.rebase(head.clone()).unwrap();
    let keys = head.snapshot().lineage_keys();
    let cell_of = |place: &[u8]| {
        let at = rtdb_tx::typed::placer::place_in(keys, &class, place);
        rtdb_tx::typed::placer::cell_in(keys, &table.table_ref(), at, &rtdb_value::place::row_key(place, b"row"))
    };
    let place_where = |inside: bool| -> Vec<u8> {
        (0u32..).map(|n| format!("place-{n}").into_bytes())
            .find(|place| ((cell_of(place).number().unwrap() >> 56) as u8 >= 0x40 && ((cell_of(place).number().unwrap() >> 56) as u8) < 0x60) == inside)
            .unwrap()
    };
    let (inside, outside) = (place_where(true), place_where(false));

    let custody = super::staged::Custody::new();
    let ground = custody.ground();
    let directory = ground.directory();
    let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
    let placement = one.head().meta.shard_placement().clone();
    let stage = |root: StagingRoot, place: Vec<u8>, name: u8, unit: &'static [u8]| {
        let (directory, id, table, cell, placement) = (&directory, &id, table.clone(), cell_of(&place), placement.clone());
        async move {
            let row = PutRow {
                id: b"row".to_vec(), place, units: [unit.to_vec()].into(), valid_from: None, valid_to: None, expires: None, columns: Default::default(),
            };
            let part = Part::new(Vec::new(), vec![Mutation::Put { table, row }], None).unwrap();
            let prepared = PreparedStagePart::at_attach_grant(part, &placement, None, rtdb_fold_core::erasure::LedgerMark::empty()).unwrap();
            let address = PartKey { cell: PartCell::at(cell), name: vec![name] };
            directory.stage(&root, id, address, None, prepared, 1 << 20, None).await.unwrap().1.unwrap().next
        }
    };
    let moving = stage(StagingRoot::EMPTY, inside, 1, b"unit/moving").await;
    let giver_root = stage(moving.clone(), outside, 2, b"unit/kept").await;
    let moved_keys = custody.claim(&moving).await;
    let kept_keys: std::collections::BTreeSet<_> = custody.claim(&giver_root).await.difference(&moved_keys).cloned().collect();
    assert!(!moved_keys.is_empty() && !kept_keys.is_empty(), "each protected part names its payload keys");
    let meta = one.head().meta.with_handed_staging(&StagingRoot::EMPTY, giver_root.clone()).unwrap();
    one.rebase(one.head().clone().with_meta(Arc::new(meta))).unwrap();
    let places = [prefixes(0x40, 0x60)];

    let handoff = split(&database.home, &mut one, ShardId(2), places.to_vec()).await.unwrap();
    let receiving = parts(&database, ShardId(2), 1).await;
    let mut two = ShardWriter::new(receiving).unwrap().with_typed_places(slot_places);
    two.supply_staging(Some(ground.clone()));
    two.rebase(declare(two.head())).unwrap();
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut two, Version(0), ROOMY, None).await.unwrap().unwrap();
    assert_eq!(custody.claim(two.head().meta.staging_root()).await, moved_keys, "the receiver names the moved part's keys, and only them");

    // Both own the moved part: nothing is retired, whichever owners' roots are judged.
    let roots = |writers: &[&ShardWriter]| writers.iter().map(|writer| writer.head().meta.staging_root().clone()).collect::<Vec<_>>();
    ground.pages.retire_unheld_payloads(&roots(&[&one, &two])).await.unwrap();
    assert!(custody.retired().is_empty(), "the giver still holds everything and the receiver the moved part");

    // The giver released its copy: the receiver's root alone keeps the moved keys alive.
    assert!(one.retire_staged_parts(&places).await.unwrap());
    ground.pages.retire_unheld_payloads(&roots(&[&one, &two])).await.unwrap();
    assert!(custody.retired().is_empty(), "the receiver's root names the moved keys, the giver's the kept ones");

    // Judged without the receiver's root (its part released), the moved keys retire, once, and the kept ones stay.
    ground.pages.retire_unheld_payloads(&roots(&[&one])).await.unwrap();
    let after_release = custody.retired();
    assert_eq!(after_release.iter().cloned().collect::<std::collections::BTreeSet<_>>(), moved_keys, "exactly the moved keys retired");
    assert_eq!(after_release.len(), moved_keys.len(), "each retired one time");
    ground.pages.retire_unheld_payloads(&roots(&[&one])).await.unwrap();
    assert_eq!(custody.retired(), after_release, "a repeated retirement retires nothing more");

    // The part that never moved keeps its key until its own root drops it.
    ground.pages.retire_unheld_payloads(&[]).await.unwrap();
    let all = custody.retired();
    assert_eq!(all.len(), moved_keys.len() + kept_keys.len());
    assert!(kept_keys.iter().all(|key| all.contains(key)));
    assert_eq!(&all[..after_release.len()], after_release.as_slice(), "the moved keys retired first, never again");
    drop(giver_log);
}

/// SHARD-v2 R60 A1, L1, M1, M2, L7 (unrun; guessed fixture: one own-log shard whose grant is still in flight).
#[tokio::test]
async fn while_home_restores_no_grant_is_given_and_a_client_batch_above_the_cut_is_held() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let port = own_port(&database, ShardId(1)).await;
    let granted = port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap();
    let v = granted.grants[0].version;

    database.home.enter_restoring(Version(v.0 - 1));
    database.home.enter_restoring(Version(u64::MAX));
    assert_eq!(database.home.restoring_cut(), Some(Version(v.0 - 1)), "a further pause only lowers the held cut (L7)");
    assert_eq!(port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap_err().code, crate::errors::RESTORING,
        "no grant while home restores (A1)");

    let batch = FrameBatch { terms: Default::default(), shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH,
        frames: vec![ShardFrame::record(v, Record::Beacon)], released: Vec::new() };
    assert!(database.home.admit_own(&batch, true).await.is_ok(), "a copy owed on the shard's behalf is decided by the cut, never held");

    let owners = std::collections::BTreeSet::from([ShardId(1)]);
    let unsettled = database.home.await_owners_settled(&owners, std::time::Duration::from_millis(50)).await.unwrap_err();
    assert_eq!(unsettled.code, crate::errors::OWNER_UNREACHABLE, "an owner holding a granted version is not settled (M1, M2)");

    // L1: a client's frame above the held cut waits at admission, and the version it holds is the owner's keyed answer (M1).
    let home = std::sync::Arc::clone(&database.home);
    let held_batch = batch.clone();
    let held = tokio::spawn(async move { home.admit_own(&held_batch, false).await });
    database.home.await_owners_settled(&owners, std::time::Duration::from_secs(5)).await.expect("a held version settles the owner");
    assert!(!held.is_finished(), "the acknowledgement is held until the cut is fixed");
    // Once C is fixed the held acknowledgement is answered: above C, a definite not-applied naming C.
    database.home.fix_cut(Version(v.0 - 2));
    let refused = held.await.unwrap().unwrap_err();
    assert_eq!(refused.code, crate::errors::RESTORING);
    assert_eq!(refused.context.get("cut").and_then(|cut| cut.as_u64()), Some(v.0 - 2), "the answer names the fixed cut");
    assert_eq!(database.home.fixed_cut(), Some(Version(v.0 - 2)));
    let release = FrameBatch { terms: Default::default(), shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, frames: Vec::new(), released: vec![v] };
    port.submit(release).await.unwrap();

    database.home.leave_restoring();
    assert!(port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.is_ok(), "grants resume once the pause is left");
}

#[tokio::test]
async fn loss_settlement_waits_at_c0_and_excludes_grants_above_it() {
    let database = Database::new();
    let shard = ShardId(1);
    database.home.place(vec![quarter(0x40)], shard, 1).await.unwrap();
    let port = own_port(&database, shard).await;
    let c0 = port.grant(ask(shard, 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    let above = port.grant(ask(shard, 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    let owners = std::collections::BTreeSet::from([shard]);
    database.home.enter_restoring(c0);

    let settled = database.home.await_owners_settled_through(&owners, c0, std::time::Duration::from_secs(5));
    tokio::pin!(settled);
    assert!(futures::poll!(&mut settled).is_pending());
    let release = FrameBatch { terms: Default::default(), shard, epoch: 1, home_epoch: HOME_EPOCH,
        frames: Vec::new(), released: vec![c0] };
    port.submit(release).await.unwrap();
    settled.await.unwrap();
    assert!(!database.home.complete_through(shard, above));

    let batch = FrameBatch { terms: Default::default(), shard, epoch: 1, home_epoch: HOME_EPOCH,
        frames: vec![ShardFrame::record(above, Record::Beacon)], released: Vec::new() };
    let admitted = database.home.admit_own(&batch, false);
    tokio::pin!(admitted);
    assert!(futures::poll!(&mut admitted).is_pending());
    database.home.fix_cut(c0);
    let refused = admitted.await.unwrap_err();
    assert_eq!(refused.code, crate::errors::RESTORING);
    assert_eq!(refused.context.get("cut").and_then(|cut| cut.as_u64()), Some(c0.0));
}

/// SHARD-v2 R60 §1: the cut of a restore to a time over the line (unrun; guessed fixture: two shards' heads with one batch each).
#[tokio::test]
async fn the_cut_of_a_restore_to_a_time_is_the_lowest_last_version_of_the_later_heads() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let mut two = database.writer(ShardId(2), 1).await;
    let early = ok(one.transact(&[delete(b"a", ONE)]).await);
    let between = one.head().cut().system_time;
    let late = ok(two.transact(&[delete(b"b", TWO)]).await);
    let heads = vec![(ShardId(1), one.head().clone()), (ShardId(2), two.head().clone())];
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()));
    let cut = crate::multi::sharded::line_batch_at(&heads, &buffers, between).await.unwrap();
    assert!(cut.is_some_and(|cut| cut.0 >= early && cut.0 < late), "the cut keeps shard 1's batch and undoes shard 2's");
    assert_eq!(crate::multi::sharded::line_batch_at(&heads, &buffers, two.head().cut().system_time).await.unwrap(), None,
        "no head later than the time: nothing is undone");
}

/// SHARD-v2 R60 L1, L2 (unrun; guessed fixture: shard 1 placed in home's process with no own stream yet): the loss records pause
/// writes, never wait on A20, and the succession moves the lost shard to its successor under a new epoch.
#[tokio::test]
async fn a_declared_loss_pauses_writes_and_its_succession_moves_the_shard_to_its_successor() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let (lost, successor) = (uuid::Uuid::from_u128(0x10), uuid::Uuid::from_u128(0x11));
    let c0 = database.home.stream_head(ShardId::HOME).unwrap_or(Version(0));

    database.home.declare_owner_lost(ShardId(1), lost, successor, c0, None).await.expect("a declaration waits on no A20");
    assert_eq!(database.home.restoring_cut(), Some(c0), "a declared loss pauses writes above its bound");
    assert_eq!(own_port(&database, ShardId(1)).await.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.map(drop).unwrap_err().code,
        crate::errors::RESTORING, "no grant during the pause");
    assert_eq!(database.home.succeed_owner(ShardId(1), uuid::Uuid::from_u128(0x12), 2, c0).await.unwrap_err().code,
        crate::errors::TOPOLOGY_INVALID, "the succession continues in the declared successor");

    database.home.succeed_owner(ShardId(1), successor, 2, c0).await.expect("a succession waits on no A20");
    let placement = database.home.placement();
    assert_eq!(placement.epoch(ShardId(1)), Some(2), "the successor writes under a new epoch, fencing the lost one");
    assert_eq!(placement.stream_of(ShardId(1)).map(|stream| stream.database()), Some(successor));
    assert_eq!(database.home.declared_losses()[0].4, Some(c0));

    database.home.end_losses();
    assert_eq!(database.home.restoring_cut(), None);
}

/// SHARD-v2 R38 (wr-order handoff, placed signed replay): a flagged signed section or ranked answer is replayed over every owner, at the
/// pinned predecessor, of the places it reads: shard 1 for `moved`, home for `other`, both for the two together (their entries merged as a
/// read across owners merges them), the decider's own for no place. Each owner answers only for the places it held at the pin, and the
/// anchor of each place is exactly one owner's. An owner of a place whose head the pin did not collect is missing evidence: `None`, which
/// judges the answer an invalid witness rather than unchanged. (Fixture guessed, unrun: shard 1 owns `moved` by `slot_places`, home owns
/// `other`.)
#[tokio::test]
async fn a_signed_answer_replays_over_every_owner_of_its_places_at_the_pin() {
    use std::collections::BTreeSet;
    use rtdb_tx::transact::OwnerKept;
    use crate::owner::writer::OwnerPartials;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let home = database.writer(ShardId::HOME, HOME_EPOCH.0).await.with_typed_places(slot_places);
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    one.catch_up().await.unwrap();
    let table = TableRef::new("app", "items");
    let before = one.head().cut().basis.version();
    let pinned = |heads: Vec<(ShardId, rtdb_fold_persisted::head::HeadState)>| OwnerPartials {
        heads,
        placement: database.home.placement(),
        locator: rtdb_tx::typed::placer::Locator::new(home.head(), slot_places),
        before,
    };
    let both = pinned(vec![(ShardId::HOME, home.head().clone()), (ShardId(1), one.head().clone())]);
    let places = |names: &[&[u8]]| names.iter().map(|name| name.to_vec()).collect::<BTreeSet<_>>();
    let shards = |partials: &OwnerPartials, names: &[&[u8]]| {
        partials.answer_owners(&table, &places(names)).unwrap().map(|owners| owners.into_iter().map(|owner| owner.shard).collect::<Vec<_>>())
    };

    assert_eq!(shards(&both, &[b"moved"]), Some(vec![ShardId(1)]), "the owner of the place at the pin answers");
    assert_eq!(shards(&both, &[b"other"]), Some(vec![ShardId::HOME]));
    assert_eq!(shards(&both, &[]), Some(vec![ShardId::HOME]), "no place is the decider's own");
    assert_eq!(shards(&both, &[b"moved", b"other"]), Some(vec![ShardId::HOME, ShardId(1)]), "places of two owners are replayed over both");

    let owners = both.answer_owners(&table, &places(&[b"moved", b"other"])).unwrap().expect("both owners are collected");
    let [on_home, on_one] = &owners[..] else { panic!("one owner per shard") };
    assert_eq!(on_home.head.cut(), home.head().cut(), "each owner supplies the head the pin collected for it");
    assert_eq!(on_one.head.cut(), one.head().cut());
    assert_eq!(((on_home.owns)(b"other").unwrap(), (on_home.owns)(b"moved").unwrap()), (true, false), "home answers only for its own place");
    assert_eq!(((on_one.owns)(b"moved").unwrap(), (on_one.owns)(b"other").unwrap()), (true, false), "shard 1 answers only for its own place");
    for name in [&b"moved"[..], &b"other"[..]] {
        let anchors = owners.iter().filter(|owner| (owner.anchors)(name).unwrap()).count();
        assert_eq!(anchors, 1, "the anchor cell of a place lies with exactly one owner");
    }

    let home_only = pinned(vec![(ShardId::HOME, home.head().clone())]);
    assert_eq!(shards(&home_only, &[b"moved"]), None, "an owner the pin did not collect is missing evidence");
    assert_eq!(shards(&home_only, &[b"moved", b"other"]), None, "one uncollected owner of two is missing evidence, never a smaller replay");
}
