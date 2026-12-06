use rtdb_format::log_record::shard::AdoptedTail;

use super::*;

/// The parts of a writer for `shard` under `epoch` over an empty head: the state at the newest root of a shard that
/// never flushed, whose version frontier is 0.
fn parts(database: &Database, shard: ShardId, epoch: u64) -> ShardWriterParts {
    let head = HeadState::empty(DatabaseId([3; 32]), FoldMeta::new([1; 16]), &database.store, PageCache::new(MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_testkit::keys::lineage_keys());
    ShardWriterParts {
        shard, epoch, home_epoch: HOME_EPOCH,
        durable: TransactState::new(head, MemoryBudget::new(1 << 24)),
        unpublished: UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap(),
        buffers: Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, &rtdb_testkit::TestHostClock)),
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

    let release = FrameBatch {
        shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, frames: Vec::new(), released: vec![granted.grants[0].version],
    };
    database.home.submit(release).await.unwrap();
    assert!(database.home.complete_through(ShardId(1), later.place), "a released version is a hole (V5)");
}
