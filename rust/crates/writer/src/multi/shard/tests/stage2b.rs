//! Stage 2, second part (SHARD-v1 §8, §9, V5, V7, V9) at N = 2 and N = 4 over memory shard databases: a split into a
//! new stage-2 shard lands its `Adopted` and copied tail in the receiver's own log, bounded by `U`; an own-log shard's
//! frames name its own log's positions, which its root's `through` and its own trim gate take; a follower merges the
//! streams across their logs, a fence and a new home's beacon proving a stream complete; and an append to an own log
//! whose outcome was lost is resolved definitely without the writer's reopen, by a takeover or by a failover's fence.

use std::{collections::BTreeMap, sync::Mutex};

use rtdb_format::log_record::shard::AdoptedTail;
use uuid::Uuid;

use super::*;

fn database_of(shard: u32) -> Uuid { Uuid::from_u128(0x6_0000 + u128::from(shard)) }

fn prefixes(start: u8, end: u8) -> PlaceRange {
    PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([end, 0, 0, 0]) }
}

/// The parts of a writer of `shard` under `epoch` over an empty head, reaching home through `port`: a receiver's base
/// before it adopts.
fn parts_on(database: &Database, shard: ShardId, epoch: u64, port: Arc<dyn ShardPort>) -> ShardWriterParts {
    let head = HeadState::empty(DatabaseId([3; 32]), FoldMeta::new([1; 16]), &database.store, PageCache::new(MemoryBudget::new(1 << 20)),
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
    }
}

/// The records `databases` holds of `shard`'s own stream in `database`, with their versions.
fn own_records(databases: &MemoryShardDatabases, database: Uuid, shard: u32) -> Vec<(Version, Record)> {
    databases.frames(database).unwrap().into_iter()
        .inspect(|(_, frame)| assert_eq!(frame.coordinates.stream.ordinal(), shard, "an own log holds its shard's stream only"))
        .map(|(lsn, frame)| (frame.version(lsn).unwrap(), frame.record)).collect()
}

/// A database whose shards `1..shards` own one quarter each from `0x40`; shard 1 stays in home's log and every other
/// shard writes its own log through `databases`.
async fn mixed(shards: u32, databases: &Arc<dyn ShardDatabases>) -> (Database, BTreeMap<ShardId, Arc<OwnLogPort>>) {
    let database = Database::new();
    let mut ports = BTreeMap::new();
    for shard in 1..shards {
        let first = 0x40 * u8::try_from(shard).unwrap();
        database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
        if shard > 1 {
            let port = move_to_own(&database.home, ShardId(shard), Arc::clone(databases), database_of(shard)).await.unwrap();
            ports.insert(ShardId(shard), Arc::new(port));
        }
    }
    (database, ports)
}

/// §9 split, stage 2, at N = 2 and N = 4: `Prepare` and `Stream` name the receiver's database before the `Place`; the
/// receiver's `Adopted` lands in its own log carrying the giver's tail copied, and none of the receiver's stream is in
/// home's log. A tail past `U` is refused before anything is adopted, and the handoff succeeds once `U` holds it.
#[tokio::test]
async fn a_split_into_stage_2_adopts_the_giver_s_tail_into_the_receiver_s_own_log_within_u() {
    for shards in [2u32, 4] {
        let memory = Arc::new(MemoryShardDatabases::new());
        let databases = Arc::clone(&memory) as Arc<dyn ShardDatabases>;
        let (database, _) = mixed(shards, &databases).await;
        let mut one = database.writer(ShardId(1), 1).await;
        let written = version(&one.transact(&[delete(b"a", ONE)]).await[0]);

        let receiver = ShardId(shards);
        let target = database_of(shards);
        let port = Arc::new(super::super::own_log::stream_to_own(&database.home, receiver, Arc::clone(&databases), target).await.unwrap());
        let handoff = split(&database.home, &mut one, receiver, vec![prefixes(0x40, 0x60)]).await.unwrap();
        let since = database.home.placement().stream_of(receiver).unwrap().since;
        assert!(since < handoff.place.0, "Prepare and Stream precede the Place (§9 step 1, N = {shards})");
        assert!(database.home.placement().prepared().next().is_none(), "the Stream named the prepared database");

        let mut fresh = ShardWriter::new(parts_on(&database, receiver, handoff.epoch, Arc::clone(&port) as Arc<dyn ShardPort>)).unwrap();
        let refused = adopt_own(&database.home, database.log.as_ref(), None, &handoff, &mut fresh, Version(0), 1).await.unwrap_err();
        assert_eq!(refused.code, SHARD_TAIL_OVER_U, "a copied tail past U is refused");
        assert!(!fresh.adopted(handoff.place) && fresh.applied_through() == Version(0), "nothing was adopted");

        let adopted = adopt_own(&database.home, database.log.as_ref(), None, &handoff, &mut fresh, Version(0), 16 << 20).await.unwrap().unwrap();
        assert_eq!(fresh.applied_through(), Version(written), "the receiver's state is the giver's through the Place (V8)");
        assert_eq!(adopt_own(&database.home, database.log.as_ref(), None, &handoff, &mut fresh, Version(0), 16 << 20).await.unwrap(), None,
            "Adopted is idempotent, keyed by the Place's version");
        let records = own_records(&memory, target, receiver.0);
        let (at, Record::Shard(ShardRecord::Adopted { place, from, tail: AdoptedTail::Copied(copies), .. })) = records[0].clone() else {
            panic!("the receiver's first own frame is its copied Adopted: {:?}", records[0]);
        };
        assert_eq!((at, place, from), (adopted.through, handoff.place.0, ShardId(1)));
        let copied: Vec<u64> = copies.iter().map(|bytes| rtdb_tx::log_entry::decode_copied(bytes).unwrap().0.0).collect();
        assert!(copied.contains(&written), "the giver's write is copied into the receiver's log");
        assert!(!database.log.frames().iter().any(|(_, frame)| frame.coordinates.stream.ordinal() == receiver.0),
            "home's log holds nothing of the receiver's stream");

        let served = version(&fresh.transact(&[delete(b"b", ONE)]).await[0]);
        assert!(served > adopted.through.0, "the receiver serves the moved places");
        assert!(memory.frames(target).unwrap().into_iter()
            .any(|(lsn, frame)| frame.version(lsn).unwrap().0 == served && super::super::writer::holds_transaction(&frame.sections)));
    }
}

/// §8 "Root of roots" and "Trim, stage 2": an own-log shard's last frame names a position of its own log, which its
/// next root's `through` takes; its own trim gate asks its flush once its own frames above its root exceed `U`, and
/// is satisfied by the root, whatever home's log holds.
#[tokio::test]
async fn an_own_log_shard_s_root_and_trim_are_its_own_log_s() {
    for shards in [2u32, 4] {
        let memory = Arc::new(MemoryShardDatabases::new());
        let databases = Arc::clone(&memory) as Arc<dyn ShardDatabases>;
        let (database, mut ports) = mixed(shards, &databases).await;
        let port = match ports.remove(&ShardId(shards - 1)) {
            Some(port) => port,
            None => Arc::new(move_to_own(&database.home, ShardId(1), Arc::clone(&databases), database_of(1)).await.unwrap()),
        };
        let shard = if shards == 2 { ShardId(1) } else { ShardId(shards - 1) };
        let anchor = Place::At([0x40 * u8::try_from(shard.0).unwrap() + 0x10, 0, 0, 0]);
        let gate = Arc::new(TrimGate::new(Arc::clone(&port) as Arc<dyn ShardPort>, TrimLedger::new(64, rtdb_value::coord::Lsn(1))));
        let mut writer = database.writer_on(shard, 1, Arc::clone(&gate) as Arc<dyn ShardPort>).await;
        let mut last = 0;
        for key in 0..8u8 {
            // Past 2U of its own frames above its root the shard's gate is closed to all but its one unchecked batch of the
            // round, and no round ends here: a refused write lands no frame, so only a landed one is the last.
            let receipt = writer.transact(&[delete(&[key; 16], anchor)]).await.remove(0);
            if receipt.is_ok() {
                last = version(&receipt);
            }
        }
        assert!(last > 0, "the shard landed frames");
        let (frame_version, frame_lsn) = writer.last_frame().expect("the shard noted its last frame");
        assert_eq!(frame_version, Version(last));
        let held = memory.frames(port.database()).unwrap();
        assert!(held.iter().any(|(lsn, frame)| *lsn == frame_lsn && frame.version(*lsn).unwrap() == frame_version),
            "the last frame's position is its own log's, where a root's `through` resumes its replay (N = {shards})");
        assert_eq!(gate.must_flush(), vec![shard], "past U of its own frames above its root, the shard flushes");

        // A root through the last frame, as `Sharded`'s flush records it in the shard's own gate.
        gate.rooted_at(shard, rtdb_value::coord::Lsn(frame_lsn.0));
        assert!(gate.must_flush().is_empty(), "the root covers its own log through its last frame");
    }
}

/// V5 across logs at N = 4: shard 2's failover bumps its epoch, a fence a follower reads off home's stream; a new home's
/// beacon is a frame of each moved stream above the old lease, so the old lease's void needs nothing more.
#[tokio::test]
async fn a_follower_across_four_logs_takes_a_fence_and_a_new_home_s_beacon_as_proof_of_completeness() {
    let memory = Arc::new(MemoryShardDatabases::new());
    let databases = Arc::clone(&memory) as Arc<dyn ShardDatabases>;
    let (database, mut ports) = mixed(4, &databases).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let mut three = database.writer_on(ShardId(3), 1, Arc::clone(&ports[&ShardId(3)]) as Arc<dyn ShardPort>).await;
    let third = version(&three.transact(&[delete(b"c", Place::At([0xd0, 0, 0, 0]))]).await[0]);
    let first = version(&one.transact(&[delete(b"a", ONE)]).await[0]);
    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let (_, successor) = fail_over_own(&database.home, Arc::clone(&databases), database_of(2), ShardId(2), &nodes, "a").await.unwrap();
    // The dead writer's port is fenced: its successor's appends what home owes shard 2 from now on.
    ports.insert(ShardId(2), Arc::new(successor));
    let (old_lease, _) = database.home.version_lease().unwrap();

    let reseated = reseat_in_memory_home(&database.home, &database.log, FoldMeta::new([1; 16])).unwrap();
    for port in ports.values() {
        port.follow(Arc::clone(&reseated));
    }
    reseated.beacon().await.unwrap();
    for (shard, port) in &ports {
        port.forwarded(*shard, Version(0), Version(0)).await.unwrap();
    }

    let home_frames: Vec<CommittedFrame> = database.log.frames().into_iter()
        .filter(|(_, frame)| frame.coordinates.stream == FrameStream::Home)
        .map(|(lsn, frame)| CommittedFrame { version: frame.version(lsn).unwrap(), lsn, record: frame.record, sections: frame.sections }).collect();
    let fenced = fences(&home_frames);
    assert!(fenced.contains_key(&ShardId(2)), "the failover's Place is a fence of shard 2");
    let one_frames = database.log.frames().into_iter()
        .filter(|(_, frame)| frame.coordinates.stream.ordinal() == 1)
        .map(|(lsn, frame)| CommittedFrame { version: frame.version(lsn).unwrap(), lsn, record: frame.record, sections: frame.sections }).collect();
    let mut reads = vec![
        StreamRead { shard: ShardId::HOME, frames: home_frames, fenced_through: Version(0) },
        StreamRead { shard: ShardId(1), frames: one_frames, fenced_through: Version(0) },
    ];
    for shard in [2u32, 3] {
        let since = Version(database.home.placement().stream_of(ShardId(shard)).unwrap().since);
        let reader = databases.reader(database_of(shard)).await.unwrap();
        let frames = tail_across(database.log.as_ref(), reader.as_ref(), ShardId(shard), since, Version(0), Version(u64::MAX)).await.unwrap();
        let read = StreamRead { shard: ShardId(shard), frames, fenced_through: fenced.get(&ShardId(shard)).copied().unwrap_or(Version(0)) };
        assert!(read.complete_through() > old_lease, "the beacon proves shard {shard} complete above the old lease");
        reads.push(read);
    }
    let merged = merge_streams(&reads, Version(0)).unwrap();
    let versions: Vec<(u32, u64)> = merged.frames.iter().map(|(shard, frame)| (shard.0, frame.version.0)).collect();
    assert!(third < first && first <= merged.frontier.0, "shard 1, in home's log, is the lagging stream: {merged:?}");
    assert!(versions.contains(&(3, third)) && versions.contains(&(1, first)), "{versions:?}");
    assert!(versions.windows(2).all(|pair| pair[0].1 < pair[1].1), "merged once each, in version order");
}

/// A shard database whose next append is lost: it lands, or not, and its caller learns neither.
struct Losing {
    inner: MemoryShardDatabases,
    /// `Some(true)` lands the next append and loses its answer; `Some(false)` loses it unlanded.
    next: Arc<Mutex<Option<bool>>>,
}

struct LosingSeat {
    seat: Arc<dyn HomeLog>,
    next: Arc<Mutex<Option<bool>>>,
}

#[async_trait::async_trait]
impl ShardDatabases for Losing {
    async fn create(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        Ok(Arc::new(LosingSeat { seat: self.inner.create(database).await?, next: Arc::clone(&self.next) }))
    }

    async fn take_over(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        Ok(Arc::new(LosingSeat { seat: self.inner.take_over(database).await?, next: Arc::clone(&self.next) }))
    }

    async fn dispose(&self, database: Uuid) -> Result<()> { self.inner.dispose(database).await }

    async fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> { MemoryShardDatabases::reader(&self.inner, database) }
}

#[async_trait::async_trait]
impl HomeLog for LosingSeat {
    fn next(&self) -> logkeeper_contract::Lsn { self.seat.next() }

    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        let lose = self.next.lock().unwrap().take();
        match lose {
            Some(lands) => {
                if lands {
                    self.seat.append(frames).await?;
                }
                Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, rtdb_log::LOG_UNKNOWN, "The append's answer was lost"))
            }
            None => self.seat.append(frames).await,
        }
    }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> { self.seat.stream_end(shard, after).await }
}

/// A database of `shards` whose shards other than home each write their own log through `databases`.
async fn all_own(shards: u32, databases: &Arc<dyn ShardDatabases>) -> (Database, BTreeMap<ShardId, Arc<OwnLogPort>>) {
    let database = Database::new();
    let mut ports = BTreeMap::new();
    for shard in 1..shards {
        let first = 0x40 * u8::try_from(shard).unwrap();
        database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
        let port = move_to_own(&database.home, ShardId(shard), Arc::clone(databases), database_of(shard)).await.unwrap();
        ports.insert(ShardId(shard), Arc::new(port));
    }
    (database, ports)
}

async fn submit_marker(port: &OwnLogPort, shard: ShardId, epoch: u64) -> (Version, Result<Option<Bound>>) {
    let granted = port.grant(ask(shard, epoch, HOME_EPOCH)).await.unwrap();
    let v = granted.grants[0].version;
    let batch = FrameBatch {
        terms: Default::default(), shard, epoch, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(v, Record::Beacon)],
    };
    (v, port.submit(batch).await)
}

/// V5 and V9 without the writer's reopen, at N = 2 and N = 4: an append to an own log whose answer was lost keeps the
/// shard incomplete through it, since it may still land; the port's own recovery takes the database over, which
/// fences the seat it went through, and reads the stream back: a frame that landed is the stream's, one that did not
/// is a hole, and either way the shard is complete through it again.
#[tokio::test]
async fn a_lost_own_append_is_resolved_by_a_takeover_without_the_writer_s_reopen() {
    for shards in [2u32, 4] {
        for lands in [true, false] {
            let next = Arc::new(Mutex::new(None));
            let losing = Arc::new(Losing { inner: MemoryShardDatabases::new(), next: Arc::clone(&next) });
            let databases = Arc::clone(&losing) as Arc<dyn ShardDatabases>;
            let (database, ports) = all_own(shards, &databases).await;
            let shard = ShardId(shards - 1);
            let port = &ports[&shard];

            *next.lock().unwrap() = Some(lands);
            let (v, lost) = submit_marker(port, shard, 1).await;
            assert_eq!(lost.unwrap_err().code, rtdb_log::LOG_UNKNOWN);
            assert!(!database.home.completeness(shard, v).await.unwrap(), "a lost append may still land (N = {shards})");
            assert_eq!(database.home.lost_floor(shard), Some(Version(v.0 - 1)));

            port.recover_lost().await.unwrap();
            assert_eq!(database.home.lost_floor(shard), None, "the takeover resolved it");
            assert!(database.home.completeness(shard, v).await.unwrap(), "landed or a hole, it is final");
            let held = losing.inner.frames(database_of(shard.0)).unwrap().into_iter()
                .any(|(lsn, frame)| frame.version(lsn).unwrap() == v);
            assert_eq!(held, lands);
            let forwarded = database.home.forwarded(shard, Version(0), Version(0)).await.unwrap();
            assert_eq!(forwarded.frames.iter().filter(|frame| frame.version == v).count(), usize::from(lands),
                "a landed frame is forwarded once, an unlanded one never");
            // The port goes on through its new seat.
            let (_, next_append) = submit_marker(port, shard, 1).await;
            next_append.unwrap().unwrap();
        }
    }
}

/// V9: a writer that dies after losing an append never reopens; its failover takes the database over and fences its
/// epoch, and the lost append is resolved from the log whose end they fixed.
#[tokio::test]
async fn a_dead_writer_s_lost_own_append_is_resolved_by_its_failover() {
    for shards in [2u32, 4] {
        let next = Arc::new(Mutex::new(None));
        let losing = Arc::new(Losing { inner: MemoryShardDatabases::new(), next: Arc::clone(&next) });
        let databases = Arc::clone(&losing) as Arc<dyn ShardDatabases>;
        let (database, ports) = all_own(shards, &databases).await;
        let shard = ShardId(1);
        *next.lock().unwrap() = Some(true);
        let (v, lost) = submit_marker(&ports[&shard], shard, 1).await;
        assert!(lost.is_err());
        assert!(!database.home.complete_through(shard, v));

        let nodes = vec!["a".to_owned(), "b".to_owned()];
        let (failed, _successor) = fail_over_own(&database.home, Arc::clone(&databases), database_of(1), shard, &nodes, "a").await.unwrap();
        assert_eq!(failed.epoch, 2);
        assert_eq!(database.home.lost_floor(shard), None, "the failover resolved the lost append (N = {shards})");
        assert!(database.home.complete_through(shard, v));
        assert_eq!(database.home.stream_head(shard), Some(v), "the append landed, so it is the stream's");
    }
}
