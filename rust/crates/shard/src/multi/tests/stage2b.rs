//! Stage 2, second part (SHARD-v1 §8, §9, V5, V7, V9) at N = 2 and N = 4 over memory shard databases: a split into a
//! new stage-2 shard lands its `Adopted` and copied tail in the receiver's own log, bounded by `U`; an own-log shard's
//! frames name its own log's positions, which its root's `through` and its own trim gate take; a follower merges the
//! streams across their logs, a fence and a new home's beacon proving a stream complete; and an append to an own log
//! whose outcome was lost is resolved definitely without the writer's reopen, by a takeover or by a failover's fence.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU32, sync::Mutex};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::{AdoptedTail, CopyKind, Share, ShareKind, XactOutcome};
use rtdb_history::frame_header::{FrameCoordinates, FrameStream};
use crate::owner::home::log::RecoveredAppend;
use rtdb_value::coord::SpaceId;
use uuid::Uuid;

use super::*;

fn database_of(shard: u32) -> Uuid { Uuid::from_u128(0x6_0000 + u128::from(shard)) }

fn prefixes(start: u8, end: u8) -> PlaceRange {
    PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([end, 0, 0, 0]) }
}

/// The parts of a writer of `shard` under `epoch` over an empty head, reaching home through `port`: a receiver's base
/// before it adopts.
pub(super) fn parts_on(database: &Database, shard: ShardId, epoch: u64, port: Arc<dyn ShardPort>) -> ShardWriterParts {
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

/// The records `databases` holds of `shard`'s own stream in `database`, with their versions.
fn own_records(databases: &MemoryShardDatabases, database: Uuid, shard: u32) -> Vec<(Version, Record)> {
    databases.frames(database).unwrap().into_iter()
        .inspect(|(_, frame)| assert_eq!(frame.coordinates.stream.ordinal(), shard, "an own log holds its shard's stream only"))
        .map(|(lsn, frame)| (frame.version(lsn).unwrap(), frame.record)).collect()
}

/// §9 split, stage 2, at N = 2 and N = 4: `Prepare` and `Stream` name the receiver's database before the `Place`; the
/// receiver's `Adopted` lands in its own log carrying the giver's tail copied, and none of the receiver's stream is in
/// home's log. A tail past `U` is refused before anything is adopted, and the handoff succeeds once `U` holds it.
#[tokio::test]
async fn a_split_into_stage_2_adopts_the_giver_s_tail_into_the_receiver_s_own_log_within_u() {
    for shards in [2u32, 4] {
        let memory = Arc::new(MemoryShardDatabases::new());
        let databases = Arc::clone(&memory) as Arc<dyn ShardDatabases>;
        let (database, ports) = all_own(shards, &databases).await;
        let giver_port = Arc::clone(&ports[&ShardId(1)]);
        let mut one = database.writer_on(ShardId(1), 1, Arc::clone(&giver_port) as Arc<dyn ShardPort>).await;
        let written = version(&one.transact(&[delete(b"a", ONE)]).await[0]);

        let receiver = ShardId(shards);
        let target = database_of(shards);
        let port = Arc::new(crate::multi::own::own_log::stream_to_own(&database.home, receiver, Arc::clone(&databases), target, None).await.unwrap());
        let handoff = split(&database.home, &mut one, receiver, vec![prefixes(0x40, 0x60)]).await.unwrap();
        let since = database.home.placement().stream_of(receiver).unwrap().since;
        assert!(since < handoff.place.0, "Prepare and Stream precede the Place (§9 step 1, N = {shards})");
        assert!(database.home.placement().prepared().next().is_none(), "the Stream named the prepared database");

        let mut fresh = ShardWriter::new(parts_on(&database, receiver, handoff.epoch, Arc::clone(&port) as Arc<dyn ShardPort>)).unwrap();
        let giver_log = giver_port.log();
        let refused = adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut fresh, Version(0), 1, None).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::SHARD_TAIL_OVER_U, "a copied tail past U is refused");
        assert!(!fresh.adopted(handoff.place) && fresh.applied_through() == Version(0), "nothing was adopted");

        let adopted = adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut fresh, Version(0), 16 << 20, None)
            .await.unwrap().unwrap();
        assert_eq!(fresh.applied_through(), Version(written), "the receiver's state is the giver's through the Place (V8)");
        assert_eq!(adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), one.head(), &handoff, &mut fresh, Version(0), 16 << 20, None).await.unwrap(), None,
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
            .any(|(lsn, frame)| frame.version(lsn).unwrap().0 == served && crate::owner::writer::holds_transaction(&frame.sections)));
    }
}

/// §8 "Root of roots" and "Trim, stage 2": an own-log shard's last frame names a position of its own log, which its
/// next root's `through` takes, whatever home's log holds. (The own gate asking its flush past `U` is tested at the
/// ledger, in `flush.rs`.)
#[tokio::test]
async fn an_own_log_shard_s_root_and_trim_are_its_own_log_s() {
    // This test is about an own log's positions, its root's `through` and its trim, not about `U`: `U` is far above
    // the eight frames written. The account's own `U` is tested in `flush.rs` and `topology.rs`.
    const OWN_LOG_U: u64 = 1 << 20;
    for shards in [2u32, 4] {
        let memory = Arc::new(MemoryShardDatabases::new());
        let databases = Arc::clone(&memory) as Arc<dyn ShardDatabases>;
        let (database, mut ports) = all_own(shards, &databases).await;
        let port = ports.remove(&ShardId(shards - 1)).expect("every shard other than home writes its own log");
        let shard = if shards == 2 { ShardId(1) } else { ShardId(shards - 1) };
        let anchor = Place::At([0x40 * u8::try_from(shard.0).unwrap() + 0x10, 0, 0, 0]);
        let gate = Arc::new(UnpublishedGate::new(Arc::clone(&port) as Arc<dyn ShardPort>, OWN_LOG_U));
        let mut writer = database.writer_on(shard, 1, Arc::clone(&gate) as Arc<dyn ShardPort>).await;
        let mut last = 0;
        for key in 0..8u8 {
            last = version(&writer.transact(&[delete(&[key; 16], anchor)]).await[0]);
        }
        let (frame_version, frame_lsn) = writer.last_frame().expect("the shard noted its last frame");
        assert_eq!(frame_version, Version(last));
        let held = memory.frames(port.database()).unwrap();
        assert!(held.iter().any(|(lsn, frame)| *lsn == frame_lsn && frame.version(*lsn).unwrap() == frame_version),
            "the last frame's position is its own log's, where a root's `through` resumes its replay (N = {shards})");
        assert!(!gate.must_flush(), "far under U of its own frames above its root, the shard flushes nothing");

        // A root through the last frame, as `Sharded`'s flush records it in the shard's own gate.
        gate.rooted_at(rtdb_value::coord::Lsn(frame_lsn.0));
        assert!(!gate.must_flush(), "the root covers its own log through its last frame");
    }
}

/// V5 across logs at N = 4: shard 2's failover bumps its epoch, a fence a follower reads off home's stream; a new home's
/// beacon is a frame of each moved stream above the old lease, so the old lease's void needs nothing more.
#[tokio::test]
async fn a_follower_across_four_logs_takes_a_fence_and_a_new_home_s_beacon_as_proof_of_completeness() {
    let memory = Arc::new(MemoryShardDatabases::new());
    let databases = Arc::clone(&memory) as Arc<dyn ShardDatabases>;
    let (database, mut ports) = all_own(4, &databases).await;
    let mut one = database.writer_on(ShardId(1), 1, Arc::clone(&ports[&ShardId(1)]) as Arc<dyn ShardPort>).await;
    let mut three = database.writer_on(ShardId(3), 1, Arc::clone(&ports[&ShardId(3)]) as Arc<dyn ShardPort>).await;
    let third = version(&three.transact(&[delete(b"c", Place::At([0xd0, 0, 0, 0]))]).await[0]);
    let first = version(&one.transact(&[delete(b"a", ONE)]).await[0]);
    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let (_, successor) = fail_over_own(&database.home, Arc::clone(&databases), database_of(2), ShardId(2), 1, &nodes, "a").await.unwrap();
    // The dead writer's port is fenced: its successor's appends what home owes shard 2 from now on.
    ports.insert(ShardId(2), Arc::new(successor));
    let (old_lease, _) = database.home.version_lease().unwrap();

    let reseated = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    for port in ports.values() {
        port.follow(Arc::clone(&reseated)).await.unwrap();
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
    let marks = Marks::read(&home_frames, None);
    let mut reads = vec![StreamRead { shard: ShardId::HOME, frames: home_frames, fenced_through: Version(0) }];
    for shard in [1u32, 2, 3] {
        let reader = databases.reader(database_of(shard)).await.unwrap();
        let frames = own_tail(reader.as_ref(), ShardId(shard), Version(0), Version(u64::MAX)).await.unwrap();
        let read = StreamRead { shard: ShardId(shard), frames, fenced_through: fenced.get(&ShardId(shard)).copied().unwrap_or(Version(0)) };
        assert!(read.reached() > old_lease, "the beacon proves shard {shard} complete above the old lease");
        reads.push(read);
    }
    let merged = merge_streams(&reads, &marks, Version(0)).unwrap();
    let versions: Vec<(u32, u64)> = merged.frames.iter().map(|(shard, frame)| (shard.0, frame.version.0)).collect();
    assert!(third < first && first <= merged.frontier.0, "shard 1 holds the lowest frame, and every stream is complete above it: {merged:?}");
    assert!(versions.contains(&(3, third)) && versions.contains(&(1, first)), "{versions:?}");
    assert!(versions.windows(2).all(|pair| pair[0].1 < pair[1].1), "merged once each, in version order");
}

/// A shard database whose next append is lost: it lands, or not, and its caller learns neither.
struct Losing {
    inner: MemoryShardDatabases,
    next: Arc<Mutex<Option<LostAppend>>>,
}

struct LosingSeat {
    seat: Arc<dyn HomeLog>,
    next: Arc<Mutex<Option<LostAppend>>>,
    unknown: Mutex<Option<RecoveredAppend>>,
}

enum LostAppend {
    Full,
    Prefix(usize),
}

impl HeldParts for Losing {
    fn held(&self, _: Uuid) -> Option<rtdb_unit_store::held_answers::HeldAnswers> { None }
}

#[async_trait::async_trait]
impl ShardDatabases for Losing {
    async fn create(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        Ok(Arc::new(LosingSeat { seat: self.inner.create(database).await?, next: Arc::clone(&self.next), unknown: Mutex::new(None) }))
    }

    async fn take_over(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        Ok(Arc::new(LosingSeat { seat: self.inner.take_over(database).await?, next: Arc::clone(&self.next), unknown: Mutex::new(None) }))
    }

    async fn dispose(&self, database: Uuid) -> Result<()> { self.inner.dispose(database).await }

    async fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> { MemoryShardDatabases::reader(&self.inner, database) }

    async fn retained_floor(&self, database: uuid::Uuid) -> Result<Version> { self.inner.retained_floor(database).await }
    async fn reference(&self, referrer: Option<Uuid>, owner: Uuid) -> Result<()> { self.inner.reference(referrer, owner).await }
}

#[async_trait::async_trait]
impl HomeLog for LosingSeat {
    async fn confirm_lease_epoch(&self) -> Result<WriterEpoch> { self.seat.confirm_lease_epoch().await }

    fn installed_epoch(&self) -> Option<WriterEpoch> { self.seat.installed_epoch() }

    fn next(&self) -> logkeeper_contract::Lsn { self.seat.next() }

    async fn register_owner(&self, registrar: Arc<dyn rtdb_log::seat::SegmentRegistrar>, shard: ShardId, epoch: u64) -> Result<()> {
        self.seat.register_owner(registrar, shard, epoch).await
    }

    async fn version_ceiling(&self) -> Result<Option<Version>> { self.seat.version_ceiling().await }

    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> { self.seat.raise_version_ceiling(ceiling).await }

    async fn append(&self, mut frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        let lose = self.next.lock().unwrap().take();
        if self.unknown.lock().unwrap().is_some() {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The seat needs reseal before another send"));
        }
        let Some(lose) = lose else { return self.seat.append(frames).await };
        if let LostAppend::Prefix(landed) = lose {
            frames.truncate(landed);
        }
        let appended = if frames.is_empty() { None } else { Some(self.seat.append(frames).await?) };
        let end = logkeeper_contract::Lsn(self.seat.next().0.saturating_sub(1));
        *self.unknown.lock().unwrap() = Some(RecoveredAppend { end, appended });
        Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The append's answer was lost"))
    }

    async fn recover_append(&self, _: logkeeper_contract::Lsn) -> Result<Option<RecoveredAppend>> {
        Ok(self.unknown.lock().unwrap().take())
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
        let port = crate::multi::own::own_log::stream_to_own(&database.home, ShardId(shard), Arc::clone(databases), database_of(shard), None).await.unwrap();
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

            *next.lock().unwrap() = Some(if lands { LostAppend::Full } else { LostAppend::Prefix(0) });
            let (v, lost) = submit_marker(port, shard, 1).await;
            assert_eq!(lost.unwrap_err().code, rtdb_log::errors::LOG_UNKNOWN);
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
        *next.lock().unwrap() = Some(LostAppend::Full);
        let (v, lost) = submit_marker(&ports[&shard], shard, 1).await;
        assert!(lost.is_err());
        assert!(!database.home.complete_through(shard, v));

        let nodes = vec!["a".to_owned(), "b".to_owned()];
        let (failed, _successor) = fail_over_own(&database.home, Arc::clone(&databases), database_of(1), shard, 1, &nodes, "a").await.unwrap();
        assert_eq!(failed.epoch, 2);
        assert_eq!(database.home.lost_floor(shard), None, "the failover resolved the lost append (N = {shards})");
        assert!(database.home.complete_through(shard, v));
        assert_eq!(database.home.stream_head(shard), Some(v), "the append landed, so it is the stream's");
    }
}

#[tokio::test]
async fn a_lost_participant_copy_is_settled_before_a_later_append_on_the_same_seat() {
    for lands in [true, false] {
        let next = Arc::new(Mutex::new(None));
        let losing = Arc::new(Losing { inner: MemoryShardDatabases::new(), next: Arc::clone(&next) });
        let databases = Arc::clone(&losing) as Arc<dyn ShardDatabases>;
        let (database, ports) = all_own(2, &databases).await;
        let home = ShardId::HOME;
        let participant = ShardId(1);
        let port = &ports[&participant];
        let seat = port.log();
        let participants = BTreeSet::from([home, participant]);
        let granted = database.home.grant_xact(XactAsk { guards: BTreeSet::new(),
            shard: home, epoch: HOME_EPOCH.0, home_epoch: HOME_EPOCH, globals_through: Version(0),
            applied_through: Version(0), vector_seen: 0,
            ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
            joined: Vec::new(), transaction: [6; 32], participants: participants.clone(), span: None, scoped: None,
        }).await.unwrap();
        let grant = granted.grants[0];
        port.forwarded(participant, Version(0), Version(0)).await.unwrap();
        database.home.xact_ready(grant.version).await.unwrap();
        let refusal = Record::Shard(ShardRecord::Xact {
            v: grant.version.0, transaction: [6; 32], coordinator: home, outcome: XactOutcome::Refuse,
            // R87 X.37.1: home's is the Coordinator share, the participant's a Holder at the slots Home's take reserved for it.
            writes: participants.into_iter().map(|shard| Share {
                kind: if shard == home {
                    ShareKind::Coordinator
                } else {
                    ShareKind::Holder(*granted.holders.get(&shard).expect("Home's take reserved the holder's slots"))
                },
                hold: None, shard, payload: vec![], sections: Vec::new(),
            }).collect(),
            scoped: None,
        });
        database.home.submit(FrameBatch {
            terms: Default::default(), shard: home, epoch: HOME_EPOCH.0, home_epoch: HOME_EPOCH,
            frames: vec![ShardFrame::record(grant.terminal.unwrap(), refusal)], released: Vec::new(),
        }).await.unwrap().unwrap();

        *next.lock().unwrap() = Some(if lands { LostAppend::Full } else { LostAppend::Prefix(0) });
        let (later, result) = submit_marker(port, participant, 1).await;
        result.unwrap().unwrap();
        assert!(Arc::ptr_eq(&seat, &port.log()));
        let records = own_records(&losing.inner, database_of(1), 1);
        let copies: Vec<_> = records.iter().filter(|(_, record)| matches!(
            record, Record::Shard(ShardRecord::Copy { v, kind: CopyKind::Refuse }) if *v == grant.version.0
        )).collect();
        assert_eq!(copies.len(), 1);
        assert!(copies[0].0 < later);
    }
}

#[tokio::test]
async fn resealing_a_terminal_and_held_batch_retries_only_the_unsettled_suffix() {
    let first = Lsn(10);
    let second = Lsn(11);
    let stream = FrameStream::Shard { shard: NonZeroU32::new(1).unwrap(), epoch: 1, home_epoch: HOME_EPOCH.0 };
    let terminal = LoggedFrame::record(
        FrameCoordinates { stream, offset: 30, ordinal: 0 },
        Record::Shard(ShardRecord::Copy { v: 37, kind: CopyKind::Refuse }),
    );
    let held = LoggedFrame::record(
        FrameCoordinates { stream, offset: 31, ordinal: 0 },
        Record::Shard(ShardRecord::Held { hold: None,
            v: 44, coordinator: ShardId::HOME, coordinator_epoch: HOME_EPOCH.0,
            transaction: [6; 32], terminal_at: 46, terminal_time: rtdb_value::timestamp::Timestamp(80),
        }),
    );
    for lost in [LostAppend::Prefix(0), LostAppend::Prefix(1), LostAppend::Full] {
        let log = Arc::new(MemoryHomeLog::starting_at(first));
        let seat = LosingSeat {
            seat: log.clone(),
            next: Arc::new(Mutex::new(Some(lost))),
            unknown: Mutex::new(None),
        };
        OwnLogPort::append_xact_batch(&seat, first, vec![terminal.clone(), held.clone()]).await.unwrap();
        assert_eq!(log.frames(), vec![(first, terminal.clone()), (second, held.clone())]);
        assert!(seat.unknown.lock().unwrap().is_none());
    }
}
