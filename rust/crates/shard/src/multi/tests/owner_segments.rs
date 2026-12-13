//! R79 §3.2 (S1, S2, S3, CR9): an owner's segment is registered with home after the head CAS that installed it and before its
//! first append there; home accepts a registration only from the shard's current epoch and seat; a later registration at the same
//! or a lower base supersedes; and home's own control records take versions while a resumed home awaits its shards. (Unrun;
//! fixtures follow `tests/failover.rs`.)

use std::{collections::BTreeMap, sync::Mutex, time::Duration};

use rtdb_shard_proof::SegmentEntry;

use super::*;
use crate::OwnerSegmentRegistrar;

/// Whether home's index places a frame at log position `at` of `shard`'s database under `epoch` in `segment`.
fn admits(home: &Home, shard: u32, epoch: u64, at: u64, segment: u8) -> bool {
    home.placement().segment_holding(shard, epoch, at).is_some_and(|bytes| SegmentEntry::from_bytes(bytes).segment == [segment; 16])
}

fn database_of(shard: u32) -> uuid::Uuid { uuid::Uuid::from_u128(0x7_0000 + u128::from(shard)) }

/// A database whose shards `1..shards` own one quarter each from `0x40` and each write their own log; with the ports.
async fn staged(shards: u32) -> (Database, Arc<MemoryShardDatabases>, BTreeMap<ShardId, Arc<OwnLogPort>>) {
    let database = Database::new();
    let databases = Arc::new(MemoryShardDatabases::new());
    let mut ports = BTreeMap::new();
    for shard in 1..shards {
        let first = 0x40 * u8::try_from(shard).unwrap();
        database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
        let port = crate::multi::own::own_log::stream_to_own(
            &database.home, ShardId(shard), Arc::clone(&databases) as Arc<dyn ShardDatabases>, database_of(shard), 16, None,
        ).await.unwrap();
        ports.insert(ShardId(shard), Arc::new(port));
    }
    (database, databases, ports)
}

fn entry(shard: u32, epoch: u64, base_lsn: u64, segment: u8) -> SegmentEntry {
    SegmentEntry { shard, epoch, base_lsn, segment: [segment; 16], genesis_digest: [segment; 32] }
}

fn refused(error: &Anomaly) -> bool { error.code == crate::errors::SEGMENT_REFUSED }

/// What a test registrar was asked to register.
#[derive(Default)]
pub(super) struct Recorded(Mutex<Vec<SegmentEntry>>);

impl Recorded {
    pub(super) fn registrar(self: &Arc<Self>, owner: ShardId, epoch: u64) -> Arc<OwnerSegmentRegistrar> {
        let recorded = Arc::clone(self);
        Arc::new(OwnerSegmentRegistrar::new(owner, epoch, move |entry| {
            let recorded = Arc::clone(&recorded);
            Box::pin(async move {
                recorded.0.lock().unwrap().push(entry);
                Ok(())
            })
        }))
    }
}

#[tokio::test]
async fn home_registers_a_segment_only_under_the_shard_s_current_epoch_and_seat() {
    let (database, _databases, _ports) = staged(2).await;
    let home = &database.home;
    assert!(home.register_segment(entry(1, 1, 30, 7), None).await.unwrap().is_some(), "the current epoch and seat register");
    assert!(admits(home, 1, 1, 31, 7));
    assert!(home.register_segment(entry(1, 1, 30, 7), None).await.unwrap().is_none(), "the standing entry appends nothing");
    assert!(refused(&home.register_segment(entry(1, 2, 30, 8), None).await.unwrap_err()), "an epoch home has not placed (forged)");
    assert!(refused(&home.register_segment(entry(1, 1, 40, 8), Some("zombie")).await.unwrap_err()), "a seat the Place did not record");
    assert!(refused(&home.register_segment(entry(0, 1, 40, 8), None).await.unwrap_err()), "home's own segments are not indexed");
    assert!(refused(&home.register_segment(entry(3, 1, 40, 8), None).await.unwrap_err()), "a shard no Place named");
    assert!(refused(&home.register_segment(entry(1, 1, 0, 8), None).await.unwrap_err()), "no segment starts at position 0");
    assert_eq!(home.placement().owner_segments().count(), 1, "nothing refused was indexed");
}

#[tokio::test]
async fn a_fenced_epoch_s_zombie_seat_is_refused_and_the_successor_s_epoch_registers() {
    let (database, databases, _ports) = staged(2).await;
    let home = &database.home;
    home.register_segment(entry(1, 1, 30, 7), None).await.unwrap();
    let shard = ShardId(1);
    assert_eq!(home.fence(shard, 1, None).await.unwrap_err().code, rtdb_log::errors::WRITER_FENCED);
    let (successor, _) = fail_over_own(home, databases, database_of(1), shard, 1, &["a".to_owned(), "b".to_owned()], "a").await.unwrap();
    let epoch = successor.epoch;
    assert!(refused(&home.register_segment(entry(1, 1, 60, 8), None).await.unwrap_err()), "the fenced epoch's seat is a zombie");
    home.register_segment(entry(1, epoch, 70, 9), None).await.unwrap();
    assert!(admits(home, 1, 1, 31, 7), "the old epoch's frames stay provable under the index (S1)");
    assert!(admits(home, 1, epoch, 70, 9));
    assert!(!admits(home, 1, 1, 61, 8), "the zombie's segment was never registered");
}

#[tokio::test]
async fn a_retried_roll_at_the_same_or_a_lower_base_leaves_one_segment_per_log_range() {
    let (database, _databases, _ports) = staged(2).await;
    let home = &database.home;
    home.register_segment(entry(1, 1, 30, 7), None).await.unwrap();
    home.register_segment(entry(1, 1, 50, 8), None).await.unwrap();
    home.register_segment(entry(1, 1, 45, 9), None).await.unwrap();
    let held: Vec<(u64, u8)> = home.placement().owner_segments().map(SegmentEntry::from_bytes).map(|entry| (entry.base_lsn, entry.segment[0])).collect();
    assert_eq!(held, [(30, 7), (45, 9)]);
}

/// A seat whose takeover a later one fenced lost its CAS: it registers nothing, and the winner registers its own segment.
#[tokio::test]
async fn a_seat_whose_takeover_lost_never_registers() {
    let (_database, databases, _ports) = staged(2).await;
    let lost = databases.take_over(database_of(1)).await.unwrap();
    let won = databases.take_over(database_of(1)).await.unwrap();
    let recorded = Arc::new(Recorded::default());
    assert!(lost.register_owner(recorded.registrar(ShardId(1), 1)).await.is_err());
    won.register_owner(recorded.registrar(ShardId(1), 1)).await.unwrap();
    won.register_owner(recorded.registrar(ShardId(1), 1)).await.unwrap();
    assert_eq!(recorded.0.lock().unwrap().len(), 1, "one registration per segment and epoch, the winner's");
}

/// CR9: a port registers its segment with home before the first frame lands there, under the epoch of the batch it appends.
#[tokio::test]
async fn a_port_registers_its_segment_before_its_first_append() {
    let (database, _databases, ports) = staged(2).await;
    let home_epoch = database.home.home_epoch();
    assert!(database.home.placement().newest_segment(1, 1).is_none(), "nothing appended, nothing registered");
    let version = ports[&ShardId(1)].grant(ask(ShardId(1), 1, home_epoch)).await.unwrap().grants[0].version;
    let batch = FrameBatch {
        terms: Default::default(), shard: ShardId(1), epoch: 1, home_epoch, released: Vec::new(),
        frames: vec![ShardFrame::record(version, Record::Beacon)],
    };
    ports[&ShardId(1)].submit(batch).await.unwrap();
    assert!(database.home.placement().newest_segment(1, 1).is_some(), "the shard's segment is registered under its epoch before the frame landed");
}

/// S3: a resumed home awaiting its shards' registration still appends its own control records, a successor's `OwnerSegment`
/// among them, so the registration it waits for is never circular with it; a failover successor then registers under its epoch.
#[tokio::test]
async fn a_resumed_home_registers_segments_while_it_awaits_its_shards_and_a_failover_combines_with_a_roll() {
    let (database, databases, ports) = staged(3).await;
    let new_home = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    assert_eq!(new_home.unregistered(), vec![ShardId(1), ShardId(2)]);
    tokio::time::timeout(Duration::from_secs(5), new_home.register_segment(entry(1, 1, 90, 4), None)).await
        .expect("home's control record is not held by the registration wait").unwrap();
    assert_eq!(new_home.unregistered(), vec![ShardId(1), ShardId(2)], "registering a segment is no V9′ registration");
    ports[&ShardId(1)].follow(Arc::clone(&new_home)).await.unwrap();
    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let (failed_over, successor) = fail_over_own(
        &new_home, Arc::clone(&databases) as Arc<dyn ShardDatabases>, database_of(2), ShardId(2), 1, &nodes, "a",
    ).await.unwrap();
    successor.forwarded(ShardId(2), Version(0), Version(0)).await.unwrap();
    assert!(new_home.placement().newest_segment(2, failed_over.epoch).is_some(), "the successor's segment registered under its epoch");
}


#[tokio::test]
async fn a_memory_seat_requires_its_own_durable_registration_before_appending() {
    use rtdb_history::frame_header::{FrameCoordinates, FrameStream};

    let databases = MemoryShardDatabases::new();
    let database = database_of(1);
    let seat = databases.create(database).await.unwrap();
    let owner = ShardId(1);
    let frame = |epoch| LoggedFrame::record(FrameCoordinates {
        stream: FrameStream::Shard { shard: std::num::NonZeroU32::new(owner.0).unwrap(), epoch, home_epoch: HOME_EPOCH.0 },
        offset: 0,
        ordinal: 0,
    }, Record::Beacon);
    assert_eq!(seat.append(vec![frame(1)]).await.unwrap_err().code, rtdb_log::errors::WRITER_FENCED);
    let refuses = OwnerSegmentRegistrar::new(owner, 1, |_| {
        Box::pin(async { Err(Anomaly::from_code(crate::errors::SEGMENT_REFUSED, "Home refused the segment")) })
    });
    assert!(seat.register_owner(Arc::new(refuses)).await.is_err());
    assert!(seat.append(vec![frame(1)]).await.is_err());
    assert!(databases.frames(database).unwrap().is_empty());

    let recorded = Arc::new(Recorded::default());
    seat.register_owner(recorded.registrar(owner, 1)).await.unwrap();
    assert!(seat.append(vec![frame(2)]).await.is_err());
    seat.append(vec![frame(1)]).await.unwrap();

    let successor = databases.take_over(database).await.unwrap();
    assert!(seat.append(vec![frame(1)]).await.is_err());
    assert!(successor.append(vec![frame(2)]).await.is_err());
    successor.register_owner(recorded.registrar(owner, 2)).await.unwrap();
    successor.append(vec![frame(2)]).await.unwrap();
    assert_eq!(databases.frames(database).unwrap().len(), 2);
    let registrations = recorded.0.lock().unwrap();
    assert_eq!(registrations.iter().map(SegmentEntry::key).collect::<Vec<_>>(), [(1, 1, 1), (1, 2, 2)]);
    assert_eq!(registrations[0].segment, 1_u128.to_be_bytes());
    assert_eq!(registrations[0].genesis_digest, [
        0x46, 0x0c, 0xcd, 0x5e, 0x1c, 0xed, 0x7b, 0x7c, 0x95, 0xb5, 0x8c, 0x1b, 0x75, 0xa5, 0x58, 0x99,
        0xc1, 0x5b, 0x70, 0xdd, 0xb7, 0xb8, 0xfd, 0x80, 0xfa, 0xc0, 0x5a, 0x32, 0xcf, 0xc1, 0xaa, 0x65,
    ]);
    assert_ne!(registrations[0].segment, registrations[1].segment);
}
