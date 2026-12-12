//! The flush mail (SHARD-v2 R60 S3) over the loopback seam of [`remote`](super::remote): home posts `FlushThrough{c}` for an
//! owner seated on another node ([`Home::flush_through`]), the seat pulls it (`FlushWork`) under its epoch, and the root it
//! publishes is the answer: home settles the due once its root of roots lists a root that covers `c`, and
//! [`Home::await_shard_root`] waits for that root or refuses Busy.
//!
//! Unrun (no build in this lane). Guessed fixtures, marked GUESS: shard 2 seated on node B with its own database, as
//! `remote_scope` has it, and roots built by [`listed_root`], which home lists by [`Home::roots_listed`] as the flush pipeline
//! does after a root of roots.

use std::time::Duration;

use super::remote_topology::{HOME_DATABASE, Loopback};
use super::topology::listed_root;
use super::*;
use crate::{HomeSide, prepare_own};

const SEAT: ShardId = ShardId(2);

/// Shard 2, which owns the quarter from `0x80`, seated on node B under epoch 1 over its own database, home as node B sees it,
/// and the seat's writer.
async fn seated() -> (Loopback, Arc<dyn HomeSide>, ShardWriter) {
    let loopback = Loopback::new();
    let home = Arc::clone(&loopback.database.home);
    home.place_seated(vec![quarter(0x80)], SEAT, 1, "node-b".to_owned()).await.unwrap();
    prepare_own(&home, SEAT, &*loopback.shards(), HOME_DATABASE, 16).await.unwrap();
    let side = loopback.side(&home);
    let port = loopback.node_of(2, Arc::clone(&side)).await;
    let writer = loopback.database.writer_on(SEAT, 1, port as Arc<dyn ShardPort>).await;
    (loopback, side, writer)
}

/// SHARD-v2 R60 S3: the flush is pulled only by the seat under its epoch, a higher due supersedes a lower one, a repeated pull
/// is the same answer, and the root the seat publishes, once home's root of roots lists it, settles the due.
#[tokio::test]
async fn a_flush_is_pulled_by_its_seat_and_settled_by_the_root_it_publishes() {
    let (loopback, side, mut writer) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let v = Version(version(&writer.transact(&[delete(b"a", ONE)]).await[0]));
    assert_eq!(side.flush_work(SEAT, 1, None).await.unwrap().through, None, "nothing is owed before a post");

    home.flush_through(SEAT, v);
    home.flush_through(SEAT, Version(v.0 - 1));
    assert_eq!(side.flush_work(SEAT, 1, None).await.unwrap().through, Some(v), "a lower due is implied by the one held");
    assert_eq!(side.flush_work(SEAT, 1, None).await.unwrap().through, Some(v), "a pull repeated is the same answer");
    assert!(side.flush_work(SEAT, 2, None).await.is_err() && side.flush_work(ShardId(1), 1, None).await.is_err(), "only the seat under its epoch pulls");
    assert_eq!(home.flushes_owed(), vec![(SEAT, v)]);

    let below = listed_root(writer.head(), SEAT, Version(v.0 - 1));
    side.publish_shard_root(SEAT, 1, below.clone()).await.unwrap();
    home.roots_listed(&[below]);
    assert_eq!(side.flush_work(SEAT, 1, None).await.unwrap().through, Some(v), "a root below the seat's frame covers nothing of it");

    let covering = listed_root(writer.head(), SEAT, v);
    side.publish_shard_root(SEAT, 1, covering.clone()).await.unwrap();
    home.roots_listed(&[covering]);
    assert_eq!(side.flush_work(SEAT, 1, None).await.unwrap().through, None, "the listed root answered the due");
    assert!(home.flushes_owed().is_empty());
}

/// SHARD-v2 R60 S3: a quiet owner, whose stream holds nothing above its listed root and which is complete through the due, is
/// covered by the root it has: no flush of an equal root is asked of it.
#[tokio::test]
async fn a_quiet_owner_is_covered_by_the_root_it_has() {
    let (loopback, _side, writer) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let root = listed_root(writer.head(), SEAT, Version(1));
    home.roots_listed(&[root]);
    let line = home.stream_head(ShardId::HOME).unwrap_or(Version(1)).max(Version(2));
    assert!(home.root_covers(SEAT, line), "nothing of the seat lies above its root");
    home.flush_through(SEAT, line);
    assert_eq!(home.flush_owed(SEAT), None, "the due is settled by the root the quiet owner has");
}

/// SHARD-v2 R60 S3, A2: a wait for a covering root resolves once home's root of roots lists one, and is refused Busy
/// `rtdb.shard/root-uncovered` when its patience passes first, the flush staying posted.
#[tokio::test(start_paused = true)]
async fn a_wait_for_a_covering_root_resolves_once_listed_and_is_refused_busy_after_its_patience() {
    let (loopback, _side, mut writer) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let v = Version(version(&writer.transact(&[delete(b"a", ONE)]).await[0]));

    let refused = home.await_shard_root(SEAT, v, Duration::from_secs(1)).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::SHARD_ROOT_UNCOVERED);
    assert!(refused.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy)));
    assert_eq!(home.flush_owed(SEAT), Some(v), "the flush stays posted");

    let waiting = {
        let home = Arc::clone(&home);
        tokio::spawn(async move { home.await_shard_root(SEAT, v, Duration::from_secs(30)).await })
    };
    tokio::task::yield_now().await;
    home.roots_listed(&[listed_root(writer.head(), SEAT, v)]);
    waiting.await.unwrap().unwrap();
    assert_eq!(home.flush_owed(SEAT), None);
}

/// SHARD-v2 R60 F2: once a full Mark lands, an owner whose listed root lies below the previous full Mark's `w` and whose issued
/// bound lies above that root owes `FlushThrough{w_prev}`; an owner issued nothing owes none. (GUESS: shards 1 and 2 staged by
/// the loopback, shard 1 writing between Marks, no root of either listed.)
#[tokio::test]
async fn a_full_mark_posts_the_age_bounded_flush_to_every_lagging_owner() {
    let loopback = Loopback::new();
    let ports = loopback.staged(3).await;
    let mut one = loopback.database.writer_on(ShardId(1), 1, Arc::clone(&ports[&ShardId(1)]) as Arc<dyn ShardPort>).await;
    let home = Arc::clone(&loopback.database.home);
    for key in 0..(2 * MARK_FULL_EVERY) {
        version(&one.transact(&[delete(&key.to_be_bytes(), ONE)]).await[0]);
        home.mark_through(Version(u64::MAX)).await.unwrap();
    }
    let fulls: Vec<u64> = loopback.database.log.frames().into_iter().filter_map(|(_, frame)| match frame.record {
        Record::Shard(ShardRecord::Mark { w, last_grant, .. }) if last_grant.is_full() => Some(w),
        _ => None,
    }).collect();
    assert!(fulls.len() >= 2, "two full Marks landed: {fulls:?}");
    assert!(home.flush_owed(ShardId(1)).is_some_and(|through| through >= Version(fulls[0])), "the lagging writer owes a flush");
    assert_eq!(home.flush_owed(ShardId(2)), None, "an owner issued nothing owes no flush");
}

