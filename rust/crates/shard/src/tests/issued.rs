//! Home's issued bounds (SHARD-v2 R60 §1 F1) over the loopback seam of [`remote`](super::remote): a shard writing its own database
//! takes no version above its durable issued bound, the bound rides the lease Mark and is raised to the lease's bound, a Mark
//! carries it into the placement map, and nothing lowers it.
//!
//! Unrun (no build in this lane). Guessed fixtures, marked GUESS: shards 1 and 2 staged by the loopback, each over its own database,
//! and the first write of shard 1 taking the first lease.

use super::remote_topology::Loopback;
use super::*;

/// The issued bounds every Mark in home's log names, in log order.
fn issued_in_log(loopback: &Loopback) -> Vec<Vec<rtdb_format::log_record::shard::MarkIssued>> {
    loopback.database.log.frames().into_iter().filter_map(|(_, frame)| match frame.record {
        Record::Shard(ShardRecord::Mark { issued, .. }) => Some(issued),
        _ => None,
    }).collect()
}

/// SHARD-v2 R60 §1 F1: a shard's first version within a lease raises its bound to the lease's, durable before the version is
/// taken, so the bound covers every version the shard wrote; a later version within the same lease raises nothing.
#[tokio::test]
async fn a_shard_s_versions_lie_within_its_durable_issued_bound_raised_to_the_lease() {
    let loopback = Loopback::new();
    let ports = loopback.staged(3).await;
    let mut one = loopback.database.writer_on(ShardId(1), 1, Arc::clone(&ports[&ShardId(1)]) as Arc<dyn ShardPort>).await;
    let first = Version(version(&one.transact(&[delete(b"a", ONE)]).await[0]));
    let home = &loopback.database.home;
    let (lease, _) = home.version_lease().expect("the first own-log grant took a lease");
    let bound = home.issued(ShardId(1)).expect("a shard writing its own database was issued a version");
    assert!(bound >= first, "the bound covers the version written");
    assert_eq!(bound, lease, "raised to the lease's bound, once per lease");
    assert_eq!(home.issued(ShardId(2)), None, "a shard issued nothing has no bound");

    let marks = issued_in_log(&loopback).len();
    let second = Version(version(&one.transact(&[delete(b"b", ONE)]).await[0]));
    assert!(second <= bound);
    assert_eq!(issued_in_log(&loopback).len(), marks, "a version within the bound writes no Mark");
    assert_eq!(home.issued(ShardId(1)), Some(bound));
}

/// SHARD-v2 R60 §1 F1: the bound is folded from the Marks into the placement map, so the map a home resumes from holds it, every
/// full Mark names it, and a delta Mark that names a shard never lowers its bound.
#[tokio::test]
async fn the_bound_is_carried_by_the_marks_into_the_placement_map_and_never_lowered() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let mut one = loopback.database.writer_on(ShardId(1), 1, Arc::clone(&ports[&ShardId(1)]) as Arc<dyn ShardPort>).await;
    version(&one.transact(&[delete(b"a", ONE)]).await[0]);
    let home = &loopback.database.home;
    let bound = home.issued(ShardId(1)).unwrap();
    assert_eq!(home.placement().issued(ShardId(1)), Some(bound.0), "home's metadata, which a root checkpoint snapshots, holds it");
    assert!(issued_in_log(&loopback).iter().flatten().any(|issued| issued.shard == ShardId(1) && issued.version == bound.0));
    for key in 0..MARK_FULL_EVERY {
        version(&one.transact(&[delete(&key.to_be_bytes(), ONE)]).await[0]);
        home.mark_through(Version(u64::MAX)).await.unwrap();
    }
    assert_eq!(home.issued(ShardId(1)), Some(bound), "Marks that raise nothing lower nothing");
    let full = loopback.database.log.frames().into_iter().rev().find_map(|(_, frame)| match frame.record {
        Record::Shard(ShardRecord::Mark { last_grant, issued, .. }) if last_grant.is_full() => Some(issued),
        _ => None,
    }).expect("a full Mark among the last K");
    assert!(full.iter().any(|issued| issued.shard == ShardId(1) && issued.version == bound.0), "a full Mark names every bound");
}
