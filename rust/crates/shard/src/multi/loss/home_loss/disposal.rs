//! The disposal of the retired owners of a lost home of shards (SHARD-v2 R60 §2 H5, R1), driven by the successor `D′`'s writer.
//!
//! D′'s birth records, under itself and under each owner, every database a `Prepare` of the lost home created
//! ([`rtdb_unit_store::crypt::lineage::retire_lost_owners`]). Such a database is retired the moment `D′` is born: nothing serves it,
//! but `D′`'s catalog holds its files by reference until `D′` rewrote them (`ForkMaterialized`), and a cursor hold `D′` carried
//! at or below `C` still reads them. So each is disposed of, through the one path every ended database takes
//! ([`ShardDatabases::drive_disposal`]), only once
//!
//! - `D′` materialized its fork ancestry: its head holds no fork edge and no cap; and
//! - every cursor hold of `D′` has read past `C`, or lapsed ([`lost_owner_disposable`]).
//!
//! The R1 receipt follows: `D′`'s history floor receipt settles only once every retired owner's disposal receipt is published and
//! its key leases are past (`rtdb_erasure`'s `certify_history_collection`), as a sharded database's waits on its retired shard
//! databases. Nothing here runs for a database that succeeds no lost home of shards, which is every database at N = 1.

use rtdb_fold_persisted::head::HeadState;
use rtdb_unit_store::crypt::lineage::{LostOwner, lost_owner_disposable, retired_owners_of};
use rtdb_value::{coord::Version, error::Result};
use rtdb_writer::{WriterCore, reclaim::WriterReclaim};
use uuid::Uuid;

use crate::{LogShardDatabases, ShardDatabases};

/// Drives to disposal every retired owner of the lost home `core`'s database succeeds whose disposal is due ([`due`]): ended if
/// not yet, then disposed of through `reclaim`, each step durable and idempotent, so a repeat after a crash resumes it. A database
/// that succeeds no lost home, and one whose retired owners are not due, changes nothing. One owner that fails does not hold the
/// others: the first error is answered after every due owner was tried.
pub(crate) async fn dispose_lost_owners(core: &WriterCore, reclaim: &dyn WriterReclaim) -> Result<()> {
    let head = core.state().transactions.head();
    if head.meta.succeeds_loss().is_none() {
        return Ok(());
    }
    let retired = retired_owners_of(core.unit_store().as_ref(), core.options().database).await?;
    let due = due(head, retired);
    if due.is_empty() {
        return Ok(());
    }
    let seat = core.segment_log().seat().ok_or_else(rtdb_log::no_writer)?;
    let databases = LogShardDatabases::over_reader(core, seat.log.clone())?;
    let mut failed = None;
    for owner in due {
        if let Err(error) = databases.drive_disposal(owner, reclaim).await {
            tracing::warn!(code = %error.code.name, %owner, "Could not drive a lost home's retired owner to disposal");
            failed.get_or_insert(error);
        }
    }
    failed.map_or(Ok(()), Err)
}

/// The retired owners of `retired` that `head`, the successor's, may dispose of (SHARD-v2 R60 §2 H5): `D′` materialized its
/// ancestry, and every live cursor hold it carries has read past the owner's cut. A cursor that has read nothing yet holds,
/// as one at or below the cut does; a hold that lapsed is no live pin.
fn due(head: &HeadState, retired: Vec<(Uuid, LostOwner)>) -> Vec<Uuid> {
    let materialized = head.meta.fork_edge().is_none() && head.meta.fork_caps().is_empty();
    let holds: Vec<Option<Version>> = head.meta.live_pins(None).filter(|(_, pin)| pin.cursor_started.is_some()).map(|(_, pin)| pin.after.map(Version)).collect();
    disposable(materialized, &holds, retired)
}

/// [`due`] over its two facts.
fn disposable(materialized: bool, holds: &[Option<Version>], retired: Vec<(Uuid, LostOwner)>) -> Vec<Uuid> {
    retired.into_iter()
        .filter(|(_, lost)| lost_owner_disposable(materialized, holds.iter().map(|after| after.map(|after| after.0)), lost.cut))
        .map(|(owner, _)| owner)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOST: Uuid = Uuid::from_u128(1);
    const SUCCESSOR: Uuid = Uuid::from_u128(2);

    fn retired(owner: u128, cut: Version) -> (Uuid, LostOwner) { (Uuid::from_u128(owner), LostOwner { lost: LOST, successor: SUCCESSOR, cut: cut.0 }) }

    /// SHARD-v2 R60 §2 H5 (unrun): no retired owner is due before the successor materialized its ancestry, whatever its holds say.
    #[test]
    fn nothing_is_due_before_the_successor_materialized() {
        assert!(disposable(false, &[], vec![retired(3, Version(30)), retired(4, Version(30))]).is_empty());
    }

    /// SHARD-v2 R60 §2 H5 (unrun): a carried cursor hold at or below an owner's cut, or one that read nothing yet, keeps that owner;
    /// once every hold read past the cut, or lapsed, it is due.
    #[test]
    fn a_carried_hold_keeps_the_owners_it_may_still_read_through_until_it_passes_the_cut() {
        let owners = || vec![retired(3, Version(30)), retired(4, Version(50))];
        assert_eq!(disposable(true, &[Some(Version(40))], owners()), vec![Uuid::from_u128(3)], "past 30, not past 50");
        assert!(disposable(true, &[Some(Version(30))], owners()).is_empty(), "at the cut it still reads the owner's files");
        assert!(disposable(true, &[None], owners()).is_empty(), "a cursor that read nothing yet holds at its start");
        assert_eq!(disposable(true, &[], owners()), vec![Uuid::from_u128(3), Uuid::from_u128(4)], "every hold lapsed");
    }
}
