//! P2′: how long a merged giver's database is retained (SHARD-v2 R60 P1 §4, S5).
//!
//! A merge gives a shard's last cells back to home at its `Place`, at `v_m`, and composes the giver's root into home's catalog
//! at its `Adopted`. The giver still answers the moved cells at every cut below `v_m`: a birth at a cut `C < v_m` (a declared
//! loss of home, D′) lists the giver's root among the owners at `C`, gives the giver's database an H2 transient seat and flushes
//! it to `C`. So the giver's database is retained, undisposed and seatable, until no later `C` can lie below `v_m`:
//!
//! - home's checkpoint covers the merge: its `Stream{giver -> nil}`, which lies above the `Adopted` that composed the giver's
//!   root, so a replay of home from durable state alone never needs the giver again; and
//! - every owner's durable root frontier, home's checkpoint included, is at or above `v_m⁺`, the first version of the line whose
//!   time exceeds `t(v_m)`.
//!
//! Then every later `C` is at or above `v_m`: a cut is at or below every owner's durable frontier (RC4, the lost owners' `f_s`),
//! and RC6 snaps it to the last version of a time, so a `C` at or above `v_m⁺ - 1` stays at or above `v_m` (`v_m⁺ - 1` shares
//! `v_m`'s time, or is `v_m`). The rule is on `v_m⁺`, never on `v_m`: a frontier at `v_m` could still be snapped below it.
//!
//! The retired-database pass ([`super::Sharded::collect_own_databases`]) asks [`giver_disposable`] before it drives a merged
//! giver's disposal. A database no merge retired (one a `Prepare` orphaned, one lost to a successor) answers nothing below any
//! cut a birth can take, and is disposed of as before.

use crate::write::placement::PlacementFold;
use rtdb_fold_persisted::history::MergedStream;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::coord::Version;

/// Whether P2′ holds for `merged`, a giver a merge retired: its merge finished, `home_checkpoint` (the frontier of home's newest
/// checkpoint) covers the `Stream` that ended it, and that checkpoint and every one of `owners` (each current owner with the
/// frontier of its newest durable root, `None` for one with no root) lies at or above `after`, a version at or above `v_m⁺` home's
/// line answers (`Home::line_after`), `None` while the line shows none yet. Anything unknown keeps the giver.
pub(crate) fn giver_disposable(
    merged: &MergedStream, home_checkpoint: Option<Version>, after: Option<Version>, owners: &[(ShardId, Option<Version>)],
) -> bool {
    let (Some(ended), Some(checkpoint), Some(after)) = (merged.ended(), home_checkpoint, after) else { return false };
    checkpoint.0 >= ended && checkpoint >= after && owners.iter().all(|(_, frontier)| frontier.is_some_and(|frontier| frontier >= after))
}

/// Z3 needs the giver's batch times when a later floor may still cross its merge.
/// A pre-cutover merge already precedes the starting floor.
pub(crate) fn giver_batch_times_needed(
    merged: &MergedStream, cutover: Option<Version>, floor: Option<Version>,
) -> bool {
    let place = Version(merged.place());
    cutover.is_some_and(|cutover| place > cutover && floor.is_none_or(|floor| place > floor))
}

/// The version a `CarriesFolded` folds through (SHARD-v2 R60 P1 K-a): the newest `Place` of `placement`'s trail above `after` whose
/// `v⁺`, as `line_after` answers it, lies at or below `settled`, the lowest durable frontier of home's checkpoint and every owner. A
/// carry is made only at a `Place`, so no other version holds one; `line_after` is monotone in its version, so the newest settled
/// `Place` is the one whose `v⁺` is settled. `None` where none settled since `after`, or the trail is trimmed past them.
pub(crate) fn foldable_through(
    placement: &rtdb_fold_persisted::history::ShardPlacement, after: Version, settled: Version, line_after: impl Fn(Version) -> Option<Version>,
) -> Option<Version> {
    placement.changes(after.0, settled.0).into_iter().rev()
        .map(|change| Version(change.version))
        .find(|place| line_after(*place).is_some_and(|plus| plus <= settled))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A giver merged at `v_m` = 20, its `Stream{-> nil}` at 25 (guessed fixture: built through the placement fold).
    fn merged(ended: bool) -> MergedStream {
        let mut placement = rtdb_fold_persisted::history::ShardPlacement::default();
        placement = placement.fold_record(&rtdb_format::log_record::shard::ShardRecord::Stream {
            shard: ShardId(1), database: uuid::Uuid::from_bytes([7; 16]),
        }, 5).unwrap();
        placement = placement.fold_record(&place(ShardId(1), 1), 10).unwrap();
        placement = placement.fold_record(&place(ShardId::HOME, 0), 20).unwrap();
        if ended {
            placement = placement.fold_record(&rtdb_format::log_record::shard::ShardRecord::Stream {
                shard: ShardId(1), database: uuid::Uuid::nil(),
            }, 25).unwrap();
        }
        placement.merged_stream(uuid::Uuid::from_bytes([7; 16])).expect("the merge recorded its giver")
    }

    fn place(shard: ShardId, epoch: u64) -> rtdb_format::log_record::shard::ShardRecord {
        rtdb_format::log_record::shard::ShardRecord::Place {
            places: vec![rtdb_format::log_record::shard::PlaceRange::Prefixes { start: [5, 0, 0, 0], end: Some([6, 0, 0, 0]) }],
            shard, epoch, seat: None,
        }
    }

    /// SHARD-v2 R60 P1 §4 P2′ (unrun; the record constructors are guessed): the giver is kept until its merge finished, home's
    /// checkpoint covers the `Stream` that ended it, and home and every owner are durably at or above `v_m⁺`, never `v_m`.
    #[test]
    fn a_merged_giver_is_disposed_of_only_once_home_and_every_owner_are_rooted_at_or_above_v_m_plus() {
        let owners = |frontier: u64| vec![(ShardId(2), Some(Version(frontier)))];
        // v_m = 20; v⁺ = 23, the first version whose time exceeds t(20).
        assert!(giver_disposable(&merged(true), Some(Version(30)), Some(Version(23)), &owners(23)), "P2′ holds");
        assert!(!giver_disposable(&merged(false), Some(Version(30)), Some(Version(23)), &owners(23)), "a merge in flight keeps its giver");
        assert!(!giver_disposable(&merged(true), Some(Version(24)), Some(Version(23)), &owners(23)),
            "home's checkpoint does not cover the Stream that ended the merge");
        assert!(!giver_disposable(&merged(true), Some(Version(30)), Some(Version(23)), &owners(20)),
            "an owner rooted at v_m but below v_m⁺ keeps the giver: P2′ is on v_m⁺, not v_m");
        assert!(!giver_disposable(&merged(true), Some(Version(30)), Some(Version(23)), &[(ShardId(2), None)]), "an unrooted owner keeps it");
        assert!(!giver_disposable(&merged(true), Some(Version(30)), None, &owners(40)), "a line that shows no v⁺ yet keeps it");
        assert!(!giver_disposable(&merged(true), None, Some(Version(23)), &owners(40)), "no checkpoint of home keeps it");
    }

    #[test]
    fn a_checked_placed_floor_keeps_the_giver_batch_times_until_its_merge() {
        let merged = merged(true);
        assert!(giver_batch_times_needed(&merged, Some(Version(10)), None));
        assert!(giver_batch_times_needed(&merged, Some(Version(10)), Some(Version(19))));
        assert!(!giver_batch_times_needed(&merged, Some(Version(10)), Some(Version(20))));
        assert!(!giver_batch_times_needed(&merged, Some(Version(30)), Some(Version(5))));
        assert!(!giver_batch_times_needed(&merged, None, None));
    }

    /// SHARD-v2 R60 P1 K-a (unrun): the carries fold through the newest `Place` whose `v⁺` every durable frontier reached, never one whose
    /// `v` alone it reached, and never again through one already logged.
    #[test]
    fn the_carries_fold_through_the_newest_place_settled_on_v_plus() {
        let mut placement = rtdb_fold_persisted::history::ShardPlacement::default();
        placement = placement.fold_record(&place(ShardId(1), 1), 10).unwrap();
        placement = placement.fold_record(&place(ShardId::HOME, 0), 20).unwrap();
        // v⁺ of each Place is three versions above it.
        let plus = |v: Version| Some(Version(v.0 + 3));
        assert_eq!(foldable_through(&placement, Version(0), Version(23), plus), Some(Version(20)), "20⁺ = 23 is settled");
        assert_eq!(foldable_through(&placement, Version(0), Version(21), plus), Some(Version(10)),
            "a frontier at 21 reaches the Place at 20 but not its v⁺: the carries fold only through 10");
        assert_eq!(foldable_through(&placement, Version(20), Version(40), plus), None, "nothing settled since the last fold");
        assert_eq!(foldable_through(&placement, Version(0), Version(40), |_| None), None, "a line that shows no v⁺ folds nothing");
    }
}
