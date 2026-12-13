//! What each shard has collected, on home's version line (SHARD-v2 R1 at N > 1, A13, A21).
//!
//! A history floor raise is a receipt only once every copy below it is unreadable. Home's own collection certifies its
//! database; this is the other half, one value per shard: the position `p` on home's line such that every copy of the
//! shard's stream strictly below `p` is dropped and settled in the shard's storage. Home hands the values to
//! `Reclamation::collect_confirmed_with_shard_evidence`, which takes their minimum with its own bound. A shard that reports
//! nothing, or reports below the raise, leaves the receipt pending: **evidence is never assumed**.
//!
//! # Every storage incarnation counts
//!
//! A shard's storage is a Logkeeper database. Three things change who holds a shard's stream, and each has a rule:
//!
//! - **Failover and re-seating** take the same database over (a `Hot` seal fences the earlier writer's seat), so one
//!   database head covers every writer seat the shard ever had. Its settled physical collection prefix is the evidence.
//! - **A merge** gives the stream back to home's log (`Stream` of the nil id) and disposes of the database. The placement
//!   map keeps the database as a *retired* incarnation of the shard ([`ShardPlacement::retired_of`]), durably, and the
//!   shard is covered only once each retired database reports [`OwnStorage::Gone`]: erased, nothing left to collect. One
//!   that is merely ended, or unreadable, holds the receipt back.
//! - **A split** after a merge names a new database for the same shard number; the retired one still counts.
//!
//! So a shard's evidence is its current database's mapped position, and exists only while every retired database is gone.
//! A shard whose stream lives in home's own log has no storage of its own: its frames are home's, which the pass the
//! evidence joins already bounds, so it covers the whole raise.
//!
//! # Mapping a shard's log position onto home's line
//!
//! The database certifies a position `c` of its own log. The shard's newest root (`frontier`, `through`) maps it:
//!
//! - the root covers the shard's own log (`frontier` above the version of the `Stream` that named the database) and
//!   `c > through`: the log up to the root's checkpoint is collected, and the root covers every version up to `frontier`,
//!   so the shard has collected below `frontier`;
//! - the root covers it and `c <= through`: frames the root covers may still lie in the log, and a trim may have dropped
//!   the ones whose versions would place `c`, so the only version below which the shard has surely collected is the
//!   `Stream`'s own;
//! - no root covers the log: nothing was trimmed, so the log holds every frame, and `c` falls on the first frame at or
//!   above it. No such frame means the shard's stream is collected through its end, and nothing at or below the raise is
//!   left.
//!
//! The root may be older than the shard's newest: an older root has a lower `frontier` and `through`, which can only lower
//! the mapped position.

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::catalog::ShardRoot;
use rtdb_value::coord::Version;

use crate::{CommittedFrame, OwnStorage};

/// What home read of one shard's storage.
#[derive(Debug)]
pub(crate) struct ShardStorageView {
    /// The database that holds the shard's stream now; `None` while the stream lives in home's log.
    pub(crate) current: Option<CurrentIncarnation>,
    /// Each retired database's storage, `None` where it could not be read.
    pub(crate) retired: Vec<Option<OwnStorage>>,
}

/// The database that holds a shard's stream now.
#[derive(Debug)]
pub(crate) struct CurrentIncarnation {
    /// The database's certified collection, `None` where it could not be read.
    pub(crate) storage: Option<OwnStorage>,
    /// The version of the `Stream` that named the database: its frames lie above it.
    pub(crate) since: Version,
    /// The shard's newest root home knows.
    pub(crate) root: Option<ShardRoot>,
    /// The frames its own log holds, read only where no root covers the log; `None` where unreadable.
    pub(crate) frames: Option<Vec<CommittedFrame>>,
}

/// The root that covers the shard's own log: one past the `Stream` that named the database, with a position in that log.
pub(crate) fn covering_root(root: Option<&ShardRoot>, since: Version) -> Option<&ShardRoot> {
    root.filter(|root| root.frontier > since && root.through.0 > 0)
}

/// The position on home's line below which `view`'s shard has collected, `None` where it has not shown it (a silent
/// shard, an unreadable or unfinished incarnation). `raised` is the history floor in force, the bound a shard with nothing
/// left to collect reports.
pub(crate) fn home_line(view: &ShardStorageView, raised: Version) -> Option<Version> {
    if !view.retired.iter().all(|retired| matches!(retired, Some(OwnStorage::Gone))) {
        return None;
    }
    let Some(current) = &view.current else { return Some(raised) };
    let Some(OwnStorage::Collected(collected)) = current.storage else { return None };
    match covering_root(current.root.as_ref(), current.since) {
        Some(root) if collected > Lsn(root.through.0) => Some(root.frontier),
        Some(_) => Some(current.since),
        None => {
            let frames = current.frames.as_ref()?;
            Some(frames.iter().find(|frame| frame.lsn >= collected).map_or(raised, |frame| frame.version))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{coord::Lsn as RootLsn, object::ObjectRef};
    use rtdb_fold_persisted::catalog::root_name;
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_shard_proof::record::PlacedRecord as Record;

    fn root(frontier: Version, through: RootLsn) -> ShardRoot {
        ShardRoot {
            shard: ShardId(1), places: Vec::new(),
            root: ObjectRef { name: root_name(rtdb_fold_persisted::catalog::database_id(uuid::Uuid::from_u128(1)), through), digest: [7; 32] },
            frontier, through,
        }
    }

    fn frame(version: Version, lsn: Lsn) -> CommittedFrame {
        CommittedFrame::record(version, lsn, Record::Beacon)
    }

    fn view(storage: OwnStorage, root: Option<ShardRoot>, frames: Vec<CommittedFrame>) -> ShardStorageView {
        ShardStorageView {
            current: Some(CurrentIncarnation { storage: Some(storage), since: Version(4), root, frames: Some(frames) }),
            retired: Vec::new(),
        }
    }

    #[test]
    fn a_root_maps_the_log_it_checkpointed_onto_its_frontier() {
        let rooted = view(OwnStorage::Collected(Lsn(31)), Some(root(Version(20), RootLsn(30))), Vec::new());
        assert_eq!(home_line(&rooted, Version(25)), Some(Version(20)), "collected past the root's through: the frontier");
        let lagging = view(OwnStorage::Collected(Lsn(30)), Some(root(Version(20), RootLsn(30))), Vec::new());
        assert_eq!(home_line(&lagging, Version(25)), Some(Version(4)), "frames the root covers may remain: only the Stream's own version");
    }

    #[test]
    fn an_unrooted_log_maps_its_first_uncollected_frame() {
        let frames = vec![frame(Version(6), Lsn(10)), frame(Version(9), Lsn(11)), frame(Version(15), Lsn(12))];
        assert_eq!(home_line(&view(OwnStorage::Collected(Lsn(11)), None, frames.clone()), Version(25)), Some(Version(9)));
        assert_eq!(home_line(&view(OwnStorage::Collected(Lsn(13)), None, frames.clone()), Version(25)), Some(Version(25)),
            "every frame collected: nothing left at or below the raise");
        assert_eq!(home_line(&view(OwnStorage::Collected(Lsn(0)), None, Vec::new()), Version(25)), Some(Version(25)), "an empty stream has nothing to collect");
        let unread = ShardStorageView {
            current: Some(CurrentIncarnation { storage: Some(OwnStorage::Collected(Lsn(13))), since: Version(4), root: None, frames: None }),
            retired: Vec::new(),
        };
        assert_eq!(home_line(&unread, Version(25)), None, "an unreadable log shows nothing");
    }

    #[test]
    fn a_silent_or_unfinished_shard_shows_nothing() {
        let silent = ShardStorageView {
            current: Some(CurrentIncarnation { storage: None, since: Version(4), root: Some(root(Version(20), RootLsn(30))), frames: Some(Vec::new()) }),
            retired: Vec::new(),
        };
        assert_eq!(home_line(&silent, Version(25)), None);
        let ended = view(OwnStorage::Gone, Some(root(Version(20), RootLsn(30))), Vec::new());
        assert_eq!(home_line(&ended, Version(25)), None, "the database that holds the stream now is never gone");
    }

    #[test]
    fn a_shard_in_homes_log_covers_the_whole_raise() {
        let in_home = ShardStorageView { current: None, retired: Vec::new() };
        assert_eq!(home_line(&in_home, Version(25)), Some(Version(25)));
    }

    #[test]
    fn a_failed_over_shard_is_covered_by_the_database_both_writers_appended_to() {
        // The successor took the same database over: one head, one certified position, whatever the epoch.
        let before = view(OwnStorage::Collected(Lsn(31)), Some(root(Version(20), RootLsn(30))), Vec::new());
        let after = view(OwnStorage::Collected(Lsn(31)), Some(root(Version(20), RootLsn(30))), Vec::new());
        assert_eq!(home_line(&before, Version(25)), home_line(&after, Version(25)));
        let lagging = view(OwnStorage::Collected(Lsn(5)), Some(root(Version(20), RootLsn(30))), Vec::new());
        assert_eq!(home_line(&lagging, Version(25)), Some(Version(4)), "the old writer's frames the database still holds hold the shard back");
    }

    #[test]
    fn a_retired_incarnation_holds_the_shard_back_until_it_is_gone() {
        let mut merged_and_resplit = view(OwnStorage::Collected(Lsn(31)), Some(root(Version(20), RootLsn(30))), Vec::new());
        merged_and_resplit.retired = vec![Some(OwnStorage::Collected(Lsn(100)))];
        assert_eq!(home_line(&merged_and_resplit, Version(25)), None, "a retired database that still holds copies");
        merged_and_resplit.retired = vec![None];
        assert_eq!(home_line(&merged_and_resplit, Version(25)), None, "a retired database that cannot be read");
        merged_and_resplit.retired = vec![Some(OwnStorage::Gone), Some(OwnStorage::Gone)];
        assert_eq!(home_line(&merged_and_resplit, Version(25)), Some(Version(20)));
        let merged = ShardStorageView { current: None, retired: vec![Some(OwnStorage::Gone)] };
        assert_eq!(home_line(&merged, Version(25)), Some(Version(25)), "merged back into home, its database erased");
        let ending = ShardStorageView { current: None, retired: vec![None] };
        assert_eq!(home_line(&ending, Version(25)), None);
    }
}
