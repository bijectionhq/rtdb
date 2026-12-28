//! Whether an observed history can open a version, and whether its recorded time is still kept.

#![allow(unexpected_cfgs)]

use {rtdb_storage_encoding::coord::Version, rtdb_value::timestamp::Timestamp, rtdb_domain::cut_selection::{CutSelection, select_cut}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::basis::RestoreLink;

/// Logical position in this history, before evidence and time-window checks.
#[derive(Clone, Copy)]
pub enum Selection {
    Admitted,
    /// This restore undid the version.
    Undone(RestoreLink),
    Retired,
    Ahead,
}

#[cfg(verus_keep_ghost)]
verus! {

/// No restore of the line undid `version`.
pub(super) open spec fn survives(restores: Seq<RestoreLink>, version: Version) -> bool {
    forall|i: int| 0 <= i < restores.len() ==> !((#[trigger] restores[i]).cap.0 < version.0 < restores[i].marker.0)
}

} // verus!

/// A version that a restore undid is refused with that restore, also where the floor has passed it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Selection::Undone(link) => {
            &&& link.cap.0 < version.0 < link.marker.0
            &&& exists|i: int| 0 <= i < restores@.len() && link == #[trigger] restores@[i]
                && survives(restores@.take(i), version)
        },
        Selection::Retired => survives(restores@, version) && version.0 < floor.0,
        Selection::Ahead => survives(restores@, version) && floor.0 <= version.0 && head.0 < version.0,
        Selection::Admitted => survives(restores@, version) && floor.0 <= version.0 <= head.0,
    },
))]
pub(super) fn classify_version(floor: Version, head: Version, restores: &[RestoreLink], version: Version) -> Selection {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= restores@.len(),
            forall|i: int| 0 <= i < next ==> !((#[trigger] restores@[i]).cap.0 < version.0 < restores@[i].marker.0),
        decreases restores@.len() - next,
    ))]
    while next < restores.len() {
        let link = restores[next];
        if link.span().contains(version.0) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(survives(restores@.take(next as int), version)); }
            return Selection::Undone(link);
        }
        next += 1;
    }
    match select_cut(floor.0, head.0, version.0) {
        CutSelection::Retired => Selection::Retired,
        CutSelection::Ahead => Selection::Ahead,
        CutSelection::Admitted => Selection::Admitted,
    }
}

/// Whether a version with this recorded time lies before the oldest time that the history keeps. The floor itself is kept.
/// A version without a time is older than every one that has a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    time matches Some(at) ==> out == (at.0 < floor.0),
    // The least floor keeps every version, and any other floor passes those without a time.
    time is None ==> out == (floor.0 != i64::MIN),
    floor.0 == i64::MIN ==> !out,
))]
pub fn before_time_floor(time: Option<Timestamp>, floor: Timestamp) -> bool {
    match time {
        Some(at) => at.0 < floor.0,
        None => i64::MIN < floor.0,
    }
}

/// Whether the selected version equals `head`, allowing the already-read head time to be reused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (selected.0 == head.0)))]
pub(super) fn uses_head_time(selected: Version, head: Version) -> bool {
    selected.0 == head.0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_time_floor_keeps_its_own_instant_and_the_lowest_floor_keeps_an_untimed_version() {
        assert!(!before_time_floor(Some(Timestamp(5)), Timestamp(5)));
        assert!(before_time_floor(Some(Timestamp(4)), Timestamp(5)));
        assert!(!before_time_floor(None, Timestamp::MIN));
        assert!(before_time_floor(None, Timestamp(i64::MIN + 1)));
    }
}
