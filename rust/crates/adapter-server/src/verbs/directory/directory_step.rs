//! What the answers of the directory verbs must state: the cut and the anchor of a sealed page, the order of incarnations,
//! and when a head, a census or a footprint answers what was asked.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the evidence of a sealed read anchors its cut in.
#[derive(Clone, Copy)]
pub(super) enum Anchor {
    Genesis,
    /// The frame at the cut, by a digest of this many bytes.
    Record(usize),
    Birth,
    Missing,
}

/// The check that an anchor still needs.
#[derive(Clone, Copy)]
pub(super) enum Anchoring {
    /// None: the empty database proves itself.
    Genesis,
    /// The Exact seal of the frame at the cut.
    Exact,
    /// The birth record of the database.
    Birth,
    Refused,
}

/// Where a page of sealed changes stands, beside what the request asked for.
#[derive(Clone, Copy)]
pub(super) struct PagePlace {
    pub(super) asked: u64,
    pub(super) after: u64,
    pub(super) through: u64,
    pub(super) until: Option<u64>,
    /// The most groups of a page. 0 sets no limit.
    pub(super) limit: u32,
    pub(super) groups: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A head stands at another version than the caller expected.
pub open spec fn moved(expected: Option<u64>, current: u64) -> bool {
    current > 0 && expected is Some && expected->0 != current
}

/// A head stands at the version that the caller expected, if they expected one.
pub open spec fn stands(expected: Option<u64>, head: u64) -> bool {
    head > 0 && (expected is Some ==> expected->0 == head)
}

/// A state as of this time comes before the time that the caller waits for.
pub open spec fn early(final_at: Option<i64>, as_of: i64) -> bool {
    final_at is Some && as_of < final_at->0
}


}

/// Whether a sealed read answers whole, and at exactly the named cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && position == Some(at) && complete),
))]
pub(super) fn exact_cut(same_database: bool, position: Option<u64>, at: u64, complete: bool) -> bool {
    match position {
        Some(position) => same_database && position == at && complete,
        None => false,
    }
}

/// What proves the cut at `at`: a genesis alone at position zero, and a frame or a birth above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Genesis <==> (anchor is Genesis && at == 0 && !sealed),
        out is Exact <==> (anchor == Anchor::Record(32usize) && at > 0),
        out is Birth <==> (anchor is Birth && at > 0),
))]
pub(super) fn anchoring(anchor: Anchor, at: u64, sealed: bool) -> Anchoring {
    match anchor {
        Anchor::Genesis => if at == 0 && !sealed { Anchoring::Genesis } else { Anchoring::Refused },
        Anchor::Record(digest) => if at > 0 && digest == 32 { Anchoring::Exact } else { Anchoring::Refused },
        Anchor::Birth => if at > 0 { Anchoring::Birth } else { Anchoring::Refused },
        Anchor::Missing => Anchoring::Refused,
    }
}

/// Whether a page begins where it was asked to, ends no earlier and not past the target, and keeps to the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> {
        &&& place.after == place.asked
        &&& place.after <= place.through
        &&& (place.until is Some ==> place.through <= place.until->0)
        &&& (place.limit != 0 ==> place.groups <= place.limit)
    },
))]
pub(super) fn place_fits(place: PagePlace) -> bool {
    if place.after != place.asked || place.through < place.after {
        return false;
    }
    if let Some(until) = place.until {
        if place.through > until {
            return false;
        }
    }
    place.limit == 0 || place.groups <= place.limit as usize
}

/// Whether `position` is at most `window` past `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> position <= after + window))]
pub(super) fn within_window(position: u64, after: u64, window: u64) -> bool {
    position <= after || position - after <= window
}

/// After place_fits has ruled out regression, an owner must also rule out a repeated end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (proved && through != after),
))]
pub(super) fn owner_advances(proved: bool, after: u64, through: u64) -> bool {
    proved && through != after
}

/// The page and the frontier end at one cut inside the indexed scan window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (indexed && digest == 32 && same_cut && at <= after + window),
))]
pub(super) fn frontier_fits(indexed: bool, digest: usize, same_cut: bool, at: u64, after: u64, window: u64) -> bool {
    indexed && digest == 32 && same_cut && within_window(at, after, window)
}

/// A changed registry must immediately follow the prefix in its database and respect both upper bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && next && fresh && at <= after + window
        && (target is Some ==> at <= target->0)),
))]
pub(super) fn replacement_fits(
    same_database: bool, next: bool, fresh: bool, at: u64, after: u64, window: u64, target: Option<u64>,
) -> bool {
    let in_range = match target { Some(end) => at <= end, None => true };
    same_database && next && fresh && in_range && within_window(at, after, window)
}

/// Whether a registry pin states its time and another whole digest than the pin before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (timed && digest == 32 && !same),
))]
pub(super) fn is_new_pin(timed: bool, digest: usize, same: bool) -> bool {
    timed && digest == 32 && !same
}

/// Whether a head is another than the expected one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> moved(expected, current)))]
pub(super) fn head_moved(expected: Option<u64>, current: u64) -> bool {
    match expected {
        Some(version) => current > 0 && version != current,
        None => false,
    }
}

/// Whether a head is the expected one, or any one where the caller expected none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands(expected, head)))]
pub(super) fn head_stands(expected: Option<u64>, head: u64) -> bool {
    match expected {
        Some(version) => head != 0 && version == head,
        None => head != 0,
    }
}

/// Whether a census would be of a time before the one that the caller waits for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> early(final_at, as_of)))]
pub(super) fn is_early(final_at: Option<i64>, as_of: i64) -> bool {
    match final_at {
        Some(at) => as_of < at,
        None => false,
    }
}

/// Whether a cut of the log states its position, and a time only behind the first record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (position is Some && (timed ==> position->0 > 0)),
))]
pub(super) fn log_cut_told(position: Option<u64>, timed: bool) -> bool {
    match position {
        Some(position) => position != 0 || !timed,
        None => false,
    }
}

/// Whether the groups and the counters of a census are together no more than it may have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> groups + counters <= most))]
pub(super) fn entries_fit(groups: usize, counters: usize, most: usize) -> bool {
    groups <= most && counters <= most - groups
}

/// Whether the time of an answer is no earlier than that of its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cut is Some ==> order is Some && cut->0 <= order->0),
))]
pub(super) fn covers_time(order: Option<i64>, cut: Option<i64>) -> bool {
    match (order, cut) {
        (_, None) => true,
        (Some(order), Some(cut)) => cut <= order,
        (None, Some(_)) => false,
    }
}

/// Whether none of these parts is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < parts@.len() ==> !(#[trigger] parts@[i]),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn none_there(parts: &[bool]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= parts@.len(),
            forall|i: int| 0 <= i < at ==> !(#[trigger] parts@[i]),
        decreases parts@.len() - at,
    ))]
    while at < parts.len() {
        if parts[at] {
            return false;
        }
        at += 1;
    }
    true
}

/// Whether the generation of an incarnation has a creation in its upper half and the last restore in its lower one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (generation / 0x1_0000_0000_0000_0000 != 0 && generation % 0x1_0000_0000_0000_0000 == restored),
))]
pub(super) fn generation_fits(generation: u128, restored: u64) -> bool {
    let created = generation / 0x1_0000_0000_0000_0000;
    let opened = generation % 0x1_0000_0000_0000_0000;
    created != 0 && opened == restored as u128
}

/// Whether a restore has a marker, and one time for its marker and its cap. The empty database has no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (marker > 0 && marker_time == cap_time && (cap == 0 ==> cap_time is None)),
))]
pub(super) fn restore_told(marker: u64, marker_time: Option<i64>, cap: u64, cap_time: Option<i64>) -> bool {
    let one_time = match (marker_time, cap_time) {
        (Some(marker_time), Some(cap_time)) => marker_time == cap_time && cap != 0,
        (None, None) => true,
        _ => false,
    };
    marker != 0 && one_time
}

/// Only an exact byte count may omit a reason. Missing bounds and unknown reason tags fail closed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exact is Some && explained is Some && exact->0 != explained->0),
))]
pub(super) fn bound_fits(exact: Option<bool>, explained: Option<bool>) -> bool {
    match (exact, explained) {
        (Some(exact), Some(explained)) => exact != explained,
        _ => false,
    }
}

/// Both cuts belong to the named database and the observation covers the cut time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (id_bytes == 16 && head > 0 && own_floor && own_cut
        && (cut is Some ==> order is Some && cut->0 <= order->0) && valid_bound),
))]
pub(super) fn footprint_fits(
    id_bytes: usize, head: u64, own_floor: bool, own_cut: bool, order: Option<i64>, cut: Option<i64>, valid_bound: bool,
) -> bool {
    id_bytes == 16 && head != 0 && own_floor && own_cut && covers_time(order, cut) && valid_bound
}

/// Only a positive position can have a frame digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < epoch && epoch <= version && (digest is Some ==> digest->0 == 32 && at > 0)),
))]
pub(super) fn head_numbers_stand(epoch: u64, version: u64, at: u64, digest: Option<usize>) -> bool {
    let whole = match digest {
        Some(bytes) => bytes == 32 && at != 0,
        None => true,
    };
    epoch != 0 && epoch <= version && whole
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!sealed && predecessor == at && same_database),
))]
pub(super) fn awake_fits(sealed: bool, predecessor: u64, at: u64, same_database: bool) -> bool {
    !sealed && predecessor == at && same_database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (chain == 32 && through == at),
))]
pub(super) fn parked_fits(chain: usize, through: u64, at: u64) -> bool {
    chain == 32 && through == at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version == 0 && told && (forall|i: int| 0 <= i < stated@.len() ==> !(#[trigger] stated@[i]))),
))]
pub(super) fn refusal_fits(version: u64, stated: &[bool], told: bool) -> bool {
    version == 0 && none_there(stated) && told
}

/// A census and a moved head both identify the register by version and digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version > 0 && digest == 32),
))]
pub(super) fn registered(version: u32, digest: usize) -> bool {
    version != 0 && digest == 32
}

/// A zero measurement is still a value and has its own 128-bit moment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (present && moment == 16),
))]
pub(super) fn measurement(present: bool, moment: usize) -> bool {
    present && moment == 16
}

/// A counter names a measurement outside the set of group names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (name > 0 && present && moment == 16 && !also_group),
))]
pub(super) fn counter_fits(name: usize, present: bool, moment: usize, also_group: bool) -> bool {
    name != 0 && !also_group && measurement(present, moment)
}

/// What the floor claims about a birth. The floor itself is checked separately by restorable_floor.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FloorOrigin {
    /// Neither an Exact frame nor absent evidence makes a birth claim.
    Independent,
    /// Length of the segment id and whether it names the genesis of this birth.
    Genesis(usize, bool),
    /// Whether the verified fork proof describes this birth.
    Fork(bool),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (epoch <= version && match origin {
        FloorOrigin::Independent => true,
        FloorOrigin::Genesis(bytes, same) => bytes == 0 || same,
        FloorOrigin::Fork(_) => false,
    }),
))]
pub(super) fn created_fits(epoch: u64, version: u64, origin: FloorOrigin) -> bool {
    if epoch > version { return false; }
    match origin {
        FloorOrigin::Independent => true,
        FloorOrigin::Genesis(bytes, same) => same || bytes == 0,
        FloorOrigin::Fork(_) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (origin is Independent || origin == FloorOrigin::Fork(true)),
))]
pub(super) fn forked_fits(origin: FloorOrigin) -> bool {
    match origin {
        FloorOrigin::Independent => true,
        FloorOrigin::Genesis(_, _) => false,
        FloorOrigin::Fork(same) => same,
    }
}

/// Only an Exact seal can anchor the frame of a nonzero floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (exact && position is Some && position->0 > 0),
        out is Some ==> out == position,
))]
pub(super) fn exact_start(position: Option<u64>, exact: bool) -> Option<u64> {
    match position {
        Some(start) if exact && start != 0 => Some(start),
        _ => None,
    }
}

/// Only the log the head opened may justify a restore marker or an Exact frame beyond its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (position > at ==> same_segment),
))]
pub(super) fn opening_reaches(position: u64, at: u64, same_segment: bool) -> bool {
    position <= at || same_segment
}

/// The claimed restore and the opening must describe the same operation in the same cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (marker == sealed_marker && cap == sealed_cap && same_time && same_cell),
))]
pub(super) fn restore_matches(marker: u64, sealed_marker: u64, cap: u64, sealed_cap: u64, same_time: bool, same_cell: bool) -> bool {
    same_cell && marker == sealed_marker && cap == sealed_cap && same_time
}

/// A head without a log may omit both the segment id and its chain only at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((id == 16 && matches_chain) || (id == 0 && chain == 0 && !awake && at == 0)),
))]
pub(super) fn segment_named(id: usize, chain: usize, matches_chain: bool, awake: bool, at: u64) -> bool {
    if id == 16 { matches_chain } else { id == 0 && chain == 0 && !awake && at == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start == 0 && position == 0 && !timed && !framed && named),
))]
pub(super) fn genesis_fits(start: u64, position: u64, timed: bool, framed: bool, named: bool) -> bool {
    named && !timed && !framed && start == 0 && position == 0
}

/// A fork with an imported root uses the physical predecessor, not the inherited logical cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (proved && (imported ==> predecessor <= at) && (!imported ==> start <= at)),
))]
pub(super) fn fork_floor_fits(imported: bool, predecessor: u64, start: u64, at: u64, proved: bool) -> bool {
    let boundary = if imported { predecessor } else { start };
    proved && boundary <= at
}

#[cfg(test)]
mod tests {
    use super::{bound_fits, footprint_fits};

    #[test]
    fn a_birth_claim_identifies_the_origin_and_belongs_to_the_head() {
        use super::{FloorOrigin::*, created_fits, forked_fits};
        assert!(created_fits(3, 3, Independent));
        assert!(!created_fits(4, 3, Independent));
        assert!(created_fits(3, 3, Genesis(0, false)));
        assert!(created_fits(3, 3, Genesis(16, true)));
        assert!(!created_fits(3, 3, Genesis(16, false)));
        assert!(!created_fits(3, 3, Fork(true)));
        assert!(!forked_fits(Genesis(0, false)));
        assert!(forked_fits(Independent));
        assert!(forked_fits(Fork(true)));
        assert!(!forked_fits(Fork(false)));
    }

    #[test]
    fn only_the_open_log_can_justify_evidence_above_the_head() {
        use super::{exact_start, opening_reaches, restore_matches};
        assert_eq!(exact_start(Some(1), true), Some(1));
        assert_eq!(exact_start(Some(0), true), None);
        assert_eq!(exact_start(Some(1), false), None);
        assert_eq!(exact_start(None, true), None);
        assert!(opening_reaches(8, 8, false));
        assert!(opening_reaches(9, 8, true));
        assert!(!opening_reaches(9, 8, false));
        assert!(restore_matches(9, 9, 3, 3, true, true));
        assert!(!restore_matches(9, 9, 3, 4, true, true));
        assert!(!restore_matches(9, 9, 3, 3, true, false));
    }

    #[test]
    fn an_imported_root_separates_the_physical_and_logical_floor() {
        use super::{fork_floor_fits, genesis_fits, segment_named};
        assert!(fork_floor_fits(true, 0, 100, 1, true));
        assert!(!fork_floor_fits(false, 0, 100, 1, true));
        assert!(!fork_floor_fits(true, 2, 0, 1, true));
        assert!(!fork_floor_fits(true, 0, 100, 1, false));
        assert!(segment_named(0, 0, false, false, 0));
        assert!(!segment_named(0, 0, false, true, 0));
        assert!(!segment_named(1, 0, false, false, 0));
        assert!(!segment_named(16, 32, false, false, 0));
        assert!(genesis_fits(0, 0, false, false, true));
        assert!(!genesis_fits(0, 0, false, true, true));
    }

    #[test]
    fn registry_changes_must_stay_inside_the_scan_and_the_requested_cut() {
        use super::{frontier_fits, owner_advances, replacement_fits};
        assert!(!owner_advances(true, 8, 8));
        assert!(owner_advances(true, 8, 9));
        assert!(frontier_fits(true, 32, true, u64::MAX, u64::MAX - 1, 2));
        assert!(!frontier_fits(true, 32, false, 9, 8, 2));
        assert!(!frontier_fits(true, 31, true, 9, 8, 2));
        assert!(replacement_fits(true, true, true, 10, 8, 2, Some(10)));
        assert!(!replacement_fits(true, true, true, 10, 8, 2, Some(9)));
        assert!(!replacement_fits(true, true, true, 11, 8, 2, None));
        assert!(!replacement_fits(true, false, true, 10, 8, 2, None));
        assert!(!replacement_fits(false, true, true, 10, 8, 2, None));
    }

    #[test]
    fn census_counters_need_distinct_names_and_complete_measurements() {
        use super::{registered, counter_fits};
        assert!(registered(1, 32));
        assert!(!registered(0, 32));
        assert!(!registered(1, 31));
        assert!(counter_fits(1, true, 16, false));
        assert!(!counter_fits(0, true, 16, false));
        assert!(!counter_fits(1, true, 16, true));
        assert!(!counter_fits(1, false, 16, false));
        assert!(!counter_fits(1, true, 15, false));
        assert!(!counter_fits(1, true, 17, false));
    }

    #[test]
    fn head_evidence_belongs_to_its_version_and_database() {
        use super::{awake_fits, head_numbers_stand, parked_fits, refusal_fits};
        assert!(head_numbers_stand(1, 1, 0, None));
        assert!(!head_numbers_stand(1, 1, 0, Some(32)));
        assert!(!head_numbers_stand(2, 1, 1, Some(32)));
        assert!(head_numbers_stand(1, 1, 1, Some(32)));
        assert!(awake_fits(false, 1, 1, true));
        assert!(!awake_fits(false, 1, 1, false));
        assert!(!awake_fits(true, 1, 1, true));
        assert!(parked_fits(32, 1, 1));
        assert!(!parked_fits(32, 1, 2));
        assert!(refusal_fits(0, &[false, false], true));
        assert!(!refusal_fits(0, &[false, true], true));
    }

    #[test]
    fn only_a_known_inexact_bound_needs_an_explanation() {
        assert!(bound_fits(Some(true), Some(false)));
        assert!(bound_fits(Some(false), Some(true)));
        assert!(!bound_fits(Some(false), Some(false)));
        assert!(!bound_fits(Some(true), Some(true)));
        assert!(!bound_fits(None, Some(true)));
        assert!(!bound_fits(Some(true), None));
        assert!(footprint_fits(16, 1, true, true, Some(4), Some(4), true));
        assert!(!footprint_fits(16, 1, false, true, Some(4), Some(4), true));
        assert!(!footprint_fits(16, 1, true, true, Some(3), Some(4), true));
        assert!(!footprint_fits(16, 1, true, true, None, None, false));
    }
}
