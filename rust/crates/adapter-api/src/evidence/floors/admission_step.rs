//! Which raise answers the request and which restore retires an incarnation.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && (position == 0 ==> !timed)),
))]
pub(super) fn floor_cut(same_database: bool, position: u64, timed: bool) -> bool {
    same_database && (position != 0 || !timed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < incarnations <= max_incarnations && targets <= max_targets),
))]
pub(super) fn inventory_fits(incarnations: usize, targets: usize, max_incarnations: usize, max_targets: usize) -> bool {
    incarnations != 0 && incarnations <= max_incarnations && targets <= max_targets
}

/// Birth has no opening marker. A restore always names a positive home log position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> marker > 0))]
pub(super) fn opener(marker: u64) -> bool {
    marker != 0
}

/// A collection prefix ends no later than its retained cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before <= floor))]
pub(super) fn collected_below(before: u64, floor: u64) -> bool {
    before <= floor
}

/// Big-endian target ids are strictly increasing, nonzero and foreign to the observed database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (id > 0 && id != own && (previous is Some ==> previous->0 < id)),
))]
pub(super) fn foreign_target(id: u128, own: u128, previous: Option<u128>) -> bool {
    let ordered = match previous {
        Some(prior) => prior < id,
        None => true,
    };
    id != 0 && id != own && ordered
}

/// Only a promotable target can lower the live floor below the database floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !retired && live <= own && (targets == 0 ==> live == own),
))]
pub(super) fn live_floor(retired: bool, live: u64, own: u64, targets: usize) -> bool {
    !retired && live <= own && (targets != 0 || live == own)
}

/// Retirement versions descend independently of home log markers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((newer is Some ==> version < newer->0) && floor == (if live <= cap { live } else { cap })),
))]
pub(super) fn retired_floor(newer: Option<u64>, version: u64, floor: u64, live: u64, cap: u64) -> bool {
    let ordered = match newer {
        Some(next) => version < next,
        None => true,
    };
    ordered && floor == (if live < cap { live } else { cap })
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn retirement_version(marker: u64, version: Option<u64>) -> u64 {
    match version {
        Some(at) => at,
        None => marker,
    }
}

/// The incarnation that the restore at `marker` retired: the restore opened the newer one, and lies above its cap.
pub open spec fn retired(newer: Option<u64>, marker: u64, cap: u64, version: Option<u64>) -> bool {
    newer == Some(marker) && cap < retirement_version(marker, version)
}

/// An incarnation that a birth or a restore before `marker` opened.
pub open spec fn opened_before(opened: Option<u64>, marker: u64) -> bool {
    opened is Some ==> opened->0 < marker
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retirement_version(marker, version)))]
pub(super) fn version_at(marker: u64, version: Option<u64>) -> u64 {
    match version {
        Some(explicit) => explicit,
        None => marker,
    }
}

/// Whether the restore at `marker` retired this incarnation. A marker without its own version stands at itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> retired(newer, marker, cap, version)))]
pub(super) fn retires(newer: Option<u64>, marker: u64, cap: u64, version: Option<u64>) -> bool {
    let above = version_at(marker, version);
    match newer {
        Some(opened) => opened == marker && cap < above,
        None => false,
    }
}

/// Whether an incarnation opened before the restore that retired it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> opened_before(opened, marker)))]
pub(super) fn opens_before(opened: Option<u64>, marker: u64) -> bool {
    match opened {
        Some(opened) => opened < marker,
        None => true,
    }
}

/// The opening and retirement of the newer incarnation in a newest-first inventory.
/// Openings are home log positions.
/// Retirements are database versions.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Newer {
    pub(super) opened: Option<u64>,
    pub(super) retired_at: Option<u64>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (
            retired(newer.opened, marker, cap, version)
            && opened_before(opened, marker)
            && (newer.retired_at is Some ==> retirement_version(marker, version) < newer.retired_at->0)
            && floor == (if live <= cap { live } else { cap })
        ),
        out matches Some(next) ==> (
            next.opened == opened && next.retired_at == Some(retirement_version(marker, version))
        ),
))]
pub(super) fn step_back(
    newer: Newer, opened: Option<u64>, marker: u64, version: Option<u64>, cap: u64, floor: u64, live: u64,
) -> Option<Newer> {
    let at = version_at(marker, version);
    if retires(newer.opened, marker, cap, version)
        && opens_before(opened, marker)
        && retired_floor(newer.retired_at, at, floor, live, cap)
    {
        Some(Newer { opened, retired_at: Some(at) })
    } else {
        None
    }
}

/// Only a history hold can supply the optional pin details.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if hold || pins is None { Some(pins) } else { None },
))]
pub(super) fn clamp_pins<T>(hold: bool, pins: Option<T>) -> Option<Option<T>> {
    if !hold && pins.is_some() { None } else { Some(pins) }
}

/// Where a raise of the history floor went.
#[derive(Clone, Copy)]
pub(super) struct Raise {
    /// The floor that the answer says was asked for.
    pub(super) requested: u64,
    pub(super) raised_to: u64,
    /// The cut of the holder that kept the floor lower.
    pub(super) clamp: Option<u64>,
}

/// Whether the raise answers the one to `asked`. It goes to what was asked, or to the clamp that lies below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (raise.raised_to <= floor && raise.requested == asked && (match raise.clamp {
        None => raise.raised_to == asked,
        Some(clamp) => clamp < asked && raise.raised_to == clamp,
    })),
))]
pub(super) fn raise_fits(asked: u64, raise: Raise, floor: u64) -> bool {
    if raise.raised_to > floor { return false; }
    raise.requested == asked && match raise.clamp {
        None => raise.raised_to == asked,
        Some(clamp) => clamp < asked && raise.raised_to == clamp,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consecutive_retirements_keep_log_markers_and_database_versions_separate() {
        let first = || Newer { opened: Some(50), retired_at: None };
        let prior = || step_back(first(), Some(40), 50, Some(35), 30, 25, 25).unwrap();
        assert_eq!(prior().opened, Some(40));
        assert_eq!(prior().retired_at, Some(35));
        assert!(step_back(prior(), None, 40, Some(34), 20, 20, 25).is_some());
        assert!(step_back(prior(), None, 40, Some(35), 20, 20, 25).is_none());
        assert!(step_back(prior(), None, 40, None, 20, 20, 25).is_none());
        assert!(step_back(prior(), None, 35, Some(34), 20, 20, 25).is_none());
    }

    #[test]
    fn both_inventory_limits_are_inclusive_and_pin_details_require_a_hold() {
        assert!(inventory_fits(1, 0, 1, 0));
        assert!(!inventory_fits(0, 0, 1, 0));
        assert!(!inventory_fits(2, 0, 1, 2));
        assert!(!inventory_fits(1, 2, 2, 1));
        assert_eq!(clamp_pins(false, None::<u8>), Some(None));
        assert_eq!(clamp_pins(false, Some(3)), None);
        assert_eq!(clamp_pins(true, Some(3)), Some(Some(3)));
    }

    #[test]
    fn a_target_must_be_foreign_and_follow_the_previous_id() {
        assert!(foreign_target(256, 1, Some(255)));
        assert!(!foreign_target(255, 1, Some(256)));
        assert!(!foreign_target(256, 1, Some(256)));
        assert!(!foreign_target(1, 1, None));
        assert!(!foreign_target(0, 1, None));
    }

    #[test]
    fn the_live_floor_bounds_retirements_and_collection() {
        assert!(floor_cut(true, 0, false));
        assert!(!floor_cut(true, 0, true));
        assert!(!floor_cut(false, 1, true));
        assert!(!opener(0));
        assert!(opener(1));
        assert!(!live_floor(false, 5, 6, 0));
        assert!(live_floor(false, 5, 6, 1));
        assert!(!live_floor(true, 5, 6, 1));
        assert!(retired_floor(Some(8), 7, 4, 5, 4));
        assert!(!retired_floor(Some(7), 7, 4, 5, 4));
        assert!(!retired_floor(None, 7, 5, 5, 4));
        assert!(collected_below(4, 4));
        assert!(!collected_below(5, 4));
    }

    #[test]
    fn a_clamp_at_the_asked_floor_is_no_clamp() {
        assert!(!raise_fits(9, Raise { requested: 9, raised_to: 9, clamp: Some(9) }, 9));
        assert!(raise_fits(9, Raise { requested: 9, raised_to: 4, clamp: Some(4) }, 4));
    }
}
