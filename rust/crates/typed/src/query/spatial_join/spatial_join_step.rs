//! Request admission before checking the schema and the two underlying ranked reads.
//! Nearest probes finish per left row. Spatial joins may resume inside that row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::admission;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only an exact, single ranking can supply the left page of a nearest join.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LeftPage {
    Unsupported,
    EmbeddedCursor,
    Ranked(u32),
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Scope {
    pub section_cursor: bool,
    pub left_membership: bool,
    pub right_membership: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LeftFault {
    Unsupported,
    EmbeddedCursor,
    Limit,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum NearestFault {
    Left(LeftFault),
    Per,
    Radius,
    Section,
    Membership,
    Cursor,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum JoinFault {
    Limit,
    Distance,
    Section,
    Membership,
    Cursor,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: spatial_join = RTDB.Read.JoinPages.cursorRoom
pub(super) open spec fn cursor_room(skip: Option<u32>, rows: u32) -> bool {
    match skip {
        None => true,
        Some(done) => done < rows,
    }
}

pub(super) open spec fn left_issue(left: LeftPage, rows: u32) -> Option<LeftFault> {
    match left {
        LeftPage::Unsupported => Some(LeftFault::Unsupported),
        LeftPage::EmbeddedCursor => Some(LeftFault::EmbeddedCursor),
        LeftPage::Ranked(limit) => if 1 <= limit <= rows { None } else { Some(LeftFault::Limit) },
    }
}

pub(super) open spec fn inside(cursor: Option<(u32, bool)>) -> bool {
    match cursor {
        None => false,
        Some((skip, right)) => skip != 0 || right,
    }
}

pub(super) open spec fn sound_distance(distance: Option<u64>) -> bool {
    match distance {
        None => true,
        Some(bits) => admission::valid_distance_spec(bits),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left_issue(left, rows) is None),
))]
fn page_fits(left: LeftPage, rows: u32) -> bool {
    match left {
        LeftPage::Ranked(limit) => admission::join_limit(limit, rows),
        LeftPage::Unsupported | LeftPage::EmbeddedCursor => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sound_distance(distance)))]
fn distance_is_sound(distance: Option<u64>) -> bool {
    match distance {
        Some(bits) => admission::valid_distance(bits),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!scope.left_membership && !scope.right_membership),
))]
fn names_places(scope: Scope) -> bool {
    !(scope.left_membership || scope.right_membership)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cursor_room(skip, rows)))]
fn cursor_is_on_page(skip: Option<u32>, rows: u32) -> bool {
    match skip {
        Some(done) => done < rows,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == inside(cursor)))]
fn is_inside(cursor: Option<(u32, bool)>) -> bool {
    match cursor {
        Some((skip, right)) => !admission::nearest_cursor_clean(skip, right),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == left_issue(left, rows)))]
fn left_page_fault(left: LeftPage, rows: u32) -> Option<LeftFault> {
    if page_fits(left, rows) { return None; }
    Some(match left {
        LeftPage::Unsupported => LeftFault::Unsupported,
        LeftPage::EmbeddedCursor => LeftFault::EmbeddedCursor,
        LeftPage::Ranked(_) => LeftFault::Limit,
    })
}

/// Preserve the first refusal even if several parts of a request are invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match left_issue(left, rows) {
        Some(issue) => Some(NearestFault::Left(issue)),
        None => if per == 0 || per > cap { Some(NearestFault::Per) }
            else if !admission::valid_distance_spec(radius) { Some(NearestFault::Radius) }
            else if scope.section_cursor { Some(NearestFault::Section) }
            else if scope.left_membership || scope.right_membership { Some(NearestFault::Membership) }
            else if inside(cursor) { Some(NearestFault::Cursor) }
            else { None },
    },
))]
pub(super) fn nearest_fault(
    left: LeftPage, rows: u32, per: u32, cap: u32, radius: u64, scope: Scope, cursor: Option<(u32, bool)>,
) -> Option<NearestFault> {
    if let Some(issue) = left_page_fault(left, rows) { return Some(NearestFault::Left(issue)); }
    if !admission::join_limit(per, cap) { return Some(NearestFault::Per); }
    if !distance_is_sound(Some(radius)) { return Some(NearestFault::Radius); }
    if scope.section_cursor { return Some(NearestFault::Section); }
    if !names_places(scope) { return Some(NearestFault::Membership); }
    if is_inside(cursor) { return Some(NearestFault::Cursor); }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if limit == 0 || limit > ceiling { Some(JoinFault::Limit) }
        else if !sound_distance(distance) { Some(JoinFault::Distance) }
        else if scope.section_cursor { Some(JoinFault::Section) }
        else if scope.left_membership || scope.right_membership { Some(JoinFault::Membership) }
        else if !cursor_room(skip, rows) { Some(JoinFault::Cursor) }
        else { None },
))]
pub(super) fn join_fault(
    limit: u32, ceiling: u32, distance: Option<u64>, scope: Scope, skip: Option<u32>, rows: u32,
) -> Option<JoinFault> {
    if !admission::join_limit(limit, ceiling) { return Some(JoinFault::Limit); }
    if !distance_is_sound(distance) { return Some(JoinFault::Distance); }
    if scope.section_cursor { return Some(JoinFault::Section); }
    if !names_places(scope) { return Some(JoinFault::Membership); }
    if !cursor_is_on_page(skip, rows) { return Some(JoinFault::Cursor); }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const NAMED: Scope = Scope { section_cursor: false, left_membership: false, right_membership: false };

    #[test]
    fn a_nearest_join_requires_a_whole_left_ranking_and_completes_every_probe() {
        let ask = |left, cursor| nearest_fault(left, 32, 64, 64, (-0.0f64).to_bits(), NAMED, cursor);
        assert!(ask(LeftPage::Ranked(32), Some((0, false))).is_none());
        assert!(matches!(ask(LeftPage::Ranked(32), Some((0, true))), Some(NearestFault::Cursor)));
        assert!(matches!(ask(LeftPage::Ranked(1), Some((1, false))), Some(NearestFault::Cursor)));
        assert!(matches!(ask(LeftPage::Ranked(0), None), Some(NearestFault::Left(LeftFault::Limit))));
        assert!(matches!(ask(LeftPage::EmbeddedCursor, None), Some(NearestFault::Left(LeftFault::EmbeddedCursor))));
        assert!(matches!(ask(LeftPage::Unsupported, None), Some(NearestFault::Left(LeftFault::Unsupported))));
    }

    #[test]
    fn a_spatial_join_can_resume_at_the_last_left_row_and_refuses_faults_in_order() {
        let ask = |distance, scope, skip| join_fault(8, 8, distance, scope, Some(skip), 32);
        assert!(ask(None, NAMED, 31).is_none());
        assert!(matches!(ask(None, NAMED, 32), Some(JoinFault::Cursor)));
        let membership = Scope { right_membership: true, ..NAMED };
        assert!(matches!(ask(None, membership, 32), Some(JoinFault::Membership)));
        let section = Scope { section_cursor: true, ..membership };
        assert!(matches!(ask(None, section, 32), Some(JoinFault::Section)));
        for invalid in [f64::NAN, f64::INFINITY, -1.0] {
            assert!(matches!(ask(Some(invalid.to_bits()), section, 32), Some(JoinFault::Distance)));
        }
    }
}
