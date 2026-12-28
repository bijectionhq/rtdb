//! Request bounds, correlated origins and progress between two spatial join pages.
//! Nearest probes finish per left row. Spatial joins may resume inside that row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::admission::{self, SpatialProgressDecision as Decision};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Start {
    pub skip: u32,
    pub has_right: bool,
}

/// Comparisons against the pending probe and the prior left ranking, after checking each ranking.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Continuation {
    pub skip: u32,
    pub right_matches: bool,
    pub same_left: bool,
    pub later_left: bool,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Origin<T> {
    Null,
    Point(T, T),
    Other,
}

/// The vector mode is part of the request. An unspecified mode gives no exactness guarantee.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: spatial_join
pub(super) enum LeftRank { Text, Spatial, ExactVector, ApproximateVector, ImplicitVector }

/// Only ordered rows or a single exact ranking can supply a correlated left page.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: spatial_join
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
// lean-link: spatial_join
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

/// A nearest continuation always names its left position.
/// A spatial continuation can still be inside the first page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match cursor {
        None => out == Ok(None),
        Some(Some(left)) => out == Ok(Some(left)),
        Some(None) => out == if nearest { Err(NearestFault::Cursor) } else { Ok(None) },
    },
))]
pub(super) fn left_position_step<T>(nearest: bool, cursor: Option<Option<T>>) -> Result<Option<T>, NearestFault> {
    match cursor {
        Some(None) if nearest => Err(NearestFault::Cursor),
        Some(left) => Ok(left),
        None => Ok(None),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_nearest_requires_a_position_in_every_continuation() {
    assert!(matches!(left_position_step::<u32>(true, None), Ok(None)));
    assert!(matches!(left_position_step::<u32>(false, Some(None)), Ok(None)));
    assert!(matches!(left_position_step::<u32>(true, Some(None)), Err(NearestFault::Cursor)));
    assert!(matches!(left_position_step(true, Some(Some(3))), Ok(Some(3))));
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn skipped(start: Option<Start>) -> u32 {
    match start { None => 0u32, Some(s) => s.skip }
}

/// A pending right probe owns the last visited row. Resuming after all
/// visited rows in the same ranking requires a full page of pairs.
pub(super) open spec fn admitted(
    start: Option<Start>, pending: bool, next: Option<Continuation>,
    right_len: usize, pairs: usize, limit: u32, rows: u32,
) -> bool {
    let visited = (skipped(start) as int) + (right_len as int);
    let fresh = match start { None => true, Some(s) => s.skip == 0 && !s.has_right };
    visited <= rows && (right_len > 0 || fresh) && match next {
        None => !pending,
        Some(n) => n.right_matches && n.skip < rows && (
            if pending { n.same_left && n.skip + 1 == visited }
            else if n.skip == 0 { n.later_left }
            else { n.same_left && n.skip == visited && (pairs as int) == (limit as int) }
        ),
    }
}

// lean-link: spatial_join = RTDB.Read.JoinPages.cursorRoom
pub(super) open spec fn cursor_room(skip: Option<u32>, rows: u32) -> bool {
    match skip {
        None => true,
        Some(done) => done < rows,
    }
}

// lean-link: spatial_join = RTDB.Read.JoinPages.nearestPage
pub(super) open spec fn nearest_page_spec(rank: LeftRank, limit: u32, embedded: bool) -> LeftPage {
    if rank is ApproximateVector || rank is ImplicitVector {
        LeftPage::Unsupported
    } else if embedded {
        LeftPage::EmbeddedCursor
    } else {
        LeftPage::Ranked(limit)
    }
}

// lean-link: spatial_join = RTDB.Read.JoinPages.leftIssue
pub(super) open spec fn left_issue(left: LeftPage, rows: u32) -> Option<LeftFault> {
    match left {
        LeftPage::Unsupported => Some(LeftFault::Unsupported),
        LeftPage::EmbeddedCursor => Some(LeftFault::EmbeddedCursor),
        LeftPage::Ranked(limit) => if 0 < limit && limit <= rows { None } else { Some(LeftFault::Limit) },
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == skipped(start)))]
fn rows_skipped(start: Option<Start>) -> u32 {
    match start {
        Some(cursor) => cursor.skip,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match next {
        None => decision == Decision::Done,
        Some(n) => (decision == Decision::ResumeLeft && n.later_left)
            || ((decision == Decision::ResumeRight || decision == Decision::ResumeSkip) && n.same_left),
    },
))]
fn is_confirmed(decision: Decision, next: Option<Continuation>) -> bool {
    match decision {
        Decision::Reject => false,
        Decision::Done => next.is_none(),
        Decision::ResumeRight | Decision::ResumeSkip => match next {
            Some(n) => n.same_left,
            None => false,
        },
        Decision::ResumeLeft => match next {
            Some(n) => n.later_left,
            None => false,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(start, pending, next, right_len, pairs, limit, rows),
))]
pub(super) fn admits(
    start: Option<Start>, pending: bool, next: Option<Continuation>,
    right_len: usize, pairs: usize, limit: u32, rows: u32,
) -> bool {
    let prior_right = match start { Some(s) => s.has_right, None => false };
    let (next_skip, right_matches) = match next {
        Some(n) => (n.skip, n.right_matches),
        None => (0, false),
    };
    let decision = admission::decide_spatial_progress(
        rows_skipped(start), right_len, rows, prior_right, pending,
        next.is_some(), right_matches, next_skip, pairs, limit,
    );
    is_confirmed(decision, next)
}

/// Geometry origins are handled separately. Of the remaining origins, only a point issues a probe.
/// Missing and null origins have no location, and any other type is a schema refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match origin {
        None => Ok(None),
        Some(Origin::Null) => Ok(None),
        Some(Origin::Point(x, y)) => Ok(Some((x, y))),
        Some(Origin::Other) => Err(()),
    },
))]
pub(super) fn origin_point<T>(origin: Option<Origin<T>>) -> Result<Option<(T, T)>, ()> {
    match origin {
        None | Some(Origin::Null) => Ok(None),
        Some(Origin::Point(lon, lat)) => Ok(Some((lon, lat))),
        Some(Origin::Other) => Err(()),
    }
}

/// Refuse the rank before inspecting the cursor, and check its limit only on a fresh page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == nearest_page_spec(rank, limit, embedded),
))]
pub(super) fn nearest_page(rank: LeftRank, limit: u32, embedded: bool) -> LeftPage {
    match rank {
        LeftRank::ImplicitVector | LeftRank::ApproximateVector => LeftPage::Unsupported,
        LeftRank::Text | LeftRank::Spatial | LeftRank::ExactVector => {
            if embedded { LeftPage::EmbeddedCursor } else { LeftPage::Ranked(limit) }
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
pub(super) fn distance_is_sound(distance: Option<u64>) -> bool {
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
pub(super) fn left_page_fault(left: LeftPage, rows: u32) -> Option<LeftFault> {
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
            else if !sound_distance(radius) { Some(NearestFault::Radius) }
            else if scope.section_cursor { Some(NearestFault::Section) }
            else if scope.left_membership || scope.right_membership { Some(NearestFault::Membership) }
            else if inside(cursor) { Some(NearestFault::Cursor) }
            else { None },
    },
))]
pub(super) fn nearest_fault(
    left: LeftPage, rows: u32, per: u32, cap: u32, radius: Option<u64>, scope: Scope, cursor: Option<(u32, bool)>,
) -> Option<NearestFault> {
    if let Some(issue) = left_page_fault(left, rows) { return Some(NearestFault::Left(issue)); }
    if !admission::join_limit(per, cap) { return Some(NearestFault::Per); }
    if !distance_is_sound(radius) { return Some(NearestFault::Radius); }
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
    fn a_pending_probe_holds_its_left_ranking_on_the_last_visited_row() {
        let start = Some(Start { skip: 3, has_right: true });
        let next = Continuation { skip: 4, right_matches: true, same_left: true, later_left: false };
        let ask = |next| admits(start, true, next, 2, 1, 8, 32);
        assert!(ask(Some(next)));
        assert!(!ask(Some(Continuation { skip: 5, ..next })));
        assert!(!ask(Some(Continuation { same_left: false, later_left: true, ..next })));
        assert!(!ask(Some(Continuation { right_matches: false, ..next })));
        assert!(!ask(None));
        assert!(!admits(start, true, Some(next), usize::MAX, 1, 8, 32));
    }

    #[test]
    fn resuming_between_rows_needs_a_full_page_or_a_strictly_later_ranking() {
        let next = Continuation { skip: 2, right_matches: true, same_left: true, later_left: false };
        assert!(admits(None, false, Some(next), 2, 8, 8, 32));
        assert!(!admits(None, false, Some(next), 2, 7, 8, 32));
        let first = Continuation { skip: 0, ..next };
        assert!(!admits(None, false, Some(first), 2, 8, 8, 32));
        let later = Continuation { same_left: false, later_left: true, ..first };
        assert!(admits(None, false, Some(later), 2, 0, 8, 32));
        assert!(admits(None, false, None, 0, 0, 8, 32));
    }

    #[test]
    fn nearest_origins_preserve_coordinate_order_and_distinguish_null_from_nonpoint() {
        assert_eq!(origin_point::<i32>(None), Ok(None));
        assert_eq!(origin_point::<i32>(Some(Origin::Null)), Ok(None));
        assert_eq!(origin_point(Some(Origin::Point(-71, 42))), Ok(Some((-71, 42))));
        assert_eq!(origin_point::<i32>(Some(Origin::Other)), Err(()));
    }

    #[test]
    fn only_a_fresh_single_exact_ranking_exposes_its_limit() {
        let issue = |rank, limit, embedded| left_page_fault(nearest_page(rank, limit, embedded), 32);
        for rank in [LeftRank::ApproximateVector, LeftRank::ImplicitVector] {
            assert!(matches!(issue(rank, 0, true), Some(LeftFault::Unsupported)));
            assert!(matches!(issue(rank, 32, false), Some(LeftFault::Unsupported)));
        }
        for rank in [LeftRank::Text, LeftRank::Spatial, LeftRank::ExactVector] {
            assert!(matches!(issue(rank, 0, true), Some(LeftFault::EmbeddedCursor)));
            assert!(matches!(issue(rank, 33, false), Some(LeftFault::Limit)));
            assert!(issue(rank, 32, false).is_none());
        }
    }

    #[test]
    fn a_nearest_join_requires_a_whole_left_ranking_and_completes_every_probe() {
        let ask = |left, cursor| nearest_fault(left, 32, 64, 64, Some((-0.0f64).to_bits()), NAMED, cursor);
        assert!(ask(LeftPage::Ranked(32), Some((0, false))).is_none());
        assert!(nearest_fault(LeftPage::Ranked(1), 32, 1, 64, None, NAMED, None).is_none());
        for radius in [f64::INFINITY, f64::NAN, -1.0] {
            assert!(matches!(nearest_fault(LeftPage::Ranked(1), 32, 1, 64, Some(radius.to_bits()), NAMED, None), Some(NearestFault::Radius)));
        }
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
