//! How low a restorable floor must stay, and whether this database's own log can record it.
//!
//! History below the floor can go, so each hold keeps the floor at or below what it reads. A floor that the owner raised
//! stands above every hold. No raise is admitted while a suspension stands, so none passes its fence.
//! `verification/verus/retention_floor` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a projected floor was judged under, compared with what is in force now.
#[derive(Clone, Copy)]
pub struct Frozen {
    /// The log and its positions are those of the projection, and so is the birth of the database.
    pub same_log: bool,
    /// The last position that the projection saw, and the last one now.
    pub end: u64,
    pub now: u64,
    /// No restore changed which versions survive.
    pub same_line: bool,
    pub same_window: bool,
    pub same_raise: bool,
    pub same_fence: bool,
    pub same_pins: bool,
    pub same_scoped: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Everything that can keep the floor lower is as it was.
pub open spec fn same_holds(frozen: Frozen) -> bool {
    frozen.same_window && frozen.same_raise && frozen.same_fence && frozen.same_pins && frozen.same_scoped
}

/// The lowest of `readable` and the first `n` holds.
#[verifier::opaque]
pub open spec fn lowest(readable: u64, holds: Seq<u64>, n: int) -> u64
    decreases n,
{
    if n <= 0 {
        readable
    } else {
        let held = lowest(readable, holds, n - 1);
        if holds[n - 1] < held { holds[n - 1] } else { held }
    }
}

pub open spec fn kept(readable: u64, holds: Seq<u64>, raised: Option<u64>) -> u64 {
    let held = lowest(readable, holds, holds.len() as int);
    match raised {
        Some(raised) => if held < raised { raised } else { held },
        None => held,
    }
}

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.ownFrame
pub open spec fn own(position: u64, opening: u64, inherited: Option<u64>) -> bool {
    match inherited {
        Some(birth) => opening < position && birth < position,
        None => opening < position,
    }
}

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.withinFrontier
pub open spec fn within_frontier_spec(position: u64, frontier: u64) -> bool {
    position <= frontier
}

/// Whether a fork child born at `at` holds it: nothing after `at` was decided, as far as the head can tell.
pub open spec fn stands_over(decided: Option<u64>, at: u64) -> bool {
    decided is None || decided->0 <= at
}

/// The lowest of `after` and the first `n` birth cuts that hold.
#[verifier::opaque]
pub open spec fn lane(after: Option<u64>, decided: Option<u64>, births: Seq<u64>, n: int) -> Option<u64>
    decreases n,
{
    if n <= 0 {
        after
    } else {
        let held = lane(after, decided, births, n - 1);
        let at = births[n - 1];
        if stands_over(decided, at) && !(held is Some && held->0 <= at) { Some(at) } else { held }
    }
}

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.retired
pub open spec fn fence_retired_spec(recorded: Option<i64>, floor: i64) -> bool {
    match recorded { Some(time) => time < floor, None => false }
}

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.needBirths
pub open spec fn need_births_spec(recorded: Option<i64>, opening: i64) -> bool {
    match recorded { Some(time) => time < opening, None => true }
}

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.lower
pub open spec fn window_lane_spec(after: Option<u64>, standing: Option<u64>) -> Option<u64> {
    match standing {
        None => after,
        Some(version) => match after {
            None => standing,
            Some(cursor) => if cursor <= version { after } else { standing },
        },
    }
}

/// Whether the fence of a standing suspension holds history: no read at it is refused yet, neither by the floor that the
/// owner `raised` nor because its time was `retired`.
// lean-link: retention_holds = RTDB.Writer.RetentionHolds.stands
pub open spec fn fence_stands(fence: u64, raised: Option<u64>, retired: bool) -> bool {
    match raised { Some(bound) => !retired && bound <= fence, None => !retired }
}

/// The fence, while it stands.
// lean-link: retention_holds = RTDB.Writer.RetentionHolds.fenced
pub open spec fn fenced(fence: u64, raised: Option<u64>, retired: bool) -> Option<u64> {
    if fence_stands(fence, raised, retired) { Some(fence) } else { None }
}

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.searchOpening
pub open spec fn search_opening_spec(floor: i64, opening: i64) -> bool {
    floor < opening
}

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.openingInstant
pub open spec fn opening_instant_spec(opening: i64) -> int {
    if opening == i64::MAX { opening as int } else { opening as int + 1 }
}

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.tryPredecessor
pub open spec fn predecessor_candidate_spec(next: u64, recorded: Option<i64>, moment: i64) -> bool {
    next > 0 && recorded != Some(moment)
}

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.knownStart
pub open spec fn known_start_spec(time: i64) -> Option<u64> {
    if time == i64::MIN { Some(0) } else { None }
}

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.readablePosition
pub open spec fn readable_position_spec(first: Option<u64>, frontier: u64) -> u64 {
    match first { Some(version) => version, None => frontier }
}

/// Whether the commit that stood as the window opened keeps the floor at its time: the window alone would pass it, and the
/// `floor` in force has not.
// lean-link: retention_holds = RTDB.Writer.RetentionHolds.held
pub open spec fn opening_held(floor: i64, opening: i64, recorded: Option<i64>) -> bool {
    match recorded { Some(time) => floor <= time && time < opening, None => false }
}

} // verus!

/// An undated fence has no evidence of retirement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fence_retired_spec(recorded, floor)))]
pub fn fence_retired(recorded: Option<i64>, floor: i64) -> bool {
    match recorded { Some(time) => floor > time, None => false }
}

/// The birth index can be skipped only with a dated decision inside the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == need_births_spec(recorded, opening)))]
pub fn need_births(recorded: Option<i64>, opening: i64) -> bool {
    match recorded { Some(time) => opening > time, None => true }
}

/// Merge the suspension hold with the first reader of the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == window_lane_spec(after, standing)))]
pub fn window_lane(after: Option<u64>, standing: Option<u64>) -> Option<u64> {
    match (after, standing) {
        (Some(cursor), Some(version)) => if cursor < version { after } else { standing },
        (Some(_), None) => after,
        (None, _) => standing,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == search_opening_spec(floor, opening)))]
pub fn search_opening(floor: i64, opening: i64) -> bool {
    opening > floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == opening_instant_spec(opening)))]
pub fn opening_instant(opening: i64) -> i64 {
    if opening == i64::MAX { opening } else { opening + 1 }
}

/// A commit exactly at the moment needs the time lookup, as does a predecessor undone by a restore.
/// The caller checks the candidate against the restore record before using it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> predecessor_candidate_spec(next, recorded, moment),
    out matches Some(before) ==> before as int + 1 == next,
))]
pub fn predecessor_candidate(next: u64, recorded: Option<i64>, moment: i64) -> Option<u64> {
    if next == 0 { return None; }
    if let Some(time) = recorded {
        if time == moment { return None; }
    }
    Some(next - 1)
}

/// Only an unbounded window fixes the start without consulting the time index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == known_start_spec(time)))]
pub fn known_start(time: i64) -> Option<u64> {
    if time > i64::MIN { None } else { Some(0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == readable_position_spec(first, frontier)))]
pub fn readable_position(first: Option<u64>, frontier: u64) -> u64 {
    match first { Some(at) => at, None => frontier }
}

/// Whether a projected floor still holds. Later records only extend the time index that it was read from, but a changed hold,
/// window or raise can call for another floor, and a restore for another version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (frozen.same_log && frozen.end <= frozen.now && frozen.same_line && same_holds(frozen)),
))]
pub fn holds_stand(frozen: Frozen) -> bool {
    frozen.same_log && frozen.now >= frozen.end && frozen.same_line
        && frozen.same_window && frozen.same_raise && frozen.same_fence
        && frozen.same_pins && frozen.same_scoped
}

/// The floor for a history readable from `readable` on, under `holds` and the floor that was `raised`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kept(readable, holds@, raised)))]
pub fn kept_floor(readable: u64, holds: &[u64], raised: Option<u64>) -> u64 {
    let mut held = readable;
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(lowest(readable, holds@, 0) == readable) by { reveal(lowest); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= holds.len(),
            held == lowest(readable, holds@, i as int),
        decreases holds.len() - i,
    ))]
    while i < holds.len() {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(lowest); }
        if holds[i] < held { held = holds[i]; }
        i += 1;
    }
    match raised {
        Some(raised) => if held < raised { raised } else { held },
        None => held,
    }
}

/// The lowest version that `after`, an earlier hold, or the birth cut of a fork child in `births` needs. A birth cut holds
/// while nothing after it was `decided`. A head that does not know what it decided keeps every one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lane(after, decided, births@, births@.len() as int)))]
pub fn lowest_lane(after: Option<u64>, decided: Option<u64>, births: &[u64]) -> Option<u64> {
    let mut held = after;
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(lane(after, decided, births@, 0) == after) by { reveal(lane); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= births.len(),
            held == lane(after, decided, births@, i as int),
        decreases births.len() - i,
    ))]
    while i < births.len() {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(lane); }
        let at = births[i];
        let stands = match decided {
            Some(decided) => decided <= at,
            None => true,
        };
        let lower = match held {
            Some(held) => at < held,
            None => true,
        };
        if stands && lower { held = Some(at); }
        i += 1;
    }
    held
}

/// The version that the `fence` of a standing suspension needs. A fence whose history is gone holds nothing:
/// an earlier build `raised` the floor past it, or its time was `retired`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fenced(fence, raised, retired)))]
pub fn fenced_lane(fence: u64, raised: Option<u64>, retired: bool) -> Option<u64> {
    let unraised = match raised {
        Some(raised) => raised <= fence,
        None => true,
    };
    if unraised && !retired { Some(fence) } else { None }
}

/// Whether the floor stays at `recorded`, the time of the commit that stood in the first moment after `opening`. The window
/// alone would put the floor at `opening`. That commit made the state that every reader of the first moments of the window
/// sees, however long before the window it was, so its state goes only when a later one stands there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == opening_held(floor, opening, recorded)))]
pub fn holds_opening(floor: i64, opening: i64, recorded: Option<i64>) -> bool {
    match recorded {
        Some(at) => floor <= at && at < opening,
        None => false,
    }
}

/// Whether `position` lies past both births of the log: its `opening` version, and the last version that it inherited.
/// Only such a position has a frame of this log to record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == own(position, opening, inherited)))]
pub fn past_opening(position: u64, opening: u64, inherited: Option<u64>) -> bool {
    match inherited {
        Some(birth) => position > opening && position > birth,
        None => position > opening,
    }
}

/// The first survivor after a restore must still lie in the applied prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within_frontier_spec(position, frontier)))]
pub fn within_frontier(position: u64, frontier: u64) -> bool {
    frontier >= position
}

/// The time floor that a root records: `readable`, held down by the time at the `lane` that something still reads, by the
/// oldest read `pin` of this process and by the oldest `recorded` pin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= readable,
    lane matches Some(at) ==> out <= at,
    pin matches Some(at) ==> out <= at,
    recorded matches Some(at) ==> out <= at,
    out == readable || lane == Some(out) || pin == Some(out) || recorded == Some(out),
))]
pub fn held_time(readable: i64, lane: Option<i64>, pin: Option<i64>, recorded: Option<i64>) -> i64 {
    let mut floor = readable;
    if let Some(at) = lane {
        if at < floor { floor = at; }
    }
    if let Some(at) = pin {
        if at < floor { floor = at; }
    }
    if let Some(at) = recorded {
        if at < floor { floor = at; }
    }
    floor
}

#[test]
fn opening_uses_the_next_instant_and_never_skips_an_exact_commit() {
    assert_eq!(opening_instant(-1), 0);
    assert_eq!(opening_instant(i64::MAX), i64::MAX);
    assert_eq!(predecessor_candidate(0, None, 5), None);
    assert_eq!(predecessor_candidate(1, None, 5), Some(0));
    assert_eq!(predecessor_candidate(7, Some(5), 5), None);
    assert_eq!(predecessor_candidate(7, Some(6), 5), Some(6));
}

#[test]
fn an_unbounded_window_starts_at_zero_and_a_missing_crossing_keeps_the_head() {
    assert_eq!(known_start(i64::MIN), Some(0));
    assert_eq!(known_start(i64::MIN + 1), None);
    assert_eq!(readable_position(None, 11), 11);
    assert_eq!(readable_position(Some(0), 11), 0);
    assert_eq!(readable_position(Some(7), 11), 7);
}

#[test]
fn the_applied_frontier_is_inclusive_even_at_the_last_version() {
    assert!(within_frontier(0, 0));
    assert!(within_frontier(u64::MAX, u64::MAX));
    assert!(!within_frontier(u64::MAX, u64::MAX - 1));
}

#[test]
fn an_undated_fence_stays_and_an_undated_decision_keeps_the_birth_search() {
    for (recorded, retired, search) in [
        (None, false, true), (Some(i64::MIN), true, true),
        (Some(0), false, false), (Some(i64::MAX), false, false),
    ] {
        assert_eq!(fence_retired(recorded, 0), retired);
        assert_eq!(need_births(recorded, 0), search);
    }
}

#[test]
fn the_window_reader_and_suspension_both_hold_the_floor() {
    assert!(!search_opening(8, 8));
    assert!(search_opening(i64::MIN, i64::MAX));
    assert_eq!(window_lane(None, None), None);
    assert_eq!(window_lane(None, Some(0)), Some(0));
    assert_eq!(window_lane(Some(0), None), Some(0));
    assert_eq!(window_lane(fenced_lane(3, None, false), Some(4)), Some(3));
    assert_eq!(window_lane(fenced_lane(3, None, false), Some(2)), Some(2));
}

#[test]
fn a_time_floor_stays_at_the_oldest_reader() {
    assert_eq!(held_time(9, None, None, None), 9);
    assert_eq!(held_time(9, Some(12), Some(10), None), 9);
    assert_eq!(held_time(9, Some(3), Some(5), Some(4)), 3);
    assert_eq!(held_time(9, Some(7), Some(5), Some(6)), 5);
    assert_eq!(held_time(9, None, Some(7), Some(2)), 2);
}

#[test]
fn a_birth_cut_holds_only_while_nothing_after_it_was_decided() {
    assert_eq!(lowest_lane(None, Some(7), &[7, 9]), Some(7), "the closing cut of a split whose second child is not born");
    assert_eq!(lowest_lane(None, Some(8), &[7, 9]), Some(9), "a later decision ends the hold at 7");
    assert_eq!(lowest_lane(None, Some(10), &[7, 9]), None);
    assert_eq!(lowest_lane(Some(5), Some(7), &[7]), Some(5));
    assert_eq!(lowest_lane(None, None, &[7]), Some(7), "a head that does not know keeps it");
    assert_eq!(lowest_lane(Some(5), Some(7), &[]), Some(5));
}

#[test]
fn a_fence_holds_while_its_history_stands() {
    assert_eq!(fenced_lane(7, None, false), Some(7));
    assert_eq!(fenced_lane(7, Some(7), false), Some(7), "a raise to the fence leaves it readable");
    assert_eq!(fenced_lane(7, Some(8), false), None, "a raise of an earlier build past the fence left nothing to hold");
    assert_eq!(fenced_lane(7, None, true), None);
}

#[test]
fn the_commit_that_stood_as_the_window_opened_holds_the_floor() {
    assert!(holds_opening(3, 100, Some(20)), "no commit between 20 and the opening, so its state is still read there");
    assert!(!holds_opening(3, 100, Some(100)), "the window alone keeps it");
    assert!(!holds_opening(30, 100, Some(20)), "a floor that passed it does not fall back");
    assert!(!holds_opening(3, 100, None));
}

#[test]
fn a_hold_lowers_the_floor_and_a_raise_stands_above_it() {
    assert_eq!(kept_floor(9, &[], None), 9);
    assert_eq!(kept_floor(9, &[7, 4, 12], None), 4);
    assert_eq!(kept_floor(9, &[7, 4], Some(6)), 6);
    assert_eq!(kept_floor(9, &[], Some(6)), 9);
    assert!(past_opening(3, 2, None) && !past_opening(3, 3, None) && !past_opening(3, 0, Some(3)));
}
