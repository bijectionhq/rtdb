// What a projected restorable floor keeps (`rtdb_writer` `RetentionSnapshot::project`).
use crate::floor_step::{Frozen, fence_stands, fenced, holds_stand, kept, lane, lowest, opening_held, stands_over};
use vstd::prelude::*;

verus! {

/// A projection requires an extension of the same log with the same restore links.
fn a_projection_requires_the_same_history(frozen: Frozen) {
    let stands = holds_stand(frozen);
    assert(stands ==> frozen.same_log && frozen.end <= frozen.now && frozen.same_line);
}

/// Recheck the window and raise as well as the individual holds.
fn a_floor_is_dropped_when_any_hold_changed(frozen: Frozen)
{
    let stands = holds_stand(frozen);
    assert(stands ==> frozen.same_window && frozen.same_raise && frozen.same_fence
        && frozen.same_pins && frozen.same_scoped);
}

/// Records that only extend the log leave the projection as it is, so a busy writer can raise its floor.
fn more_records_alone_drop_no_floor(frozen: Frozen)
    requires frozen.same_log, frozen.same_line, frozen.end <= frozen.now, crate::floor_step::same_holds(frozen),
{
    let stands = holds_stand(frozen);
    assert(stands);
}

proof fn the_lowest_is_below_each(readable: u64, holds: Seq<u64>, n: int, j: int)
    requires 0 <= j < n <= holds.len(),
    ensures lowest(readable, holds, n) <= holds[j], lowest(readable, holds, n) <= readable,
    decreases n,
{
    reveal(lowest);
    if j < n - 1 {
        the_lowest_is_below_each(readable, holds, n - 1, j);
    } else if n > 1 {
        the_lowest_is_below_each(readable, holds, n - 1, 0);
    } else {
        assert(lowest(readable, holds, 0) == readable);
    }
}

/// Only the owner's own raise takes away history that a hold still reads.
proof fn only_a_raise_passes_a_hold(readable: u64, holds: Seq<u64>, raised: Option<u64>, j: int)
    requires 0 <= j < holds.len(), kept(readable, holds, raised) > holds[j],
    ensures raised == Some(kept(readable, holds, raised)),
{
    the_lowest_is_below_each(readable, holds, holds.len() as int, j);
}

proof fn a_standing_birth_is_held(after: Option<u64>, decided: Option<u64>, births: Seq<u64>, n: int, j: int)
    requires 0 <= j < n <= births.len(), stands_over(decided, births[j]),
    ensures lane(after, decided, births, n) is Some, lane(after, decided, births, n)->0 <= births[j],
    decreases n,
{
    reveal(lane);
    if j < n - 1 {
        a_standing_birth_is_held(after, decided, births, n - 1, j);
    }
}

/// A database that decided nothing after a child's birth cut keeps that cut, so the next child of the split can fork it.
proof fn the_closing_cut_of_a_split_stays(
    readable: u64, holds: Seq<u64>, after: Option<u64>, decided: Option<u64>, births: Seq<u64>, j: int, h: int,
)
    requires
        0 <= j < births.len(),
        stands_over(decided, births[j]),
        0 <= h < holds.len(),
        Some(holds[h]) == lane(after, decided, births, births.len() as int),
    ensures kept(readable, holds, None) <= births[j],
{
    a_standing_birth_is_held(after, decided, births, births.len() as int, j);
    the_lowest_is_below_each(readable, holds, holds.len() as int, h);
}

/// Once the database decides after every birth cut, no child holds anything, however many are linked.
proof fn a_later_decision_ends_every_birth_hold(after: Option<u64>, decided: Option<u64>, births: Seq<u64>, n: int)
    requires 0 <= n <= births.len(), forall|j: int| 0 <= j < births.len() ==> !stands_over(decided, #[trigger] births[j]),
    ensures lane(after, decided, births, n) == after,
    decreases n,
{
    reveal(lane);
    if n > 0 {
        a_later_decision_ends_every_birth_hold(after, decided, births, n - 1);
        assert(!stands_over(decided, births[n - 1]));
    }
}

proof fn the_lane_only_falls(after: Option<u64>, decided: Option<u64>, births: Seq<u64>, n: int)
    requires 0 <= n <= births.len(), after is Some,
    ensures lane(after, decided, births, n) is Some, lane(after, decided, births, n)->0 <= after->0,
    decreases n,
{
    reveal(lane);
    if n > 0 {
        the_lane_only_falls(after, decided, births, n - 1);
    }
}

/// While a suspension stands and no ordered raise passed its fence, the floor stays at or below the fence.
proof fn the_fence_of_a_suspension_stays(
    readable: u64, holds: Seq<u64>, decided: Option<u64>, births: Seq<u64>,
    fence: u64, raised: Option<u64>, h: int,
)
    requires
        fence_stands(fence, raised, false),
        0 <= h < holds.len(),
        Some(holds[h]) == lane(fenced(fence, raised, false), decided, births, births.len() as int),
    ensures kept(readable, holds, raised) <= fence,
{
    the_lane_only_falls(fenced(fence, raised, false), decided, births, births.len() as int);
    the_lowest_is_below_each(readable, holds, holds.len() as int, h);
}

fn a_merged_lane_keeps_the_fence_and_the_window(
    fence: u64, raised: Option<u64>, recorded: Option<i64>, floor: i64, version: u64,
) {
    let retired = crate::floor_step::fence_retired(recorded, floor);
    let cursor = crate::floor_step::fenced_lane(fence, raised, retired);
    let held = crate::floor_step::window_lane(cursor, Some(version));
    assert(held is Some && held->0 <= version);
    assert(recorded is None && (raised is None || raised->0 <= fence) ==> held->0 <= fence);
}

/// The fence delays no ordered destruction: once the owner raised the floor past it, it holds nothing.
proof fn an_ordered_raise_ends_the_hold_of_a_fence(fence: u64, raised: u64, retired: bool)
    requires raised > fence,
    ensures fenced(fence, Some(raised), retired) is None,
{
}

/// The floor never falls below a raise.
proof fn a_raise_stands(readable: u64, holds: Seq<u64>, raised: u64)
    ensures kept(readable, holds, Some(raised)) >= raised,
{
}

/// The commit times of a line, which never fall.
pub open spec fn in_order(times: Seq<i64>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < times.len() ==> #[trigger] times[i] <= #[trigger] times[j]
}

/// The commit whose state stands at `moment`: the last one that is not after it.
pub open spec fn stood_at(times: Seq<i64>, moment: int, at: int) -> bool {
    &&& 0 <= at < times.len()
    &&& times[at] <= moment
    &&& forall|j: int| at < j < times.len() ==> moment < #[trigger] times[j]
}

/// Where a root puts the floor that no other hold keeps lower.
pub open spec fn risen(floor: i64, opening: i64, recorded: Option<i64>) -> i64 {
    if opening_held(floor, opening, recorded) { recorded->0 } else if floor < opening { opening } else { floor }
}

/// Every state that stood at some moment of the window can be read: the floor is not above its commit. The premise on the
/// floor in force is this law for the moment at which the window opened before, since that moment never falls.
proof fn every_state_of_the_window_can_be_read(times: Seq<i64>, floor: i64, opening: i64, first: int, moment: int, at: int)
    requires
        in_order(times),
        stood_at(times, opening + 1, first),
        floor <= times[first],
        opening < moment,
        stood_at(times, moment, at),
    ensures risen(floor, opening, Some(times[first])) <= times[at],
{
    if at < first {
        assert(moment < times[first]);
    }
    assert(times[first] <= times[at]);
}

/// Nothing that was deleted stays longer than promised: what a commit ended goes as soon as the window opens at or after
/// that commit, as it would with no hold at all.
proof fn what_a_deletion_ended_goes_with_the_window(times: Seq<i64>, floor: i64, opening: i64, first: int, deletion: int)
    requires
        in_order(times),
        stood_at(times, opening + 1, first),
        0 <= deletion < times.len(),
        times[deletion] <= opening,
    ensures times[deletion] <= risen(floor, opening, Some(times[first])),
{
    if first < deletion {
        assert(opening + 1 < times[deletion]);
    }
    assert(times[deletion] <= times[first]);
}

/// One commit whose time leaps ahead by more than the window, by a wrong clock or after a quiet time: the state before it stays.
proof fn a_leap_keeps_the_state_before_it(floor: i64, before: i64, leap: i64, window: i64)
    requires floor <= before, 1 < window, before + window < leap, i64::MIN + window <= leap,
    ensures
        stood_at(seq![before, leap], leap - window + 1, 0),
        risen(floor, (leap - window) as i64, Some(before)) == before,
{
}

/// The hold of a leap ends once the line has run a whole window past it, and so it does for two leaps in a row.
proof fn a_leap_is_forgotten_a_window_later(floor: i64, before: i64, leap: i64, later: i64, window: i64)
    requires before < leap, 1 < window, leap + window <= later, i64::MIN + window <= later,
    ensures before < risen(floor, (later - window) as i64, Some(leap)),
{
}

/// The floor never falls.
proof fn a_standing_commit_lowers_no_floor(floor: i64, opening: i64, recorded: Option<i64>)
    ensures floor <= risen(floor, opening, recorded),
{
}

}
