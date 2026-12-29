//! A version that a pin holds can be opened by a read, as long as the pin holds.
//!
//! Two floors can refuse a version. The version floor is judged by its position, which every raise clamps at the version that the
//! pin holds. The time floor is judged by the recorded time of the version, and every root lets it rise at most to the time that
//! the pin records. So the two agree only if the pin records the time of the version that it holds, and no later one
//! ([`a_later_time_loses_the_version`]).
//!
//! Read and not proved:
//! - `Forks::pin_from` records the time of the version that stands at the time asked (shell `floor-raise`), and a feed or cursor pin
//!   that of its position (shell `pin-floor`).
//! - The admission found both floors at or below the pin (area `reclaim_kernel`, `admits_hold`).
//! - A restore that undoes the version ends the pin (area `history_floor`, `within`).

use crate::basis::RestoreLink;
use crate::coord::Version;
use crate::selection::{Selection, before_time_floor, classify_version, survives};
use crate::time_floor::{CatalogFloor, trailing};
use crate::timestamp::Timestamp;
use crate::version_floor::{kept_floor, lowest};
use vstd::prelude::*;

verus! {

proof fn the_lowest_is_at_most_a_hold(readable: u64, holds: Seq<u64>, n: int, j: int)
    requires 0 <= j < n <= holds.len(),
    ensures lowest(readable, holds, n) <= holds[j],
    decreases n,
{
    reveal(lowest);
    if j < n - 1 { the_lowest_is_at_most_a_hold(readable, holds, n - 1, j); }
}

/// The next root raises the time floor to the start of its window, but not past the oldest pin in force.
fn a_root_leaves_the_time_of_a_pin(floor: &mut CatalogFloor, opening: i64, oldest: i64, Ghost(pin): Ghost<Timestamp>)
    requires
        old(floor).time() <= pin.0,
        oldest <= pin.0,
    ensures
        old(floor).time() <= final(floor).time() <= pin.0,
{
    floor.raise(trailing(opening, Some(oldest)));
}

/// **A version that a pin holds opens after any later root.** `pin` is the time that the pin records and `at` the version that it
/// holds. `raised` is the version floor that an owner ordered, which was clamped at every hold.
fn a_held_version_opens(
    at: Version, recorded: Timestamp, Ghost(pin): Ghost<Timestamp>, head: Version, restores: &[RestoreLink],
    readable: u64, holds: &[u64], Ghost(held): Ghost<int>, raised: Option<u64>,
    floor: &mut CatalogFloor, opening: i64, oldest: i64,
) -> (opens: bool)
    requires
        pin == recorded,
        old(floor).time() <= pin.0,
        oldest <= pin.0,
        0 <= held < holds@.len(),
        holds@[held] == at.0,
        raised matches Some(raised) ==> raised <= at.0,
        survives(restores@, at),
        at.0 <= head.0,
    ensures opens,
{
    a_root_leaves_the_time_of_a_pin(floor, opening, oldest, Ghost(pin));
    proof { the_lowest_is_at_most_a_hold(readable, holds@, holds@.len() as int, held); }
    let lowest_version = Version(kept_floor(readable, holds, raised));
    let admitted = match classify_version(lowest_version, head, restores, at) {
        Selection::Admitted => true,
        _ => false,
    };
    admitted && !before_time_floor(Some(recorded), Timestamp(floor.at()))
}

/// A pin that records a later time than that of its version keeps the version and refuses it, once the window has passed both.
fn a_later_time_loses_the_version(recorded: Timestamp, pin: Timestamp, floor: &mut CatalogFloor, opening: i64) -> (opens: bool)
    requires
        old(floor).time() <= recorded.0,
        recorded.0 < pin.0,
        pin.0 <= opening,
    ensures !opens,
{
    floor.raise(trailing(opening, Some(pin.0)));
    !before_time_floor(Some(recorded), Timestamp(floor.at()))
}

}
