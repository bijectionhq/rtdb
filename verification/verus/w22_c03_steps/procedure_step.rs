//! What a procedure costs, which cells and arguments it admits, and which states its finite table holds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which limit a plan of too many cells exceeds first.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Admission { Admitted, Reads, Writes }

#[cfg(verus_keep_ghost)]
verus! {

/// The most cells of one plan.
pub open spec fn most_cells() -> int { 256 }

/// The states from `first` to `last`, both of them included.
pub open spec fn states(first: int, last: int) -> int { last - first + 1 }

/// A step from `state` ends within the bounds.
pub open spec fn lands(state: int, delta: int, first: int, last: int) -> bool {
    first <= state + delta <= last
}

/// Judging a plan costs one unit of fuel, and three more for each cell.
pub open spec fn plan_fuel(cells: int) -> int { 1 + 3 * cells }

/// A plan holds its encoding, a word for itself and one for each cell.
pub open spec fn plan_bytes(encoded: int, cells: int) -> int { encoded + 8 + 8 * cells }

/// A finite table holds its artifact, the length of that artifact and one byte for each state.
pub open spec fn table_bytes(artifact: int, count: int) -> int { artifact + 4 + count }

}

/// Whether the declared reads and writes admit a plan of `cells`. The reads are judged first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Reads <==> cells > reads,
    out is Writes <==> cells <= reads && cells > writes,
))]
pub(super) fn admission(cells: usize, reads: u16, writes: u16) -> Admission {
    if cells > reads as usize {
        Admission::Reads
    } else if cells > writes as usize {
        Admission::Writes
    } else {
        Admission::Admitted
    }
}

/// Whether one plan may hold so many cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cells <= most_cells()))]
pub(super) fn is_bounded(cells: usize) -> bool {
    cells <= 256
}

/// Whether a cell lies in the plan's place, has a bound to hold and moves at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_place && min <= max && delta != 0))]
pub(super) fn is_cell(same_place: bool, min: i64, max: i64, delta: i64) -> bool {
    same_place && min <= max && delta != 0
}

/// The fuel that a plan leaves to its evaluator, or none where the limit does not pay for the plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cells <= most_cells(),
    ensures
        out matches Some(left) ==> left == fuel - plan_fuel(cells as int),
        out is None <==> fuel < plan_fuel(cells as int),
))]
pub(super) fn fuel_after_plan(fuel: u64, cells: usize) -> Option<u64> {
    let cost = 1 + 3 * cells as u64;
    if fuel >= cost { Some(fuel - cost) } else { None }
}

/// The memory that a plan leaves to its evaluator, or none where the limit does not hold the plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cells <= most_cells(),
    ensures
        out matches Some(left) ==> left == memory - plan_bytes(encoded as int, cells as int),
        out is None <==> memory < plan_bytes(encoded as int, cells as int),
))]
pub(super) fn memory_after_plan(memory: u32, encoded: u32, cells: usize) -> Option<u32> {
    let cost = encoded as u64 + 8 + 8 * cells as u64;
    if memory as u64 >= cost { Some((memory as u64 - cost) as u32) } else { None }
}

/// How many states a finite table has between two bounds, or none where that is no state or more than `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(count) ==> count == states(first as int, last as int) && 1 <= count <= most,
        out is None <==> !(1 <= states(first as int, last as int) <= most),
))]
pub(super) fn state_count(first: i64, last: i64, most: u32) -> Option<u32> {
    let count = last as i128 - first as i128 + 1;
    if 1 <= count && count <= most as i128 { Some(count as u32) } else { None }
}

/// The bytes of a finite table, or none where 32 bits do not count them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == table_bytes(artifact as int, count as int),
        out is None <==> table_bytes(artifact as int, count as int) > u32::MAX,
))]
pub(super) fn image_bytes(artifact: u32, count: u32) -> Option<u32> {
    let bytes = artifact as u64 + 4 + count as u64;
    if bytes <= u32::MAX as u64 { Some(bytes as u32) } else { None }
}

/// The fuel once the table was read, which costs one unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(left) ==> left == fuel - 1, out is None <==> fuel == 0,
))]
pub(super) fn fuel_after_lookup(fuel: u64) -> Option<u64> {
    if fuel > 0 { Some(fuel - 1) } else { None }
}

/// The memory once a table is held, or none where it does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(left) ==> left == memory - image, out is None <==> memory < image,
))]
pub(super) fn memory_after_table(memory: u32, image: u32) -> Option<u32> {
    if memory >= image { Some(memory - image) } else { None }
}

/// Whether the decision at a state may stand: an enabled step ends within the bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !enabled || lands(state as int, delta as int, first as int, last as int),
))]
pub(super) fn may_decide(enabled: bool, state: i64, delta: i64, first: i64, last: i64) -> bool {
    let next = state as i128 + delta as i128;
    !enabled || (first as i128 <= next && next <= last as i128)
}

/// Where a finite table decides on a state, or none for a state below its first. A place past its end holds no decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> at == state - first,
        out is None <==> state < first || state - first > usize::MAX,
))]
pub(super) fn table_place(state: i64, first: i64) -> Option<usize> {
    let distance = state as i128 - first as i128;
    if 0 <= distance && distance <= usize::MAX as i128 { Some(distance as usize) } else { None }
}

/// Whether a table's entry enables the step.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> entry == 1))]
pub(super) fn is_enabled(entry: u8) -> bool {
    entry == 1
}

/// Whether a call may scale the registered deltas by `amount`. A finite table fixes its delta.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> amount > 0 && (finite ==> amount == 1)))]
pub(super) fn admits_amount(amount: i64, finite: bool) -> bool {
    amount > 0 && (!finite || amount == 1)
}
