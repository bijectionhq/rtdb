use crate::part_room::{carried_from, numbered, units_left, versions_that_fit};
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// Every version from the `named`-th on keeps the posting of each unit that it carries, so whatever unit the next part seeks,
/// it finds the version.
pub open spec fn found(carried: Seq<Vec<usize>>, named: int, posted: Seq<bool>) -> bool {
    forall|at: int, unit: usize| named <= at < carried.len() && #[trigger] carried[at]@.contains(unit) ==> posted[unit as int]
}

/// What a later part sees of a row are the versions that the parts before it left.
proof fn a_part_sees_the_rest(carried: Seq<Vec<usize>>, named: int, more: int, unit: usize)
    requires 0 <= named <= carried.len(), 0 <= more,
    ensures carried_from(carried.subrange(named, carried.len() as int), more, unit) == carried_from(carried, named + more, unit),
{
    let rest = carried.subrange(named, carried.len() as int);
    if carried_from(rest, more, unit) {
        let at = choose|at: int| #![trigger rest[at]] more <= at < rest.len() && rest[at]@.contains(unit);
        assert(carried[named + at] == rest[at]);
    }
    if carried_from(carried, named + more, unit) {
        let at = choose|at: int| #![trigger carried[at]] named + more <= at < carried.len() && carried[at]@.contains(unit);
        assert(rest[at - named] == carried[at]);
    }
}

/// The parts of one row, each in a record that holds nothing else. After each of them every version that is left is still
/// found, and after the last one every version is named and no posting of the row is left.
pub fn the_parts_name_every_version(
    carried: &[Vec<usize>], units: usize, budget: u64, row: u64, each: u64,
) -> (out: (usize, Ghost<Seq<bool>>))
    requires each > 0, carried@.len() > 0, numbered(carried@, units),
    ensures
        out.0 == carried@.len(),
        out.1@.len() == units,
        forall|unit: usize| unit < units ==> !#[trigger] out.1@[unit as int],
{
    let mut named: usize = 0;
    let ghost mut posted = Seq::new(units as nat, |unit: int| true);
    while named < carried.len()
        invariant
            each > 0, carried@.len() > 0, numbered(carried@, units),
            named <= carried@.len(), posted.len() == units,
            found(carried@, named as int, posted),
            forall|unit: usize| unit < units && #[trigger] posted[unit as int]
                ==> named == 0 || carried_from(carried@, named as int, unit),
        decreases carried@.len() - named,
    {
        let rest = slice_subrange(carried, named, carried.len());
        proof {
            assert forall|at: int, unit: usize| 0 <= at < rest@.len() && #[trigger] rest@[at]@.contains(unit) implies unit < units by {
                assert(carried@[named + at]@.contains(unit));
            }
        }
        let room = match versions_that_fit(budget, 0, row, each, rest.len()) {
            Some(room) => room,
            None => { proof { assert(false); } return (named, Ghost(posted)); }
        };
        let left = units_left(rest, room, units);
        proof {
            let before = posted;
            posted = Seq::new(units as nat, |unit: int| before[unit] && left@[unit]);
            assert forall|unit: usize| unit < units implies #[trigger] left@[unit as int] == carried_from(carried@, named + room, unit) by {
                a_part_sees_the_rest(carried@, named as int, room as int, unit);
            }
            assert forall|at: int, unit: usize| named + room <= at < carried@.len() && #[trigger] carried@[at]@.contains(unit)
                implies posted[unit as int] by {
                assert(unit < units);
                assert(before[unit as int]);
                assert(carried_from(carried@, named + room, unit));
                assert(left@[unit as int]);
            }
            assert forall|unit: usize| unit < units && #[trigger] posted[unit as int]
                implies carried_from(carried@, named + room, unit) by {
                assert(left@[unit as int]);
            }
        }
        named += room;
    }
    (named, Ghost(posted))
}

}
