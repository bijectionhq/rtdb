use crate::part_room::{carried_from, numbered, units_left, versions_that_fit};
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// A digest is retired exactly when neither the loaded suffix nor a later version needs it.
fn retirement_checks_both_suffixes(
    carried: &[Vec<usize>], later: &[usize], named: usize, units: usize, unit: usize,
)
    requires
        named <= carried@.len(),
        numbered(carried@, units),
        forall|i: int| 0 <= i < later@.len() ==> #[trigger] later@[i] < units,
{
    let left = units_left(carried, later, named, units);
    let retired = crate::part_room::retire_numbered_posting(left.as_slice(), unit);
    assert(retired <==> (unit < units && !carried_from(carried@, named as int, unit) && !later@.contains(unit)));
}

/// Even a zero budget cannot truncate the history of a changed row.
fn changed_rows_keep_every_version(changed: bool, budget: u64, each: u64) -> (limit: usize)
    requires each > 0,
    ensures
        limit > 0,
        changed ==> limit == usize::MAX,
        !changed && budget < each ==> limit == 1,
{
    let probe = crate::part_room::history_probe(budget, each);
    proof {
        if !changed && budget < each {
            assert(budget / each == 0) by (nonlinear_arith) requires 0 <= budget < each;
        }
    }
    crate::part_room::history_limit(changed, probe)
}

/// Taking every loaded version still leaves a continuation if the reader reported a suffix.
fn a_part_finishes_only_the_entire_row(budget: u64, spent: u64, row: u64, each: u64, loaded: usize, beyond: usize)
    requires each > 0, loaded > 0,
{
    if let Some(named) = versions_that_fit(budget, spent, row, each, loaded) {
        let complete = crate::part_room::row_complete(named, loaded, beyond);
        assert(complete <==> named as int == loaded as int + beyond as int);
        assert(!complete && beyond == 0 ==> spent == 0);
    }
}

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

/// What a part holds of a row are its oldest versions, and of the others only their units. That tells the same of each unit
/// as all the versions would.
proof fn the_units_of_the_rest_stand_for_it(rest: Seq<Vec<usize>>, held: int, named: int, unit: usize)
    requires 0 <= named <= held <= rest.len(),
    ensures
        carried_from(rest, named, unit)
            == (carried_from(rest.subrange(0, held), named, unit) || carried_from(rest.subrange(held, rest.len() as int), 0, unit)),
{
    let (first, beyond) = (rest.subrange(0, held), rest.subrange(held, rest.len() as int));
    if carried_from(rest, named, unit) {
        let at = choose|at: int| #![trigger rest[at]] named <= at < rest.len() && rest[at]@.contains(unit);
        if at < held { assert(first[at] == rest[at]); } else { assert(beyond[at - held] == rest[at]); }
    }
    if carried_from(first, named, unit) {
        let at = choose|at: int| #![trigger first[at]] named <= at < first.len() && first[at]@.contains(unit);
        assert(rest[at] == first[at]);
    }
    if carried_from(beyond, 0, unit) {
        let at = choose|at: int| #![trigger beyond[at]] 0 <= at < beyond.len() && beyond[at]@.contains(unit);
        assert(rest[held + at] == beyond[at]);
    }
}

/// The units that some version of `carried` carries, as a read tells them of the versions that it does not hold.
fn units_of(carried: &[Vec<usize>]) -> (out: Vec<usize>)
    ensures forall|unit: usize| #[trigger] out@.contains(unit) == carried_from(carried@, 0, unit),
{
    let mut out: Vec<usize> = Vec::new();
    let mut at = carried.len();
    while at > 0
        invariant
            at <= carried@.len(),
            forall|unit: usize| #[trigger] out@.contains(unit) == carried_from(carried@, at as int, unit),
        decreases at,
    {
        at -= 1;
        let version = &carried[at];
        let mut next = 0usize;
        while next < version.len()
            invariant
                at < carried@.len(), version@ == carried@[at as int]@, next <= version@.len(),
                forall|unit: usize| #[trigger] out@.contains(unit)
                    == (carried_from(carried@, at + 1, unit) || version@.take(next as int).contains(unit)),
            decreases version@.len() - next,
        {
            let ghost before = out@;
            let unit = version[next];
            out.push(unit);
            proof {
                let seen = version@.take(next as int);
                let after = version@.take(next + 1);
                assert(after[next as int] == unit);
                assert(out@[before.len() as int] == unit);
                assert forall|other: usize| #[trigger] out@.contains(other)
                    == (carried_from(carried@, at + 1, other) || after.contains(other)) by {
                    if before.contains(other) {
                        let place = choose|place: int| 0 <= place < before.len() && before[place] == other;
                        assert(out@[place] == other);
                    }
                    if other != unit && out@.contains(other) {
                        let place = choose|place: int| 0 <= place < out@.len() && out@[place] == other;
                        assert(before[place] == other);
                    }
                    if seen.contains(other) {
                        let place = choose|place: int| 0 <= place < seen.len() && seen[place] == other;
                        assert(after[place] == other);
                    }
                    if other != unit && after.contains(other) {
                        let place = choose|place: int| 0 <= place < after.len() && after[place] == other;
                        assert(seen[place] == other);
                    }
                }
            }
            next += 1;
        }
        proof {
            assert(version@.take(version@.len() as int) =~= version@);
            assert forall|unit: usize| #[trigger] out@.contains(unit) == carried_from(carried@, at as int, unit) by {
                if carried_from(carried@, at as int, unit) {
                    let holder = choose|holder: int| #![trigger carried@[holder]]
                        at <= holder < carried@.len() && carried@[holder]@.contains(unit);
                    if holder > at { assert(carried_from(carried@, at + 1, unit)); }
                }
                if carried_from(carried@, at + 1, unit) {
                    let holder = choose|holder: int| #![trigger carried@[holder]]
                        at + 1 <= holder < carried@.len() && carried@[holder]@.contains(unit);
                    assert(at <= holder && carried@[holder]@.contains(unit));
                }
                if version@.contains(unit) { assert(carried@[at as int]@.contains(unit)); }
            }
        }
    }
    out
}

/// The parts of one row, each in a record that holds nothing else, where a part reads at most `most` of the versions that are
/// left and the units of the others. After each of them every version that is left is still found, and after the last one
/// every version is named and no posting of the row is left. So the parts end however long the history is.
pub fn the_parts_name_every_version(
    carried: &[Vec<usize>], units: usize, budget: u64, row: u64, each: u64, most: usize,
) -> (out: (usize, Ghost<Seq<bool>>))
    requires each > 0, most > 0, carried@.len() > 0, numbered(carried@, units),
    ensures
        out.0 == carried@.len(),
        out.1@.len() == units,
        forall|unit: usize| unit < units ==> !#[trigger] out.1@[unit as int],
{
    let mut named: usize = 0;
    let ghost mut posted = Seq::new(units as nat, |unit: int| true);
    while named < carried.len()
        invariant
            each > 0, most > 0, carried@.len() > 0, numbered(carried@, units),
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
        let holds = if most < rest.len() { most } else { rest.len() };
        let held = slice_subrange(rest, 0, holds);
        let beyond = slice_subrange(rest, holds, rest.len());
        let later = units_of(beyond);
        proof {
            assert forall|at: int, unit: usize| 0 <= at < held@.len() && #[trigger] held@[at]@.contains(unit) implies unit < units by {
                assert(rest@[at]@.contains(unit));
            }
            assert forall|at: int| 0 <= at < later@.len() implies #[trigger] later@[at] < units by {
                let unit = later@[at];
                assert(later@.contains(unit));
                let holder = choose|holder: int| #![trigger beyond@[holder]] 0 <= holder < beyond@.len() && beyond@[holder]@.contains(unit);
                assert(rest@[holds + holder]@.contains(unit));
            }
        }
        let room = match versions_that_fit(budget, 0, row, each, held.len()) {
            Some(room) => room,
            None => { proof { assert(false); } return (named, Ghost(posted)); }
        };
        let left = units_left(held, later.as_slice(), room, units);
        proof {
            let before = posted;
            posted = Seq::new(units as nat, |unit: int| before[unit] && left@[unit]);
            assert forall|unit: usize| unit < units implies #[trigger] left@[unit as int] == carried_from(carried@, named + room, unit) by {
                the_units_of_the_rest_stand_for_it(rest@, holds as int, room as int, unit);
                assert(later@.contains(unit) == carried_from(beyond@, 0, unit));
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
