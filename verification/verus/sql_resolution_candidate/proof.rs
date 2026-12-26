#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/judge/bounded_add.rs"]
mod bounded_add;
#[path = "../../../rust/crates/typed/src/judge/conditional.rs"]
mod conditional;
use vstd::prelude::*;

verus! {
fn failed_adds_keep_reading(first: conditional::CellAdd, second: conditional::CellAdd) {
    let mut adds = conditional::Adds::new();
    let initial = adds.judge(first);
    let later = adds.judge(second);
    let holds = adds.hold();
    let observed = adds.cells();
    assert(observed@.len() == 2 && observed@[0] == first && observed@[1] == second);
    assert(initial is None ==> later is None && !holds);
    assert(holds == (later is Some));
}

fn created_cells_cannot_disagree_on_units() {
    let conflict = conditional::base(false, Some(false));
    let reused = conditional::base(true, Some(false));
    assert(conflict is None && reused == Some(conditional::Base::Written));
}

fn bounded_add_projects(current: i64, delta: i64, minimum: i64, maximum: i64) -> (result: Option<i64>)
    ensures result.is_some() == bounded_add::counter_sum_is_bounded(current, delta, minimum, maximum),
{
    bounded_add::checked(current, delta, minimum, maximum)
}

// The field always emits the checked value. The counter can omit only an unchanged carrier.
fn selected_puts(current: i64, delta: i64, minimum: i64, maximum: i64, carrier_changed: bool, bound: bool)
    -> (out: Option<(i64, bool)>)
    ensures
        match out {
            Some((next, put)) => bounded_add::counter_sum_is_bounded(current, delta, minimum, maximum)
                && next as int == current as int + delta as int
                && put == (delta != 0 || carrier_changed || bound),
            None => !bounded_add::counter_sum_is_bounded(current, delta, minimum, maximum),
        },
{
    match bounded_add::checked(current, delta, minimum, maximum) {
        Some(next) => Some((next, bounded_add::counter_put(current, next, carrier_changed, bound))),
        None => None,
    }
}

// A clamping add moves the counter toward the request and never further than the request.
fn a_clamped_add_moves_toward_the_request(current: i64, requested: i64, minimum: i64, maximum: i64) {
    let (_, delta) = bounded_add::clamped(current, requested, minimum, maximum);
    if requested > 0 {
        assert(0 <= delta && delta <= requested);
    } else {
        assert(requested <= delta && delta <= 0);
    }
}

// A counter within its bounds stays within them.
fn a_clamped_add_never_leaves_its_bounds(current: i64, requested: i64, minimum: i64, maximum: i64)
    requires minimum <= current <= maximum,
{
    let (next, _) = bounded_add::clamped(current, requested, minimum, maximum);
    assert(minimum <= next && next <= maximum);
}

// A clamping add drops part of the request only at the bound it moves toward.
fn a_clamped_add_stops_only_at_a_bound(current: i64, requested: i64, minimum: i64, maximum: i64)
    requires minimum <= current <= maximum,
{
    let (next, delta) = bounded_add::clamped(current, requested, minimum, maximum);
    if delta != requested {
        if requested > 0 {
            assert(next == maximum);
        } else {
            assert(next == minimum);
        }
    }
}

// Where the refusing add would accept the request, the clamping add applies all of it.
fn a_fitting_add_is_not_clamped(current: i64, requested: i64, minimum: i64, maximum: i64)
    requires bounded_add::counter_sum_is_bounded(current, requested, minimum, maximum),
{
    let (next, delta) = bounded_add::clamped(current, requested, minimum, maximum);
    assert(delta == requested);
    assert(next as int == current as int + requested as int);
}

// A replay accepts what a clamping add states of itself, whatever the counter held.
fn a_clamped_add_replays(current: i64, requested: i64, minimum: i64, maximum: i64) {
    let (_, delta) = bounded_add::clamped(current, requested, minimum, maximum);
    let accepted = bounded_add::may_apply(false, requested, delta);
    assert(bounded_add::clamped_delta(current, requested, minimum, maximum) == delta as int);
    assert(accepted);
}

// A replay accepts the counter that a refusing add leaves.
fn a_checked_add_replays(current: i64, delta: i64, minimum: i64, maximum: i64) {
    if let Some(next) = bounded_add::checked(current, delta, minimum, maximum) {
        let stated = bounded_add::may_apply(true, delta, delta);
        let accepted = bounded_add::may_reach(delta, next, minimum, maximum);
        assert(bounded_add::counter_sum_is_bounded(current, delta, minimum, maximum));
        assert(stated && accepted);
    }
}

/// What a commit asks of one counter. An erase takes the version that stands. `carrier` says that an add also changes the
/// expiry of the row or carries a binding.
pub struct Step {
    pub position: u64,
    pub delta: i64,
    pub minimum: i64,
    pub maximum: i64,
    pub clamps: bool,
    pub carrier: bool,
    pub erases: bool,
}

/// The step at `from` wrote the version that still stands after the first `met` ones: its position is the stamp, and the
/// counter has had one value from it on.
pub open spec fn stands_since(steps: Seq<Step>, values: Seq<Option<i64>>, met: int, from: int, stamp: u64) -> bool {
    &&& 0 <= from && from < met
    &&& steps[from].position == stamp && !steps[from].erases
    &&& forall|j: int| from <= j < met ==> #[trigger] values[j] == values[met - 1]
}

// The stamp of a counter is the position of the last commit that wrote it, and no commit after that one changed its value,
// which is the sum of its adds since it was absent.
// So a state that shows a stamp at or above a commit has what the commit added. An add that changes nothing writes nothing and
// leaves the stamp. An erased counter has neither a value nor a stamp, and the next add starts from zero with its own.
//
// Read in the source: that a put carries the basis of its commit (`Candidate::write`, a shell rule), and that an absent, an
// erased and an expired counter all read as zero (`counter_value`).
fn the_stamp_is_the_last_commit_that_moved_the_counter(steps: &[Step]) -> (out: (Vec<Option<i64>>, Option<u64>))
    ensures
        out.0@.len() == steps@.len(),
        out.1 matches Some(stamp) ==> exists|from: int| #[trigger] stands_since(steps@, out.0@, steps@.len() as int, from, stamp),
        steps@.len() > 0 ==> (out.0@[steps@.len() - 1] is Some) == (out.1 is Some),
{
    let mut values: Vec<Option<i64>> = Vec::new();
    let mut standing: Option<(i64, u64)> = None;
    let ghost mut since: int = 0;
    let mut index: usize = 0;
    while index < steps.len()
        invariant
            index <= steps@.len(), values@.len() == index,
            standing matches Some(held) ==> stands_since(steps@, values@, index as int, since, held.1)
                && values@[index - 1] == Some(held.0),
            standing is None && index > 0 ==> values@[index - 1] is None,
        decreases steps@.len() - index,
    {
        let step = &steps[index];
        let ghost before = values@;
        let ghost held = standing;
        // What the commit leaves the counter at, by the sum of its add and not by what was written.
        let mut value: Option<i64> = match standing { Some(held) => Some(held.0), None => None };
        if step.erases {
            standing = None;
            value = None;
        } else {
            let (current, new) = match standing { Some(held) => (held.0, false), None => (0, true) };
            let sum = if step.clamps {
                Some(bounded_add::clamped(current, step.delta, step.minimum, step.maximum).0)
            } else {
                bounded_add::checked(current, step.delta, step.minimum, step.maximum)
            };
            // A refused add is no commit.
            if let Some(next) = sum {
                value = Some(next);
                if bounded_add::counter_put(current, next, new || step.carrier, false) {
                    standing = Some((next, step.position));
                    proof { since = index as int; }
                }
            }
        }
        values.push(value);
        proof {
            assert forall|j: int| 0 <= j < index implies #[trigger] values@[j] == before[j] by {}
            if let Some(now) = standing {
                assert(values@[index as int] == Some(now.0));
                if since < index {
                    assert(held == standing);
                    assert forall|j: int| since <= j < index + 1 implies #[trigger] values@[j] == values@[index as int] by {
                        if j < index { assert(before[j] == before[index - 1]); }
                    }
                }
            }
        }
        index += 1;
    }
    let stamp = match standing { Some(held) => Some(held.1), None => None };
    proof {
        if let Some(held) = standing {
            assert(index == steps@.len());
            assert(stands_since(steps@, values@, steps@.len() as int, since, held.1));
            assert(stamp == Some(held.1));
        }
    }
    let out = (values, stamp);
    proof { if standing is Some { assert(out.0@ == values@ && out.1->0 == (standing->0).1); } }
    out
}

}

fn main() {}
