// What a reader of a projected page relies on: the columns that it asked for, in the order in which it asked, and nothing of
// a field that it did not name.

use crate::{event_columns::column_named, event_projection_step::{is_asked_for, leaves_out, places_within, within}, projection_step::*};
use vstd::prelude::*;

verus! {

/// Projection uses the same names as schema admission. An id probe cannot retain a lookalike.
fn named_roots(name: &str, union: bool) {
    let column = column_named(name);
    let probe = root_step(true, column, union);
    let full = root_step(false, column, union);
    let event = event_step(column);
    proof {
        reveal_strlit("_iid");
        reveal_strlit("op");
    }
    assert(probe is Keep <==> name@ == "_iid"@);
    assert(full is Operations <==> name@ == "op"@ && union);
    assert(event is Operations <==> name@ == "op"@);
    assert(probe is Keep ==> event is Keep);
}

/// PROJECTION-STEP-1: the page holds each column that is read once, in the order of the file, and no other.
pub proof fn a_page_holds_what_is_read(steps: Seq<Step>, count: int)
    requires 0 <= count <= steps.len(), steps.len() <= usize::MAX,
    ensures
        forall|column: usize| kept_of(steps, count).contains(column) <==> column < count && !(#[trigger] steps[column as int] is Skip),
        forall|a: int, b: int| 0 <= a < b < kept_of(steps, count).len() ==> kept_of(steps, count)[a] < kept_of(steps, count)[b],
    decreases count,
{
    reveal(kept_of);
    if count > 0 {
        a_page_holds_what_is_read(steps, count - 1);
        let (before, last) = (kept_of(steps, count - 1), (count - 1) as usize);
        assert forall|at: int| 0 <= at < before.len() implies #[trigger] before[at] < last by {
            let c = before[at];
            assert(before.contains(c));
            let _ = steps[c as int];
        }
        if !(steps[count - 1] is Skip) {
            let now = before.push(last);
            assert(now[before.len() as int] == last);
            assert forall|column: usize| now.contains(column) <==> column < count && !(#[trigger] steps[column as int] is Skip) by {
                if before.contains(column) {
                    let at = choose|at: int| 0 <= at < before.len() && before[at] == column;
                    assert(now[at] == column);
                }
                if now.contains(column) && column != last {
                    let at = choose|at: int| 0 <= at < now.len() && now[at] == column;
                    assert(before[at] == column);
                }
            }
        }
    }
}

pub proof fn all_that_is_wanted_is_read(steps: Seq<Step>, wanted: Seq<usize>, count: int)
    requires 0 <= count <= wanted.len(), forall|at: int| 0 <= at < wanted.len() ==> !(steps[#[trigger] wanted[at] as int] is Skip),
    ensures read_of(steps, wanted, count) == wanted.take(count),
    decreases count,
{
    reveal(read_of);
    if count > 0 {
        all_that_is_wanted_is_read(steps, wanted, count - 1);
        assert(!(steps[wanted[count - 1] as int] is Skip));
        assert(wanted.take(count - 1).push(wanted[count - 1]) =~= wanted.take(count));
    } else {
        assert(wanted.take(0) =~= Seq::empty());
    }
}

/// PROJECTION-STEP-2: a reader that takes its places from the page finds the columns that it asked for, in that order.
fn a_reader_finds_its_columns(steps: &[Step], wanted: &[usize]) -> (out: Option<Vec<usize>>)
    requires
        forall|at: int| 0 <= at < wanted@.len() ==> #[trigger] wanted@[at] < steps@.len() && !(steps@[wanted@[at] as int] is Skip),
    ensures out matches Some(found) && found@ == wanted@,
{
    let page = kept(steps);
    let places = match asked(steps, wanted) { Some(places) => places, None => return None };
    proof {
        all_that_is_wanted_is_read(steps@, wanted@, wanted@.len() as int);
        assert(wanted@.take(wanted@.len() as int) =~= wanted@);
    }
    let mut found: Vec<usize> = Vec::new();
    let mut at = 0usize;
    while at < places.len()
        invariant
            at <= places@.len(), places@.len() == wanted@.len(), found@ == wanted@.take(at as int),
            forall|at: int| 0 <= at < places@.len() ==> #[trigger] places@[at] < page@.len() && page@[places@[at] as int] == wanted@[at],
        decreases places@.len() - at,
    {
        found.push(page[places[at]]);
        at += 1;
        proof { assert(found@ =~= wanted@.take(at as int)); }
    }
    proof { assert(found@ =~= wanted@); }
    Some(found)
}

/// How a column is read that lies at the end of `path` below one with the step `from`.
#[verifier::opaque]
pub open spec fn reached(from: Step, path: Seq<(bool, bool)>) -> Step
    decreases path.len(),
{
    if path.len() == 0 { from } else { reached(below(from, path[0].0, path[0].1), path.skip(1)) }
}

/// PROJECTION-STEP-3: nothing below a column that is not read is read, and all below a whole one is.
pub proof fn nothing_comes_back(from: Step, path: Seq<(bool, bool)>)
    requires from is Skip || from is Keep,
    ensures reached(from, path) == from,
    decreases path.len(),
{
    reveal(reached);
    if path.len() > 0 { nothing_comes_back(below(from, path[0].0, path[0].1), path.skip(1)); }
}

/// PROJECTION-STEP-4: a field of a put is read, with all that lies below it, exactly where it was named.
pub proof fn a_field_of_a_put_is_read_where_it_is_named(named: bool, path: Seq<(bool, bool)>)
    ensures reached(below(below(Step::Operations, true, false), false, named), path) == if named { Step::Keep } else { Step::Skip },
{
    nothing_comes_back(below(below(Step::Operations, true, false), false, named), path);
}

/// A put's identity and the exact names requested by the event reader keep their entire subtree.
fn event_subtree(name: &str, columns: &[String], path: Ghost<Seq<(bool, bool)>>) {
    let choice = event_field(name, columns);
    proof {
        nothing_comes_back(choice, path@);
        assert(reached(choice, path@) == if name@ == "_id"@ ||
            (exists|i: int| 0 <= i < columns@.len() && (#[trigger] columns@[i])@ == name@)
            { Step::Keep } else { Step::Skip });
    }
}

/// A missing position list is safe exactly when every root field survived.
proof fn full_width(steps: Seq<Step>, count: int)
    requires 0 <= count <= steps.len(), steps.len() <= usize::MAX,
    ensures
        kept_of(steps, count).len() <= count,
        kept_of(steps, count).len() == count <==> (forall|i: int| 0 <= i < count ==> !(#[trigger] steps[i] is Skip)),
    decreases count,
{
    reveal(kept_of);
    if count > 0 {
        full_width(steps, count - 1);
        assert forall|i: int| 0 <= i < count && kept_of(steps, count).len() == count
            implies !(#[trigger] steps[i] is Skip) by {
            if i == count - 1 { assert(!(steps[count - 1] is Skip)); }
        }
        if kept_of(steps, count).len() < count {
            if !(steps[count - 1] is Skip) {
                assert(kept_of(steps, count - 1).len() < count - 1);
                let i = choose|i: int| 0 <= i < count - 1 && (#[trigger] steps[i] is Skip);
                assert(0 <= i < count && steps[i] is Skip);
            }
        }
    }
}

fn root_positions(steps: &[Step]) {
    let page = kept(steps);
    let indices = source_positions(&page, steps.len());
    proof {
        full_width(steps@, steps@.len() as int);
        assert(indices is None <==> (forall|i: int| 0 <= i < steps@.len() ==> !(#[trigger] steps@[i] is Skip)));
        assert(indices matches Some(found) ==> found@ == kept_of(steps@, steps@.len() as int));
    }
}

/// Measuring the two retained schemas detects exactly the same omissions as inspecting their steps.
fn narrower_event(roots: &[Step], put: &[Step]) {
    let fields = kept(roots);
    let children = kept(put);
    let nested = leaves_out(put.len(), children.len());
    let project = is_asked_for(roots.len(), fields.len(), nested);
    proof {
        full_width(roots@, roots@.len() as int);
        full_width(put@, put@.len() as int);
        assert(!project <==>
            (forall|i: int| 0 <= i < roots@.len() ==> !(#[trigger] roots@[i] is Skip)) &&
            (forall|i: int| 0 <= i < put@.len() ==> !(#[trigger] put@[i] is Skip)));
    }
}

/// The places used by the output schema also select a complete page from the full decoder.
fn decoded_event<T: Clone>(steps: &[Step], wanted: &[usize], columns: &[T])
    requires columns@.len() == kept_of(steps@, steps@.len() as int).len(),
{
    let _ = columns.len();
    if let Some(positions) = asked(steps, wanted) {
        assert(within(positions@, columns@.len() as usize));
        let output = places_within(&positions, columns);
        assert(output is Some);
        if let Some(page) = output {
            proof {
                let read = read_of(steps@, wanted@, wanted@.len() as int);
                let source = kept_of(steps@, steps@.len() as int);
                assert(page@.len() == read.len());
                assert forall|i: int| 0 <= i < read.len() implies
                    source[#[trigger] positions@[i] as int] == read[i]
                    && cloned(columns@[positions@[i] as int], page@[i]) by {}
            }
        }
    }
}

}
