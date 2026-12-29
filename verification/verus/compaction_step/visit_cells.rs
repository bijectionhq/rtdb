//! The cells that a merge judges a version by tell when each instant of it ended.
//!
//! `versions` are the events of one entity in merge order, newest first: valid from, valid until, whether it is an erase,
//! and commit position. `times` are their system times. The walk below calls the production decisions of
//! `rtdb_fold_core::temporal` in the order in which `Resolver::visit` does without bounds and without a basis, and holds the
//! first event back until a second one comes, as it does.
//!
//! Read in the source: that `visit` makes these calls, that a larger ceiling is a copy of the one it replaces, and that
//! `MergeStep::visit` judges a version by the walk `each_range`, as `shown` does here.

use crate::ceiling_step::{cell_window, covers, meets, normal, overwrite_normalized, point_cell, valid_ceiling};
use crate::each_step::led;
use crate::event_step::applies;
use crate::fate_step::all_closed;
use crate::laws::{a_merged_row_goes_only_where_no_read_finds_it, a_rewrite_keeps_every_row, behind, cell_tells, cells_tell_ahead,
    closed_by, keeps_shown, kept_by};
use crate::account::Tally;
use crate::page_statement::defined_by;
use crate::range_walk::{each_part, each_range, is_part};
use crate::row_fate::Fate;
use crate::Timestamp;
use vstd::prelude::*;

verus! {

/// Each event has a valid time that does not end before it starts.
pub open spec fn well_formed(versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>) -> bool {
    &&& times.len() == versions.len()
    &&& forall|i: int| 0 <= i < versions.len() ==> (#[trigger] versions[i]).0 <= versions[i].1
}

/// When the first `met` events ended the instant for an older one: the time of the oldest of them that covers it, or the last
/// timestamp where none does.
#[verifier::opaque]
pub open spec fn ended_at(versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, met: int, at: int) -> i64
    decreases met,
{
    if met <= 0 {
        i64::MAX
    } else if versions[met - 1].0 <= at && at < versions[met - 1].1 {
        times[met - 1]
    } else {
        ended_at(versions, times, met - 1, at)
    }
}

/// An instant ended at the time of one of the events met.
proof fn an_end_is_the_time_of_a_newer_event(versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, met: int, at: int)
    requires 0 <= met <= versions.len(), ended_at(versions, times, met, at) < i64::MAX,
    ensures closed_by(versions, times, met, at, ended_at(versions, times, met, at)),
    decreases met,
{
    reveal(ended_at);
    let end = ended_at(versions, times, met, at);
    if met > 0 {
        if versions[met - 1].0 <= at && at < versions[met - 1].1 {
            assert(defined_by(versions[met - 1], at) && times[met - 1] == end);
        } else {
            an_end_is_the_time_of_a_newer_event(versions, times, met - 1, at);
            let newer = choose|newer: int| 0 <= newer && newer < met - 1 && defined_by(#[trigger] versions[newer], at)
                && times[newer] == end;
            assert(defined_by(versions[newer], at) && times[newer] == end);
        }
    }
}

/// The ceiling holds, for every instant, when the first `met` events ended it.
pub open spec fn holds(
    bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>, versions: Seq<(i64, i64, bool, u64)>, times: Seq<i64>, met: int,
) -> bool {
    &&& valid_ceiling(bounds, ceilings)
    &&& normal(bounds, ceilings)
    &&& forall|cell: int, at: i64| #[trigger] covers(bounds, cell, at)
            ==> ceilings[cell].0 == ended_at(versions, times, met, at as int)
}

/// The ceiling before any event.
fn opened(Ghost(versions): Ghost<Seq<(i64, i64, bool, u64)>>, Ghost(times): Ghost<Seq<i64>>) -> (out: (Vec<Timestamp>, Vec<Timestamp>))
    ensures holds(out.0@, out.1@, versions, times, 0),
{
    let bounds = vec![Timestamp(i64::MIN), Timestamp(i64::MAX)];
    let ceilings = vec![Timestamp(i64::MAX)];
    proof {
        assert(bounds@[0] == Timestamp(i64::MIN) && bounds@[1] == Timestamp(i64::MAX));
        assert(ceilings@[0] == Timestamp(i64::MAX));
        assert forall|i: int, j: int| 0 <= i < j < bounds@.len()
            implies #[trigger] bounds@[i].0 < #[trigger] bounds@[j].0 by { assert(i == 0 && j == 1); }
        assert forall|cell: int, at: i64| #[trigger] covers(bounds@, cell, at)
            implies ceilings@[cell].0 == ended_at(versions, times, 0, at as int) by {
            reveal(ended_at);
            assert(cell == 0);
        }
    }
    (bounds, ceilings)
}

/// The ceiling once the event at `met` is taken into it.
fn taken(
    bounds: Vec<Timestamp>, ceilings: Vec<Timestamp>, version: (i64, i64, bool, u64), time: i64,
    Ghost(versions): Ghost<Seq<(i64, i64, bool, u64)>>, Ghost(times): Ghost<Seq<i64>>, Ghost(met): Ghost<int>,
) -> (out: (Vec<Timestamp>, Vec<Timestamp>))
    requires
        well_formed(versions, times), 0 <= met < versions.len(), versions[met] == version, times[met] == time,
        holds(bounds@, ceilings@, versions, times, met),
    ensures holds(out.0@, out.1@, versions, times, met + 1),
{
    let ghost held = bounds@;
    let ghost held_ends = ceilings@;
    let mut bounds = bounds;
    let mut ceilings = ceilings;
    overwrite_normalized(&mut bounds, &mut ceilings, Timestamp(version.0), Timestamp(version.1), Timestamp(time));
    proof {
        assert forall|cell: int, at: i64| #[trigger] covers(bounds@, cell, at)
            implies ceilings@[cell].0 == ended_at(versions, times, met + 1, at as int) by {
            reveal(ended_at);
            if version.0 <= at && at < version.1 {
                assert(ceilings@[cell] == Timestamp(time));
            } else {
                assert(bounds@[cell + 1].0 <= bounds@[bounds@.len() - 1].0);
                let before = point_cell(held, at, 0, held.len() - 1);
                assert(covers(held, before, at));
                assert(held_ends[before] == ceilings@[cell]);
            }
        }
    }
    (bounds, ceilings)
}

/// A part as the merge laws take it.
pub open spec fn plain(part: (Timestamp, Timestamp, Timestamp)) -> (i64, i64, i64) { (part.0.0, part.1.0, part.2.0) }

/// A step that adds each part to a list ends with all of them, in their order.
proof fn a_list_has_each_part<F: Fn(Vec<(i64, i64, i64)>, (Timestamp, Timestamp, Timestamp)) -> Result<Vec<(i64, i64, i64)>, ()>>(
    step: F, start: Vec<(i64, i64, i64)>, end: Vec<(i64, i64, i64)>, parts: Seq<(Timestamp, Timestamp, Timestamp)>,
)
    requires
        led(step, start, end, parts),
        forall|seen: Vec<(i64, i64, i64)>, part: (Timestamp, Timestamp, Timestamp), next: Vec<(i64, i64, i64)>|
            #[trigger] call_ensures(step, (seen, part), Ok::<Vec<(i64, i64, i64)>, ()>(next)) ==> next@ == seen@.push(plain(part)),
    ensures end@ == start@ + Seq::new(parts.len(), |k: int| plain(parts[k])),
    decreases parts.len(),
{
    reveal_with_fuel(led, 1);
    if parts.len() == 0 {
        assert(end@ =~= start@ + Seq::new(parts.len(), |k: int| plain(parts[k])));
    } else {
        let ahead = parts.drop_last();
        let mid = choose|mid: Vec<(i64, i64, i64)>| led(step, start, mid, ahead)
            && #[trigger] call_ensures(step, (mid, parts.last()), Ok::<Vec<(i64, i64, i64)>, ()>(end));
        a_list_has_each_part(step, start, mid, ahead);
        assert(end@ =~= start@ + Seq::new(parts.len(), |k: int| plain(parts[k])));
    }
}

/// The ranges a visitor is handed for an event over `[lower, upper)`: each of its instants is in one, with the time that the
/// events before it ended the instant at. They come from the walk by which a merge judges a version.
fn shown(
    bounds: &Vec<Timestamp>, ceilings: &Vec<Timestamp>, lower: i64, upper: i64,
    Ghost(versions): Ghost<Seq<(i64, i64, bool, u64)>>, Ghost(times): Ghost<Seq<i64>>, Ghost(met): Ghost<int>,
) -> (out: Vec<(i64, i64, i64)>)
    requires holds(bounds@, ceilings@, versions, times, met), lower <= upper,
    ensures forall|at: int| lower <= at && at < upper ==> #[trigger] tells_at(out@, at, ended_at(versions, times, met, at)),
{
    let query = (Timestamp(lower), Timestamp(upper));
    let cells = cell_window(bounds.as_slice(), ceilings.as_slice(), query.0, query.1);
    let ghost (first, last) = (cells.0 as int, cells.1 as int);
    proof {
        assert forall|k: int| first <= k <= last implies (#[trigger] bounds@[k]).0 <= bounds@[k + 1].0
            && bounds@[k].0 <= upper && lower <= bounds@[k + 1].0 by {
            if lower < upper { assert(meets(bounds@, k, query.0, query.1)); }
        }
    }
    let told = |seen: Vec<(i64, i64, i64)>, part: (Timestamp, Timestamp, Timestamp)| -> (next: Result<Vec<(i64, i64, i64)>, ()>)
        ensures next is Ok && next->Ok_0@ == seen@.push(plain(part)),
    {
        let mut seen = seen;
        seen.push((part.0.0, part.1.0, part.2.0));
        Ok(seen)
    };
    let ghost step = told;
    let nothing: Vec<(i64, i64, i64)> = Vec::new();
    let ghost start = nothing;
    let out = match each_range(bounds.as_slice(), ceilings.as_slice(), cells, query, nothing, told) {
        Ok(out) => out,
        Err(_) => { assert(false); Vec::new() }
    };
    proof {
        let parts = choose|parts: Seq<(Timestamp, Timestamp, Timestamp)>| #[trigger] led(step, start, out, parts)
            && each_part(parts, bounds@, ceilings@, cells, query);
        a_list_has_each_part(step, start, out, parts);
        assert forall|at: int| lower <= at && at < upper
            implies #[trigger] tells_at(out@, at, ended_at(versions, times, met, at)) by {
            let point = at as i64;
            let found = point_cell(bounds@, point, 0, bounds@.len() - 1);
            assert(covers(bounds@, found, point));
            assert(meets(bounds@, found, query.0, query.1));
            assert(first <= found <= last);
            assert(is_part(parts[found - first], bounds@, ceilings@, first + (found - first), query));
            assert(out@[found - first] == plain(parts[found - first]));
        }
    }
    out
}

/// One cell of `cells` covers the instant and ends at `end`.
pub open spec fn tells_at(cells: Seq<(i64, i64, i64)>, at: int, end: i64) -> bool {
    exists|c: int| 0 <= c && c < cells.len() && (#[trigger] cells[c]).0 <= at && at < cells[c].1 && cells[c].2 == end
}

/// The cells of the event at `index`, or none where the visit said nothing of it.
pub open spec fn cells_at(visits: Seq<Option<Vec<(i64, i64, i64)>>>, index: int) -> Seq<(i64, i64, i64)> {
    match visits[index] {
        Some(cells) => cells@,
        None => Seq::empty(),
    }
}

/// [`cells_at`] as the merge laws take it.
pub open spec fn cells_of(visits: Seq<Option<Vec<(i64, i64, i64)>>>) -> spec_fn(int) -> Seq<(i64, i64, i64)> {
    |index: int| cells_at(visits, index)
}

/// The law of a visit. It says nothing of an event exactly where an erase stands before it. For every other one its cells
/// cover each instant of the event, and a cell that ended did so at the time of a newer event that defines the instant.
pub fn a_visit_tells_what_the_newer_events_ended(versions: &[(i64, i64, bool, u64)], times: &[i64])
    -> (out: Vec<Option<Vec<(i64, i64, i64)>>>)
    requires well_formed(versions@, times@),
    ensures
        out@.len() == versions@.len(),
        forall|i: int| 0 <= i < versions@.len() ==> ((#[trigger] out@[i]) is None) == behind(versions@, i),
        cells_tell_ahead(versions@, times@, cells_of(out@)),
{
    let mut out: Vec<Option<Vec<(i64, i64, i64)>>> = Vec::new();
    let (mut bounds, mut ceilings) = opened(Ghost(versions@), Ghost(times@));
    let mut pending: bool = false;
    let mut erased = false;
    let mut index: usize = 0;
    while index < versions.len()
        invariant
            well_formed(versions@, times@), index <= versions@.len(), out@.len() == index,
            erased == behind(versions@, index as int),
            pending && !erased ==> index == 1,
            !erased ==> holds(bounds@, ceilings@, versions@, times@, if pending { 0 } else { index as int }),
            forall|i: int| 0 <= i < index ==> ((#[trigger] out@[i]) is None) == behind(versions@, i),
            forall|i: int, at: int| 0 <= i && i < index && !versions@[i].2 && !behind(versions@, i)
                && #[trigger] defined_by(versions@[i], at) ==> cell_tells(versions@, times@, cells_at(out@, i), i, at),
        decreases versions@.len() - index,
    {
        let version = versions[index];
        let ghost earlier = out@;
        if applies(erased, version.2, times[index], None) {
            if pending {
                let next = taken(bounds, ceilings, versions[0], times[0], Ghost(versions@), Ghost(times@), Ghost(0int));
                bounds = next.0;
                ceilings = next.1;
                pending = false;
            }
            let cells = shown(&bounds, &ceilings, version.0, version.1, Ghost(versions@), Ghost(times@), Ghost(index as int));
            proof {
                assert forall|at: int| !version.2 && #[trigger] defined_by(version, at)
                    implies cell_tells(versions@, times@, cells@, index as int, at) by {
                    let end = ended_at(versions@, times@, index as int, at);
                    assert(tells_at(cells@, at, end));
                    let c = choose|c: int| 0 <= c && c < cells@.len() && (#[trigger] cells@[c]).0 <= at && at < cells@[c].1
                        && cells@[c].2 == end;
                    if end < i64::MAX { an_end_is_the_time_of_a_newer_event(versions@, times@, index as int, at); }
                    assert(cells@[c].0 <= at && at < cells@[c].1);
                }
            }
            if index == 0 {
                pending = version.0 < version.1;
                proof {
                    if !pending {
                        assert forall|cell: int, at: i64| #[trigger] covers(bounds@, cell, at)
                            implies ceilings@[cell].0 == ended_at(versions@, times@, 1, at as int) by {
                            reveal(ended_at);
                            assert(ended_at(versions@, times@, 1, at as int) == ended_at(versions@, times@, 0, at as int));
                        }
                    }
                }
            } else {
                let next = taken(bounds, ceilings, version, times[index], Ghost(versions@), Ghost(times@), Ghost(index as int));
                bounds = next.0;
                ceilings = next.1;
            }
            out.push(Some(cells));
            erased = version.2;
            proof { assert(cells_at(out@, index as int) == cells@); }
        } else {
            out.push(None);
        }
        proof {
            assert forall|i: int| 0 <= i < index implies #[trigger] out@[i] == earlier[i] by {}
            assert forall|i: int| 0 <= i < index implies #[trigger] cells_at(out@, i) == cells_at(earlier, i) by {
                assert(out@[i] == earlier[i]);
            }
            an_erase_is_met_or_it_was_before(versions@, index as int);
        }
        index += 1;
    }
    proof {
        let cells = cells_of(out@);
        assert forall|i: int, at: int| 0 <= i && i < versions@.len() && !versions@[i].2 && !behind(versions@, i)
            && #[trigger] defined_by(versions@[i], at) implies cell_tells(versions@, times@, cells(i), i, at) by {
            assert(cells(i) == cells_at(out@, i));
        }
    }
    out
}

proof fn an_erase_is_met_or_it_was_before(versions: Seq<(i64, i64, bool, u64)>, index: int)
    requires 0 <= index < versions.len(),
    ensures behind(versions, index + 1) == (behind(versions, index) || versions[index].2),
{
    if behind(versions, index + 1) {
        let newer = choose|newer: int| 0 <= newer && newer < index + 1 && (#[trigger] versions[newer]).2;
        if newer != index { assert(versions[newer].2 && newer < index); }
    }
    if behind(versions, index) {
        let newer = choose|newer: int| 0 <= newer && newer < index && (#[trigger] versions[newer]).2;
        assert(versions[newer].2 && newer < index + 1);
    }
}

/// The fate of each version, as the merge laws take it.
pub(crate) open spec fn fates_of(fates: Seq<Fate>) -> spec_fn(int) -> Fate { |index: int| fates[index] }

/// The visit and the fate together: a merge of the versions of one entity keeps the newest one of every instant at every cut
/// a read may still ask for, and every erase that no newer one covers. No premise on the cells is left.
///
/// `cut` admits each version from before the first readable time. `shares` says which versions have the time of an erase, and
/// `placed` which ones have a position.
fn a_merge_keeps_what_a_read_can_show(
    versions: &[(i64, i64, bool, u64)], times: &[i64], last_prunable: Option<i64>, shares: &[bool], placed: bool,
    Ghost(cut): Ghost<u64>, Ghost(from): Ghost<int>, Ghost(to): Ghost<int>,
) -> (fates: Vec<Fate>)
    requires
        well_formed(versions@, times@), shares@.len() == versions@.len(),
        last_prunable is Some ==> forall|i: int| 0 <= i < versions@.len() && #[trigger] times@[i] <= last_prunable->0
            ==> versions@[i].3 <= cut,
    ensures
        fates@.len() == versions@.len(),
        keeps_shown(versions@, cut, kept_by(fates_of(fates@)), from, to),
        forall|i: int| 0 <= i < versions@.len() && (#[trigger] versions@[i]).2 && !behind(versions@, i) ==> fates@[i] is Kept,
{
    let visits = a_visit_tells_what_the_newer_events_ended(versions, times);
    let nothing: Vec<(i64, i64, i64)> = Vec::new();
    let mut fates: Vec<Fate> = Vec::new();
    let mut index: usize = 0;
    while index < versions.len()
        invariant
            index <= versions@.len(), visits@.len() == versions@.len(), times@.len() == versions@.len(),
            shares@.len() == versions@.len(), fates@.len() == index, nothing@.len() == 0,
            forall|i: int| 0 <= i < versions@.len() ==> ((#[trigger] visits@[i]) is None) == behind(versions@, i),
            forall|i: int| 0 <= i < index ==> !((#[trigger] fates@[i]) is Stays) && (fates@[i] is Left
                ==> behind(versions@, i) || (!versions@[i].2 && all_closed(cells_at(visits@, i), last_prunable))),
        decreases versions@.len() - index,
    {
        let tally = Tally::default();
        let own = if placed { Some(times[index]) } else { None };
        let fate = match &visits[index] {
            Some(cells) => a_merged_row_goes_only_where_no_read_finds_it(
                cells.as_slice(), last_prunable, false, versions[index].2, shares[index], own, tally),
            None => a_merged_row_goes_only_where_no_read_finds_it(
                nothing.as_slice(), last_prunable, true, versions[index].2, shares[index], own, tally),
        };
        proof { assert((visits@[index as int] is None) == behind(versions@, index as int)); }
        fates.push(fate);
        index += 1;
    }
    proof {
        let of = fates_of(fates@);
        let cells = cells_of(visits@);
        assert forall|i: int| 0 <= i < versions@.len() implies !(#[trigger] of(i) is Stays)
            && (of(i) is Left ==> behind(versions@, i) || (!versions@[i].2 && all_closed(cells(i), last_prunable))) by {
            assert(of(i) == fates@[i] && cells(i) == cells_at(visits@, i));
        }
        a_rewrite_keeps_every_row(versions@, times@, cells, of, last_prunable, cut, from, to);
        assert forall|i: int| 0 <= i < versions@.len() && (#[trigger] versions@[i]).2 && !behind(versions@, i)
            implies fates@[i] is Kept by { assert(of(i) is Kept); }
    }
    fates
}

}
