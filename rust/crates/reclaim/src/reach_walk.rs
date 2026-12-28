//! The walk over the databases that may still read an object.
//!
//! [`walk`] visits a member, takes everyone whom the visit names, and ends with the first member that keeps the object. An object that
//! nobody keeps is deleted, so its contract says when that answer may be given: the visited members include the start and everyone whom
//! a visit to one of them named ([`closed_over`]). It never ends early without a word.
//!
//! What a visit reads, and whom it names, is [`crate::reach::reach`]'s. Members have integer ids here, as in [`crate::kernel_step`].
//!
//! Verus area `reclaim_kernel_step`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::kernel_step::reach_step;
#[cfg(verus_keep_ghost)]
use crate::kernel_step::{pushed_ids, queued, reach_stepped};

/// What a visit to a member finds.
pub enum Met<R> {
    /// The member keeps the object.
    Reader(R),
    /// It does not. The walk has to ask these.
    Onward(Vec<u64>),
}

#[cfg(verus_keep_ghost)]
verus! {

/// A visit to `id` named `on`, and said that the member does not keep the object.
pub open spec fn went_on<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(visit: V, id: u64, on: Seq<u64>) -> bool {
    exists|state: S, seen: &[u64], next: S, named: Vec<u64>|
        #[trigger] call_ensures(visit, (state, id, seen), Ok::<(S, Met<R>), E>((next, Met::Onward(named)))) && named@ == on
}

/// Each id is in one of the three lists.
pub open spec fn each_in(on: Seq<u64>, visited: Seq<u64>, waiting: Seq<u64>, owed: Seq<u64>) -> bool {
    forall|k: int| 0 <= k < on.len() ==> visited.contains(#[trigger] on[k]) || waiting.contains(on[k]) || owed.contains(on[k])
}

/// The member does not keep the object, and nobody whom the visit named was lost.
pub open spec fn passed<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(
    visit: V, id: u64, visited: Seq<u64>, waiting: Seq<u64>, owed: Seq<u64>,
) -> bool {
    exists|on: Seq<u64>| #[trigger] went_on(visit, id, on) && each_in(on, visited, waiting, owed)
}

/// None of `ids` keeps the object, and whoever a visit to one of them named is one of them.
pub open spec fn closed_over<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(visit: V, ids: Seq<u64>) -> bool {
    forall|id: u64| #[trigger] ids.contains(id) ==> passed(visit, id, ids, ids, ids)
}

pub open spec fn points<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(visit: V, from: u64, to: u64) -> bool {
    exists|on: Seq<u64>| #[trigger] went_on(visit, from, on) && on.contains(to)
}

/// A chain of at most `steps` visits, each to someone whom the one before named, leads from `start` to `x`.
#[verifier::opaque]
pub open spec fn within<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(visit: V, start: u64, x: u64, steps: nat) -> bool
    decreases steps,
{
    x == start || (steps > 0 && exists|via: u64| within(visit, start, via, (steps - 1) as nat) && #[trigger] points(visit, via, x))
}

pub open spec fn comes_from<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(visit: V, start: u64, x: u64) -> bool {
    exists|steps: nat| #[trigger] within(visit, start, x, steps)
}

pub open spec fn each_comes_from<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(visit: V, start: u64, ids: Seq<u64>) -> bool {
    forall|x: u64| #[trigger] ids.contains(x) ==> comes_from(visit, start, x)
}

/// The visit to a member that the walk came to found the object kept.
pub open spec fn found_reader<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(visit: V, start: u64, reader: R) -> bool {
    exists|state: S, id: u64, seen: &[u64], next: S|
        #[trigger] call_ensures(visit, (state, id, seen), Ok::<(S, Met<R>), E>((next, Met::Reader(reader)))) && comes_from(visit, start, id)
}

/// A visit to a member refused with `refused`.
pub open spec fn found_refusal<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(visit: V, refused: E) -> bool {
    exists|state: S, id: u64, seen: &[u64]|
        #[trigger] call_ensures(visit, (state, id, seen), Err::<(S, Met<R>), E>(refused))
}

pub open spec fn every_id() -> nat { 0x1_0000_0000_0000_0000 }

/// How many ids below `size` were not visited. Forks, cycles and repeated edges can make the queue longer while this falls.
#[verifier::opaque]
pub open spec fn remaining(size: nat, seen: Seq<u64>) -> nat
    decreases size,
{
    if size == 0 { 0 } else {
        remaining((size - 1) as nat, seen)
            + if seen.contains((size - 1) as u64) { 0nat } else { 1nat }
    }
}

pub proof fn remaining_empty(size: nat)
    ensures remaining(size, Seq::empty()) == size,
    decreases size,
{
    reveal_with_fuel(remaining, 1);
    if size > 0 {
        remaining_empty((size - 1) as nat);
    }
}

pub proof fn visit_one(size: nat, seen: Seq<u64>, id: u64)
    requires
        size <= every_id(),
        !seen.contains(id),
    ensures
        remaining(size, seen.push(id)) + (if id < size { 1nat } else { 0nat }) == remaining(size, seen),
    decreases size,
{
    reveal_with_fuel(remaining, 1);
    if size > 0 {
        visit_one((size - 1) as nat, seen, id);
        let last = (size - 1) as u64;
        assert(last as int == size - 1);
        if last == id || seen.contains(last) {
            lemma_push_keeps(seen, id, last);
        } else if seen.push(id).contains(last) {
            let k = choose|k: int| 0 <= k < seen.push(id).len() && seen.push(id)[k] == last;
            assert(k < seen.len());
            assert(seen[k] == last);
            assert(seen.contains(last));
        }
    }
}

pub proof fn lemma_pushed_ids(successors: Seq<u64>, visited: Seq<u64>, upto: int)
    requires
        0 <= upto <= successors.len(),
    ensures
        forall|k: int| 0 <= k < pushed_ids(successors, visited, upto).len()
            ==> successors.contains(#[trigger] pushed_ids(successors, visited, upto)[k])
                && !visited.contains(pushed_ids(successors, visited, upto)[k]),
        forall|i: int| 0 <= i < upto && !visited.contains(#[trigger] successors[i])
            ==> pushed_ids(successors, visited, upto).contains(successors[i]),
    decreases upto,
{
    reveal_with_fuel(pushed_ids, 1);
    if upto > 0 {
        lemma_pushed_ids(successors, visited, upto - 1);
        let earlier = pushed_ids(successors, visited, upto - 1);
        let last = successors[upto - 1];
        assert(successors.contains(last));
        if !visited.contains(last) {
            let all = earlier.push(last);
            assert(all == pushed_ids(successors, visited, upto));
            assert forall|k: int| 0 <= k < all.len() implies successors.contains(#[trigger] all[k]) && !visited.contains(all[k]) by {
                if k < earlier.len() {
                    assert(all[k] == earlier[k]);
                } else {
                    assert(all[k] == last);
                }
            }
            assert forall|i: int| 0 <= i < upto && !visited.contains(#[trigger] successors[i]) implies all.contains(successors[i]) by {
                if i < upto - 1 {
                    let j = choose|j: int| 0 <= j < earlier.len() && earlier[j] == successors[i];
                    assert(all[j] == successors[i]);
                } else {
                    assert(all[earlier.len() as int] == last);
                }
            }
        } else {
            assert(earlier == pushed_ids(successors, visited, upto));
        }
    }
}

pub proof fn lemma_push_keeps(items: Seq<u64>, pushed: u64, kept: u64)
    requires
        items.contains(kept) || kept == pushed,
    ensures
        items.push(pushed).contains(kept),
{
    if items.contains(kept) {
        let i = choose|i: int| 0 <= i < items.len() && items[i] == kept;
        assert(items.push(pushed)[i] == kept);
    } else {
        assert(items.push(pushed)[items.len() as int] == pushed);
    }
}

/// After a step, an unvisited id that was queued is on the new frontier or was returned.
pub proof fn lemma_queued_survives(
    old_frontier: Seq<u64>, frontier: Seq<u64>, old_visited: Seq<u64>, visited: Seq<u64>, successors: Seq<u64>,
    out: Option<u64>, k: int,
)
    requires
        reach_stepped(old_frontier, frontier, old_visited, visited, successors, out),
        0 <= k < queued(old_frontier, successors, old_visited).len(),
        !old_visited.contains(queued(old_frontier, successors, old_visited)[k]),
    ensures
        frontier.contains(queued(old_frontier, successors, old_visited)[k])
            || out == Some(queued(old_frontier, successors, old_visited)[k]),
{
    if k < frontier.len() {
        assert(frontier[k] == queued(old_frontier, successors, old_visited)[k]);
    }
}

/// The step's facts as membership: what the new frontier holds came from the old frontier or the successors, and no
/// unvisited id of either is lost.
pub proof fn lemma_step_members(
    old_frontier: Seq<u64>, frontier: Seq<u64>, old_visited: Seq<u64>, visited: Seq<u64>, successors: Seq<u64>,
    out: Option<u64>,
)
    requires
        reach_stepped(old_frontier, frontier, old_visited, visited, successors, out),
    ensures
        forall|x: u64| #[trigger] frontier.contains(x) ==> old_frontier.contains(x) || successors.contains(x),
        forall|x: u64| #[trigger] old_frontier.contains(x) && !old_visited.contains(x)
            ==> frontier.contains(x) || out == Some(x),
        forall|x: u64| #[trigger] successors.contains(x) && !old_visited.contains(x)
            ==> frontier.contains(x) || out == Some(x),
        match out {
            Some(id) => (old_frontier.contains(id) || successors.contains(id)) && !old_visited.contains(id)
                && visited == old_visited.push(id),
            None => frontier.len() == 0 && visited == old_visited,
        },
{
    let all = queued(old_frontier, successors, old_visited);
    let pushed = pushed_ids(successors, old_visited, successors.len() as int);
    lemma_pushed_ids(successors, old_visited, successors.len() as int);
    assert forall|k: int| 0 <= k < all.len() implies old_frontier.contains(#[trigger] all[k]) || successors.contains(all[k]) by {
        if k < old_frontier.len() {
            assert(all[k] == old_frontier[k]);
        } else {
            assert(all[k] == pushed[k - old_frontier.len()]);
        }
    }
    assert forall|x: u64| #[trigger] frontier.contains(x) implies old_frontier.contains(x) || successors.contains(x) by {
        let k = choose|k: int| 0 <= k < frontier.len() && frontier[k] == x;
        assert(frontier[k] == all[k]);
    }
    assert forall|x: u64| #[trigger] old_frontier.contains(x) && !old_visited.contains(x) implies frontier.contains(x) || out == Some(x) by {
        let j = choose|j: int| 0 <= j < old_frontier.len() && old_frontier[j] == x;
        assert(all[j] == x);
        lemma_queued_survives(old_frontier, frontier, old_visited, visited, successors, out, j);
    }
    assert forall|x: u64| #[trigger] successors.contains(x) && !old_visited.contains(x) implies frontier.contains(x) || out == Some(x) by {
        let i = choose|i: int| 0 <= i < successors.len() && successors[i] == x;
        assert(pushed.contains(successors[i]));
        let j = choose|j: int| 0 <= j < pushed.len() && pushed[j] == x;
        assert(all[old_frontier.len() + j] == x);
        lemma_queued_survives(old_frontier, frontier, old_visited, visited, successors, out, old_frontier.len() + j);
    }
    if let Some(id) = out {
        assert(all[frontier.len() as int] == id);
    }
}

/// The start comes from itself, and whoever a visit names comes from where that member does.
pub proof fn the_start_is_within<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(visit: V, start: u64)
    ensures comes_from(visit, start, start),
{
    reveal_with_fuel(within, 1);
    assert(within(visit, start, start, 0));
}

proof fn one_visit_further<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(visit: V, start: u64, from: u64, on: Seq<u64>)
    requires comes_from(visit, start, from), went_on(visit, from, on),
    ensures each_comes_from(visit, start, on),
{
    reveal_with_fuel(within, 1);
    let steps = choose|steps: nat| #[trigger] within(visit, start, from, steps);
    let more = (steps + 1) as nat;
    assert((more - 1) as nat == steps);
    assert forall|x: u64| #[trigger] on.contains(x) implies comes_from(visit, start, x) by {
        assert(points(visit, from, x));
        assert(within(visit, start, x, more));
    }
}

/// A step loses nobody whom a visit named: whoever was queued or handed in is visited or waits.
proof fn a_step_loses_nobody<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(
    visit: V, old_frontier: Seq<u64>, frontier: Seq<u64>, old_visited: Seq<u64>, visited: Seq<u64>, successors: Seq<u64>, out: Option<u64>,
)
    requires
        reach_stepped(old_frontier, frontier, old_visited, visited, successors, out),
        forall|id: u64| #[trigger] old_visited.contains(id) ==> passed(visit, id, old_visited, old_frontier, successors),
    ensures
        forall|id: u64| #[trigger] old_visited.contains(id) ==> passed(visit, id, visited, frontier, Seq::empty()),
        forall|x: u64| #[trigger] old_visited.contains(x) ==> visited.contains(x),
        forall|x: u64| #[trigger] visited.contains(x) ==> old_visited.contains(x) || out == Some(x),
        out matches Some(id) ==> visited.contains(id),
{
    lemma_step_members(old_frontier, frontier, old_visited, visited, successors, out);
    assert forall|x: u64| #[trigger] old_visited.contains(x) implies visited.contains(x) by {
        if let Some(id) = out { lemma_push_keeps(old_visited, id, x); }
    }
    if let Some(id) = out { lemma_push_keeps(old_visited, id, id); }
    assert forall|x: u64| #[trigger] visited.contains(x) implies old_visited.contains(x) || out == Some(x) by {
        let k = choose|k: int| 0 <= k < visited.len() && visited[k] == x;
        if k < old_visited.len() { assert(old_visited[k] == x); }
    }
    assert forall|id: u64| #[trigger] old_visited.contains(id) implies passed(visit, id, visited, frontier, Seq::empty()) by {
        let on = choose|on: Seq<u64>| #[trigger] went_on(visit, id, on) && each_in(on, old_visited, old_frontier, successors);
        assert forall|k: int| 0 <= k < on.len() implies
            visited.contains(#[trigger] on[k]) || frontier.contains(on[k]) || Seq::<u64>::empty().contains(on[k]) by {
            if old_visited.contains(on[k]) { assert(visited.contains(on[k])); }
        }
        assert(each_in(on, visited, frontier, Seq::empty()));
    }
}

/// Whom the last visit named is owed from now on. Nobody else is.
proof fn a_visit_is_taken<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(
    visit: V, id: u64, visited: Seq<u64>, frontier: Seq<u64>, on: Seq<u64>,
)
    requires
        went_on(visit, id, on),
        forall|other: u64| #[trigger] visited.contains(other) && other != id ==> passed(visit, other, visited, frontier, Seq::empty()),
    ensures forall|other: u64| #[trigger] visited.contains(other) ==> passed(visit, other, visited, frontier, on),
{
    assert(each_in(on, visited, frontier, on)) by {
        assert forall|k: int| 0 <= k < on.len() implies visited.contains(#[trigger] on[k]) || frontier.contains(on[k]) || on.contains(on[k]) by {}
    }
    assert forall|other: u64| #[trigger] visited.contains(other) implies passed(visit, other, visited, frontier, on) by {
        if other != id {
            let named = choose|named: Seq<u64>| #[trigger] went_on(visit, other, named) && each_in(named, visited, frontier, Seq::empty());
            assert forall|k: int| 0 <= k < named.len() implies visited.contains(#[trigger] named[k]) || frontier.contains(named[k]) || on.contains(named[k]) by {
                assert(!Seq::<u64>::empty().contains(named[k]));
            }
            assert(each_in(named, visited, frontier, on));
        }
    }
}

}

/// Visits `start` and everyone whom a visit names, each once, until a member keeps the object. `None` once nobody is left to ask.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|state: S, id: u64, seen: &[u64]| #[trigger] call_requires(visit, (state, id, seen)),
    ensures
        out matches Ok(end) ==> end.1 is None ==> exists|ids: Seq<u64>| #[trigger] ids.contains(start) && closed_over(visit, ids),
        out matches Ok(end) ==> (end.1 matches Some(reader) ==> found_reader(visit, start, reader)),
        out matches Err(refused) ==> found_refusal(visit, refused),
))]
pub fn walk<S, R, E, V: Fn(S, u64, &[u64]) -> Result<(S, Met<R>), E>>(start: u64, state: S, visit: V) -> Result<(S, Option<R>), E> {
    let mut state = state;
    let mut frontier: Vec<u64> = Vec::new();
    frontier.push(start);
    let mut visited: Vec<u64> = Vec::new();
    let mut successors: Vec<u64> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        the_start_is_within(visit, start);
        remaining_empty(every_id());
        assert(frontier@[0] == start);
        assert forall|x: u64| #[trigger] frontier@.contains(x) implies comes_from(visit, start, x) by { assert(x == start); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|state: S, id: u64, seen: &[u64]| #[trigger] call_requires(visit, (state, id, seen)),
            visited@.contains(start) || frontier@.contains(start),
            forall|id: u64| #[trigger] visited@.contains(id) ==> passed(visit, id, visited@, frontier@, successors@),
            each_comes_from(visit, start, frontier@), each_comes_from(visit, start, successors@),
        decreases remaining(every_id(), visited@),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost waited = frontier@; let ghost seen = visited@; let ghost owed = successors@; }
        let next = reach_step(&mut frontier, &mut visited, successors.as_slice());
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_step_members(waited, frontier@, seen, visited@, owed, next);
            a_step_loses_nobody(visit, waited, frontier@, seen, visited@, owed, next);
        }
        let id = match next {
            Some(id) => id,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(visited@.contains(start));
                    assert forall|id: u64| #[trigger] visited@.contains(id) implies passed(visit, id, visited@, visited@, visited@) by {
                        let on = choose|on: Seq<u64>| #[trigger] went_on(visit, id, on) && each_in(on, visited@, frontier@, Seq::empty());
                        assert(each_in(on, visited@, visited@, visited@));
                    }
                    assert(closed_over(visit, visited@));
                }
                return Ok((state, None));
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! { visit_one(every_id(), seen, id); }
        let seen_slice = visited.as_slice();
        match visit(state, id, seen_slice) {
            Ok((after, Met::Onward(on))) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(went_on(visit, id, on@));
                    a_visit_is_taken(visit, id, visited@, frontier@, on@);
                    one_visit_further(visit, start, id, on@);
                }
                state = after;
                successors = on;
            }
            Ok((after, Met::Reader(reader))) => return Ok((after, Some(reader))),
            Err(refused) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(call_ensures(visit, (state, id, seen_slice), Err::<(S, Met<R>), E>(refused))); }
                return Err(refused);
            }
        }
    }
}
