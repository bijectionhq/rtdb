//! One key's versions as a read gathers them, offered in any order (`RTDB.Read.PageLaws.KeepsNewest`).
//!
//! A version is kept until the versions newer than it settle the window. So whatever order the live segments and the
//! pages offer them in, the newest version of every instant asked for is held at the end.

#![allow(unexpected_cfgs)]

use rtdb_index::derive::{Edit, Timeline};
use rtdb_storage_encoding::algebra::cut;

#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::view::View as _;

/// A version by its order among the versions of its key, and the instants it defines.
#[derive(Clone, Copy)]
pub(super) struct Offer {
    /// `EventHeader::precedence`: the system time, the transaction and the place in it.
    pub order: (i64, (u128, u64)),
    pub lo: i64,
    pub hi: i64,
    pub erases: bool,
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {

impl Offer {
    pub(super) open spec fn defines(self, at: int) -> bool { self.erases || self.lo <= at < self.hi }

    /// The version was written after `other`.
    pub(super) open spec fn newer(self, other: Offer) -> bool {
        let (a, b) = (self.order, other.order);
        a.0 > b.0 || (a.0 == b.0 && (a.1.0 > b.1.0 || (a.1.0 == b.1.0 && a.1.1 > b.1.1)))
    }
}

/// Newest first. The same version may stand twice, from a page and from the live index.
pub(super) open spec fn descends(held: Seq<Offer>) -> bool {
    forall|i: int, j: int| 0 <= i < j < held.len() ==> !(#[trigger] held[j]).newer(#[trigger] held[i])
}

/// One of the first `count` versions defines the instant.
pub(super) open spec fn defined(held: Seq<Offer>, count: int, at: int) -> bool {
    exists|i: int| 0 <= i < count && (#[trigger] held[i]).defines(at)
}

pub(super) open spec fn covers(held: Seq<Offer>, from: int, to: int) -> bool {
    forall|at: int| from <= at < to ==> #[trigger] defined(held, held.len() as int, at)
}

/// A version the read may leave out: the window is settled, and the version is no newer than the last one held.
pub(super) open spec fn spare(held: Seq<Offer>, settled: bool, offer: Offer) -> bool {
    settled && held.len() > 0 && !offer.newer(held.last())
}

/// What `next` holds after `offer` joined `held`: no version of another source, and every version that is not spare.
pub(super) open spec fn gathers(held: Seq<Offer>, offer: Offer, next: Seq<Offer>, settled: bool, from: int, to: int) -> bool {
    &&& descends(next)
    &&& settled == covers(next, from, to)
    &&& forall|seen: Offer| #[trigger] next.contains(seen) ==> seen == offer || held.contains(seen)
    &&& forall|seen: Offer| (seen == offer || #[trigger] held.contains(seen)) ==> next.contains(seen) || spare(next, settled, seen)
}

/// The offer an event makes.
pub(super) type View<E> = spec_fn(E) -> Offer;

/// `project` reads each event as `view` says.
pub(super) open spec fn reads<E, Project: Fn(&E) -> Offer>(project: Project, view: View<E>) -> bool {
    &&& forall|event: &E| #[trigger] project.requires((event,))
    &&& forall|event: &E, found: Offer| #[trigger] project.ensures((event,), found) ==> found == view(*event)
}

/// `project` reads every event deterministically.
pub(super) closed spec fn total_project<E, Project: Fn(&E) -> Offer>(project: Project) -> bool {
    &&& forall|event: &E| #[trigger] project.requires((event,))
    &&& forall|event: &E, a: Offer, b: Offer|
        #[trigger] project.ensures((event,), a) && #[trigger] project.ensures((event,), b) ==> a == b
}

/// The offer `project` reads from each event.
#[verifier::opaque]
pub(super) open spec fn view_of<E, Project: Fn(&E) -> Offer>(project: Project) -> View<E> {
    |event: E| choose|found: Offer| #[trigger] project.ensures((&event,), found)
}

proof fn total_project_reads<E, Project: Fn(&E) -> Offer>(project: Project)
    requires total_project(project),
    ensures reads(project, view_of(project)),
{
    reveal(view_of);
    let view = view_of(project);
    assert forall|event: &E, found: Offer| #[trigger] project.ensures((event,), found) implies found == view(*event) by {
        assert(project.ensures((&*event,), found));
        let chosen = view(*event);
        assert(project.ensures((&*event,), chosen));
    }
}

}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == offer.newer(other)))]
fn newer(offer: Offer, other: Offer) -> bool {
    let (a, b) = (offer.order, other.order);
    a.0 > b.0 || (a.0 == b.0 && (a.1.0 > b.1.0 || (a.1.0 == b.1.0 && a.1.1 > b.1.1)))
}

/// Whether a history whose last version is `last` still takes `offer`.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures !out <==> settled && last is Some && !offer.newer(last->Some_0),
))]
pub(super) fn wanted(settled: bool, last: Option<Offer>, offer: Offer) -> bool {
    match last {
        Some(last) => !settled || newer(offer, last),
        None => true,
    }
}

/// Whether a page may hold a version that a history still takes. `newest` bounds the system times of the page, and
/// `last` is the system time of the last version of a settled history.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures !out ==> last is Some && newest is Some
        && forall|offer: Offer, held: Offer| offer.order.0 <= newest->Some_0 && held.order.0 == last->Some_0
            ==> !#[trigger] offer.newer(held),
))]
pub(crate) fn page_may_add(last: Option<i64>, newest: Option<i64>) -> bool {
    match (last, newest) {
        (Some(last), Some(newest)) => newest >= last,
        _ => true,
    }
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {

/// A version of a row and the position of the commit that wrote it.
pub(super) struct Placed {
    pub position: u64,
    pub offer: Offer,
}

/// Along one history the times rise with the positions (`StampedHistory.monotone`): an earlier commit wrote no newer version.
pub(super) open spec fn in_step(earlier: Placed, later: Placed) -> bool {
    earlier.position < later.position ==> !earlier.offer.newer(later.offer)
}

}

/// Whether a file may hold a version that a history still takes. `last` bounds the positions of the file, and `settled` is
/// the position of the last version of a settled history. A file or a version that records no position leaves it open, and
/// then the file is read.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures
        settled is None || last is None ==> out,
        !out ==> settled is Some && last is Some
            && forall|kept: Placed, held: Placed| kept.position <= last->Some_0 && held.position == settled->Some_0
                && #[trigger] in_step(kept, held) ==> !kept.offer.newer(held.offer),
))]
pub(crate) fn file_may_add(settled: Option<u64>, last: Option<u64>) -> bool {
    match (settled, last) {
        (Some(settled), Some(last)) => settled <= last,
        _ => true,
    }
}

/// Whether a version at `position` tells what stood at the basis `since`. A read without a basis takes every version for
/// that. A version that records no position may be newer than the basis, so it never does.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures out == (since matches Some(basis) ==> position matches Some(at) && at <= basis),
))]
pub(super) fn stood_at(since: Option<u64>, position: Option<u64>) -> bool {
    match (since, position) {
        (None, _) => true,
        (Some(basis), Some(at)) => at <= basis,
        (Some(_), None) => false,
    }
}

/// Whether a page that tells of the commits up to `through` leaves a version at `position` out. An erase of the row hides
/// older versions wherever it lies, and a version that records no position may be the page's.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures out == (!erases && (through matches Some(last) && position matches Some(at) && at > last)),
))]
pub(super) fn after_the_page(through: Option<u64>, position: Option<u64>, erases: bool) -> bool {
    match (through, position) {
        (Some(last), Some(at)) => !erases && at > last,
        _ => false,
    }
}

/// How many of the versions a page takes whose first `settled` ones settle the row, where `put` is the place of the first put.
/// The page names the row by a put, so it goes on to the first one, and without one it does not end here.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires put matches Some(at) ==> at < usize::MAX,
    ensures match put {
        Some(at) => out matches Some(count) && count >= settled && count > at && (count == settled || count == at + 1),
        None => out is None,
    },
))]
pub(super) fn down_to_a_name(settled: usize, put: Option<usize>) -> Option<usize> {
    match put {
        Some(at) if at < settled => Some(settled),
        Some(at) => Some(at + 1),
        None => None,
    }
}

/// Where `offer` goes among the versions held, newest first: after each that is not older.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    with Ghost(view): Ghost<View<E>>
    requires reads(project, view), descends(events@.map_values(view)),
    ensures
        out <= events@.len(),
        forall|i: int| 0 <= i < out ==> !offer.newer(view(#[trigger] events@[i])),
        forall|i: int| out <= i < events@.len() ==> offer.newer(view(#[trigger] events@[i])),
))]
fn place<E, Project: Fn(&E) -> Offer>(events: &[E], offer: Offer, project: Project) -> usize {
    let test = {
        #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(held => ensures held == !offer.newer(view(*event))))]
        |event: &E| -> bool { !newer(offer, project(event)) }
    };
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        let all = events@.map_values(view);
        assert forall|i: int| 0 <= i < events@.len() implies all[i] == view(#[trigger] events@[i]) by {}
        assert forall|i: int, j: int| 0 <= i < j < events@.len() && !offer.newer(view(#[trigger] events@[j]))
            implies !offer.newer(view(#[trigger] events@[i])) by { assert(!all[j].newer(all[i])); }
    }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_with! { Ghost(|event: E| !offer.newer(view(event))) }
    let place = cut::partition_point(events, test);
    place
}

/// How many of the versions, newest first, settle the window. `None` when they leave an instant of it undefined.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires total_project(project),
    ensures
        out matches Some(count) ==> 0 < count <= events@.len()
            && forall|at: int| from <= at < to ==> #[trigger] defined(events@.map_values(view_of(project)), count as int, at),
        out is None && events@.len() > 0 ==> !covers(events@.map_values(view_of(project)), from as int, to as int),
))]
pub(super) fn settles<E, Project: Fn(&E) -> Offer>(events: &[E], from: i64, to: i64, project: Project) -> Option<usize> {
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_decl! { let ghost view = view_of(project); }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { total_project_reads(project); }
    if let Some(first) = events.first() {
        let offer = project(first);
        if offer.erases || (offer.lo <= from && to <= offer.hi) || from >= to {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                let held = events@.map_values(view);
                assert(held[0] == offer);
                assert forall|at: int| from <= at < to
                    implies #[trigger] defined(held, 1int, at) by {
                    assert(held[0].defines(at));
                }
            }
            return Some(1);
        }
    }
    let mut timeline = Timeline::new();
    let mut count: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            count <= events@.len(),
            view == view_of(project),
            reads(project, view),
            timeline.wf(),
            forall|at: int| #[trigger] timeline.taken(at) == defined(events@.map_values(view), count as int, at),
            count > 0 ==> exists|at: int| from <= at < to && !#[trigger] defined(events@.map_values(view), count as int, at),
        decreases events@.len() - count,
    ))]
    while count < events.len() {
        let offer = project(&events[count]);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost before = timeline; }
        let _ = timeline.take(Edit { lo: offer.lo, hi: offer.hi, shows: false, erases: offer.erases });
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            let held = events@.map_values(view);
            assert(held[count as int] == offer);
            assert forall|at: int| #[trigger] timeline.taken(at) == defined(held, count + 1, at) by {
                assert(before.taken(at) == defined(held, count as int, at));
                if offer.defines(at) { assert(held[count as int].defines(at)); }
                if defined(held, count as int, at) {
                    let i = choose|i: int| 0 <= i < count && (#[trigger] held[i]).defines(at);
                    assert(held[i].defines(at));
                }
            }
        }
        count += 1;
        if timeline.settled(from, to) {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                assert forall|at: int| from <= at < to
                    implies #[trigger] defined(events@.map_values(view_of(project)), count as int, at) by {
                    assert(timeline.taken(at));
                }
            }
            return Some(count);
        }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            let at = choose|at: int| from <= at < to && !#[trigger] timeline.taken(at);
            assert(!defined(events@.map_values(view), count as int, at));
        }
    }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        if events@.len() > 0 {
            let held = events@.map_values(view);
            assert(held.len() == count);
            let at = choose|at: int| from <= at < to && !#[trigger] defined(held, count as int, at);
            assert(!defined(held, held.len() as int, at));
        }
    }
    None
}

/// Puts `event` among the versions held and drops each one that newer versions leave spare. Answers whether the window
/// `[from, to)` is settled.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(settled =>
    requires total_project(project), descends(old(events)@.map_values(view_of(project))),
    ensures gathers(old(events)@.map_values(view_of(project)), view_of(project)(event), final(events)@.map_values(view_of(project)), settled, from as int, to as int),
))]
pub(super) fn gather<E, Project: Fn(&E) -> Offer + Copy>(
    events: &mut Vec<E>, event: E, from: i64, to: i64, project: Project,
) -> bool {
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_decl! { let ghost view = view_of(project); }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { total_project_reads(project); }
    let offer = project(&event);
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_decl! { let ghost held = events@.map_values(view); }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(offer == view(event)); }
    if events.is_empty() && (offer.erases || (offer.lo <= from && to <= offer.hi) || from >= to) {
        *events = Vec::with_capacity(1);
        events.push(event);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            let next = events@.map_values(view);
            assert(next.len() == 1 && next[0] == offer);
            assert(descends(next));
            assert forall|at: int| from <= at < to implies #[trigger] defined(next, 1int, at) by {
                assert(next[0].defines(at));
            }
            assert(covers(next, from as int, to as int));
        }
        return true;
    }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_with! { Ghost(view) }
    let at = place(events.as_slice(), offer, project);
    events.insert(at, event);
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_decl! { let ghost whole = events@.map_values(view); }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        assert(whole =~= held.insert(at as int, offer));
        joined(held, at as int, offer, whole);
    }
    let count = settles(events.as_slice(), from, to, project);
    match count {
        Some(count) => {
            events.truncate(count);
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                let next = events@.map_values(view);
                assert(next =~= whole.take(count as int));
                shortened(held, offer, whole, count as int, from as int, to as int);
            }
            true
        }
        None => {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! { assert(whole[at as int] == offer); }
            false
        }
    }
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {

/// The version placed after each that is not older and before each that is.
proof fn joined(held: Seq<Offer>, at: int, offer: Offer, whole: Seq<Offer>)
    requires
        descends(held), 0 <= at <= held.len(), whole == held.insert(at, offer),
        forall|i: int| 0 <= i < at ==> !offer.newer(#[trigger] held[i]),
        forall|i: int| at <= i < held.len() ==> offer.newer(#[trigger] held[i]),
    ensures
        descends(whole),
        forall|seen: Offer| #[trigger] whole.contains(seen) == (seen == offer || held.contains(seen)),
{
    assert forall|i: int| 0 <= i < whole.len() implies
        #[trigger] whole[i] == (if i < at { held[i] } else if i == at { offer } else { held[i - 1] }) by {}
    assert forall|i: int, j: int| 0 <= i < j < whole.len() implies !(#[trigger] whole[j]).newer(#[trigger] whole[i]) by {
        if j == at {
            assert(!offer.newer(held[i]));
        } else if i == at {
            assert(offer.newer(held[j - 1]));
        } else {
            let (a, b) = (if i < at { i } else { i - 1 }, if j < at { j } else { j - 1 });
            assert(!held[b].newer(held[a]));
        }
    }
    assert forall|seen: Offer| #[trigger] whole.contains(seen) == (seen == offer || held.contains(seen)) by {
        if whole.contains(seen) {
            let i = choose|i: int| 0 <= i < whole.len() && whole[i] == seen;
            if i < at { assert(held[i] == seen); } else if i > at { assert(held[i - 1] == seen); }
        }
        if seen == offer { assert(whole[at] == seen); }
        if held.contains(seen) {
            let i = choose|i: int| 0 <= i < held.len() && held[i] == seen;
            if i < at { assert(whole[i] == seen); } else { assert(whole[i + 1] == seen); }
        }
    }
}

/// The versions after the one that settles the window are spare.
proof fn shortened(held: Seq<Offer>, offer: Offer, whole: Seq<Offer>, count: int, from: int, to: int)
    requires
        descends(whole), 0 < count <= whole.len(),
        forall|seen: Offer| #[trigger] whole.contains(seen) == (seen == offer || held.contains(seen)),
        forall|at: int| from <= at < to ==> #[trigger] defined(whole, count, at),
    ensures gathers(held, offer, whole.take(count), true, from, to),
{
    let next = whole.take(count);
    assert forall|i: int| 0 <= i < count implies #[trigger] next[i] == whole[i] by {}
    assert forall|i: int, j: int| 0 <= i < j < next.len() implies !(#[trigger] next[j]).newer(#[trigger] next[i]) by {
        assert(!whole[j].newer(whole[i]));
    }
    assert forall|at: int| from <= at < to implies #[trigger] defined(next, next.len() as int, at) by {
        assert(defined(whole, count, at));
        let i = choose|i: int| 0 <= i < count && (#[trigger] whole[i]).defines(at);
        assert(next[i].defines(at));
    }
    assert forall|seen: Offer| #[trigger] next.contains(seen) implies seen == offer || held.contains(seen) by {
        let i = choose|i: int| 0 <= i < next.len() && next[i] == seen;
        assert(whole[i] == seen);
        assert(whole.contains(seen));
    }
    assert forall|seen: Offer| seen == offer || #[trigger] held.contains(seen)
        implies next.contains(seen) || spare(next, true, seen) by {
        assert(whole.contains(seen));
        let i = choose|i: int| 0 <= i < whole.len() && whole[i] == seen;
        if i < count {
            assert(next[i] == seen);
        } else {
            assert(next.last() == whole[count - 1]);
            assert(!whole[i].newer(whole[count - 1]));
        }
    }
    assert(whole.contains(offer));
    let j = choose|j: int| 0 <= j < whole.len() && whole[j] == offer;
    if j < count {
        assert(next[j] == offer);
    } else {
        assert(next.last() == whole[count - 1]);
        assert(!whole[j].newer(whole[count - 1]));
    }
}

}
