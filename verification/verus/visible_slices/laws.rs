//! What a reader shows of one row, over every fold of its versions.

use super::valid_coverage::{ValidCoverage, held, inside, pushed};
use super::event_order;
use super::gather::{covers, defined, descends, gathers, page_may_add, spare, wanted, Offer};
use super::prior_slices::PriorSlices;
use super::page_statement::{defined_by, keeps_newest, newest};
use super::scan::{narrow, Scan};
use super::standing::{may_stand, recorded, stands, Standing};
use super::start::{start_probe, undecided};
use super::timeline::{shown, Edit, Timeline};
use super::window_step::{self, bounded, closed, crossed, listed};
use vstd::prelude::*;

verus! {

/// A put can move its visible start exactly while a newer end leaves a nonempty gap.
fn probing_preserves_every_movable_start(put: bool, from: i64, window: i64, ended: Option<i64>)
    requires ended matches Some(end) ==> from <= end <= window,
{
    let probe = start_probe(put, from, window);
    let lower = match ended { Some(end) => end, None => from };
    let next = if probe { undecided(from, window, ended) } else { None };
    assert(next is Some <==> put && lower < window);
    assert(next is Some ==> next == Some(lower));
    assert(!probe ==> !put || lower >= window);
}

/// When the live prefix settles the row, looking for persisted versions still admits a newer offer.
/// Only a narrow window with an unsettled prefix bypasses recency altogether.
fn persisted_traversal(from: i64, to: i64, settled: bool, last: Option<Offer>, offer: Offer) {
    let live = Scan::Prefix.with_settlement(settled);
    let path = live.persisted(from, to);
    let limited = narrow(from, to);
    let by_window = path.in_closure();
    assert(by_window <==> limited && !settled);
    let covered = path.settled();
    assert(covered == settled);
    if by_window {
        let done = path.with_settlement(true);
        assert(done == Scan::SettledClosure);
    } else {
        let take = wanted(covered, last, offer);
        assert(!settled ==> take);
        match last {
            None => assert(take),
            Some(held) => assert(take <==> !settled || offer.newer(held)),
        }
    }
}

pub open spec fn taken_by(edits: Seq<Edit>, count: int, at: int) -> bool {
    exists|i: int| 0 <= i < count && (#[trigger] edits[i]).defines(at)
}

/// VISIBLE-SLICES-1: folding a row's versions newest first shows each instant from the newest version that defines it,
/// and from no other. Nothing is missing, stale or extra.
fn a_row_shows_its_timeline(edits: Vec<Edit>) -> (out: Vec<Vec<(i64, i64)>>)
    ensures
        out@.len() == edits@.len(),
        forall|i: int, at: int| 0 <= i < edits@.len() ==> #[trigger] held(out@[i]@, at) == shown(edits@, i, at),
{
    let mut timeline = Timeline::new();
    let mut out: Vec<Vec<(i64, i64)>> = Vec::new();
    let mut i = 0;
    while i < edits.len()
        invariant
            i <= edits@.len(),
            out@.len() == i,
            timeline.wf(),
            forall|at: int| #[trigger] timeline.taken(at) == taken_by(edits@, i as int, at),
            forall|j: int, at: int| 0 <= j < i ==> #[trigger] held(out@[j]@, at) == shown(edits@, j, at),
        decreases edits@.len() - i,
    {
        let ghost before = timeline;
        let ghost earlier = out@;
        let edit = Edit { lo: edits[i].lo, hi: edits[i].hi, shows: edits[i].shows, erases: edits[i].erases };
        let slices = timeline.take(edit);
        proof {
            assert(edit == edits@[i as int]);
            assert forall|at: int| #[trigger] held(slices@, at) == shown(edits@, i as int, at) by {
                assert(before.taken(at) == taken_by(edits@, i as int, at));
            }
            assert forall|at: int| #[trigger] timeline.taken(at) == taken_by(edits@, i + 1, at) by {
                assert(before.taken(at) == taken_by(edits@, i as int, at));
                if taken_by(edits@, i as int, at) {
                    let j = choose|j: int| 0 <= j < i && (#[trigger] edits@[j]).defines(at);
                    assert(edits@[j].defines(at));
                }
                if edit.defines(at) { assert(edits@[i as int].defines(at)); }
            }
        }
        out.push(slices);
        proof {
            assert forall|j: int, at: int| 0 <= j < i + 1 implies #[trigger] held(out@[j]@, at) == shown(edits@, j, at) by {
                if j < i {
                    assert(out@[j] == earlier[j]);
                    assert(held(earlier[j]@, at) == shown(edits@, j, at));
                } else {
                    assert(out@[j] == slices);
                }
            }
        }
        i += 1;
    }
    out
}

/// VISIBLE-SLICES-2: once the versions taken define the whole window, no older version shows any of it, so a read that
/// stops there answers as one that takes them all (`RTDB.Read.VisibleWindow.stop_sound`).
proof fn a_settled_window_needs_no_older_version(edits: Seq<Edit>, count: int, from: int, to: int)
    requires
        0 <= count <= edits.len(),
        forall|at: int| from <= at < to ==> #[trigger] taken_by(edits, count, at),
    ensures
        forall|i: int, at: int| count <= i < edits.len() && from <= at < to ==> !#[trigger] shown(edits, i, at),
{
    assert forall|i: int, at: int| count <= i < edits.len() && from <= at < to implies !#[trigger] shown(edits, i, at) by {
        assert(taken_by(edits, count, at));
        let newer = choose|j: int| 0 <= j < count && (#[trigger] edits[j]).defines(at);
        assert(edits[newer].defines(at));
    }
}

/// One of the newest `count` versions holds the instant.
pub open spec fn held_before(versions: Seq<((i64, i64), bool)>, count: int, at: int) -> bool {
    exists|i: int| 0 <= i < count && window_step::holds((#[trigger] versions[i]).0, at)
}

/// A newer version that holds `replaced` took the image of the version at `i` from the instant.
pub open spec fn replaces(versions: Seq<((i64, i64), bool)>, replaced: (i64, i64), i: int, at: int) -> bool {
    &&& 0 <= i < versions.len() && versions[i].1
    &&& window_step::holds(replaced, at) && window_step::holds(versions[i].0, at)
    &&& !held_before(versions, i, at)
}

/// VISIBLE-SLICES-14: a put or a delete names the image that each instant of its valid time showed before it, and no other.
/// The versions behind the one that settles the walk were replaced nowhere. `versions` holds the older ones, newest first,
/// each with whether it has an image.
fn a_write_names_the_images_it_replaced(versions: &[((i64, i64), bool)], replaced: (i64, i64)) -> (out: Vec<Vec<(i64, i64)>>)
    ensures
        out@.len() <= versions@.len(),
        forall|i: int, at: int| 0 <= i < out@.len() ==> #[trigger] held(out@[i]@, at) == replaces(versions@, replaced, i, at),
        forall|i: int, at: int| out@.len() <= i < versions@.len() ==> !#[trigger] replaces(versions@, replaced, i, at),
{
    let mut prior = PriorSlices::new(replaced);
    let mut out: Vec<Vec<(i64, i64)>> = Vec::new();
    let mut i: usize = 0;
    let mut settled = false;
    while !settled && i < versions.len()
        invariant
            i <= versions@.len(),
            out@.len() == i,
            prior.wf(),
            prior.span() == replaced,
            forall|at: int| #[trigger] prior.taken(at) == (window_step::holds(replaced, at) && held_before(versions@, i as int, at)),
            forall|j: int, at: int| 0 <= j < i ==> #[trigger] held(out@[j]@, at) == replaces(versions@, replaced, j, at),
            settled ==> forall|at: int| window_step::holds(replaced, at) ==> #[trigger] prior.taken(at),
        decreases versions@.len() - i,
    {
        let ghost before = prior;
        let ghost earlier = out@;
        let (valid, shows) = versions[i];
        let slices = prior.take(valid, shows);
        proof {
            assert((valid, shows) == versions@[i as int]);
            assert forall|at: int| #[trigger] held(slices@, at) == replaces(versions@, replaced, i as int, at) by {
                assert(before.taken(at) == (window_step::holds(replaced, at) && held_before(versions@, i as int, at)));
            }
            assert forall|at: int| #[trigger] prior.taken(at)
                == (window_step::holds(replaced, at) && held_before(versions@, i + 1, at)) by {
                assert(before.taken(at) == (window_step::holds(replaced, at) && held_before(versions@, i as int, at)));
                if held_before(versions@, i as int, at) {
                    let j = choose|j: int| 0 <= j < i && window_step::holds((#[trigger] versions@[j]).0, at);
                    assert(window_step::holds(versions@[j].0, at));
                }
                if window_step::holds(valid, at) { assert(window_step::holds(versions@[i as int].0, at)); }
            }
        }
        out.push(slices);
        proof {
            assert forall|j: int, at: int| 0 <= j < i + 1 implies
                #[trigger] held(out@[j]@, at) == replaces(versions@, replaced, j, at) by {
                if j < i {
                    assert(out@[j] == earlier[j]);
                    assert(held(earlier[j]@, at) == replaces(versions@, replaced, j, at));
                } else {
                    assert(out@[j] == slices);
                }
            }
        }
        i += 1;
        settled = prior.settled();
    }
    proof {
        assert forall|k: int, at: int| i <= k < versions@.len() implies !#[trigger] replaces(versions@, replaced, k, at) by {
            if replaces(versions@, replaced, k, at) {
                assert(prior.taken(at));
                let j = choose|j: int| 0 <= j < i && window_step::holds((#[trigger] versions@[j]).0, at);
                assert(window_step::holds(versions@[j].0, at));
            }
        }
    }
    out
}

/// VISIBLE-SLICES-3: one version shows an instant.
proof fn one_version_shows_an_instant(edits: Seq<Edit>, i: int, j: int, at: int)
    requires shown(edits, i, at), shown(edits, j, at),
    ensures i == j,
{
    if i < j { assert(!edits[i].defines(at)); }
    if j < i { assert(!edits[j].defines(at)); }
}

/// VISIBLE-SLICES-4: a run the second look leaves closed holds no version that stands at the cut in any instant between
/// the start found so far and the window, so none that could move the start.
fn a_closed_run_moves_no_start(
    from: i64, window: i64, ended: Option<i64>, cut: i64, least_from: i64, recency: i64, cap: Option<i64>,
) -> (reads: bool)
    requires
        from < window,
        ended matches Some(end) ==> from <= end <= window,
    ensures
        !reads ==> forall|version: Standing, at: i64|
            recorded(version, least_from, recency) && (match ended { Some(end) => end, None => from }) <= at < window
                ==> !#[trigger] stands(version, at, cut, cap),
{
    match undecided(from, window, ended) {
        None => false,
        Some(start) => {
            let floor = if start < cut { start } else { cut };
            may_stand(least_from, recency, floor, cut, cap)
        }
    }
}

pub open spec fn admitted_by(versions: Seq<(i64, i64, bool, u64)>, cut: u64, count: int, at: int) -> bool {
    exists|i: int| 0 <= i < count && (#[trigger] versions[i]).3 <= cut && defined_by(versions[i], at)
}

/// VISIBLE-SLICES-5: a read that takes a key's versions newest first, passes over those above its cut and stops once the
/// window is settled keeps the newest version of every instant of the window, as a page says it.
fn a_settled_read_keeps_the_newest(versions: &[(i64, i64, bool, u64)], cut: u64, from: i64, to: i64) -> (count: usize)
    ensures
        count <= versions@.len(),
        keeps_newest(versions@, cut, |i: int| i < count, from as int, to as int),
{
    let mut timeline = Timeline::new();
    let mut count: usize = 0;
    let mut settled = timeline.settled(from, to);
    while !settled && count < versions.len()
        invariant
            count <= versions@.len(),
            timeline.wf(),
            forall|at: int| #[trigger] timeline.taken(at) == admitted_by(versions@, cut, count as int, at),
            settled ==> forall|at: int| from <= at < to ==> #[trigger] timeline.taken(at),
        decreases versions@.len() - count,
    {
        let version = versions[count];
        let ghost before = timeline;
        if version.3 <= cut {
            let _ = timeline.take(Edit { lo: version.0, hi: version.1, shows: false, erases: version.2 });
        }
        proof {
            assert(version == versions@[count as int]);
            assert forall|at: int| #[trigger] timeline.taken(at) == admitted_by(versions@, cut, count + 1, at) by {
                assert(before.taken(at) == admitted_by(versions@, cut, count as int, at));
                if admitted_by(versions@, cut, count as int, at) {
                    let i = choose|i: int| 0 <= i < count && (#[trigger] versions@[i]).3 <= cut && defined_by(versions@[i], at);
                    assert(versions@[i].3 <= cut && defined_by(versions@[i], at));
                }
                if version.3 <= cut && defined_by(version, at) {
                    assert(versions@[count as int].3 <= cut && defined_by(versions@[count as int], at));
                }
            }
        }
        settled = timeline.settled(from, to);
        count += 1;
    }
    proof {
        assert forall|index: int, at: int| from <= at && at < to && #[trigger] newest(versions@, cut, index, at)
            implies index < count by {
            if index >= count {
                assert(timeline.taken(at));
                assert(admitted_by(versions@, cut, count as int, at));
                let i = choose|i: int| 0 <= i < count && (#[trigger] versions@[i]).3 <= cut && defined_by(versions@[i], at);
                assert(!defined_by(versions@[i], at));
            }
        }
    }
    count
}

/// VISIBLE-SLICES-6: the closure of a window decides every slice the window shows, with its whole extent, whatever the
/// versions left out hold. `window_closure` takes these steps over an index that answers as `latest_end` and
/// `earliest_start` do.
fn a_closure_decides_the_window(history: &[(i64, i64)], from: i64, to: i64) -> (out: Vec<usize>)
    requires from < to,
    ensures closed(history@, out@, from as int, to as int),
{
    let found = window_step::meeting(history, from, to);
    let (before, after) = window_step::edges(&found, from, to);
    let ghost sides = (before, after);
    let start = match before {
        Some(edge) => window_step::latest_end(history, edge.position, edge.from, edge.to),
        None => None,
    };
    let end = match after {
        Some(edge) => window_step::earliest_start(history, edge.position, edge.from, edge.to),
        None => None,
    };
    proof {
        assert(listed(found@, history@, from as int, to as int));
        assert(crossed(history@, sides.0, sides.1, from as int, to as int));
        assert(bounded(history@, start, end, from as int, to as int));
    }
    window_step::kept(&found, start, end, from, to)
}

/// VISIBLE-SLICES-7: so the versions of a closure read are the newest of every instant of the window, as a page says it.
/// `spans` are the valid times the reader gives them (`by_valid`): an erase holds every instant.
proof fn a_closure_keeps_the_newest(
    versions: Seq<(i64, i64, bool, u64)>, spans: Seq<(i64, i64)>, cut: u64, kept: Seq<usize>, from: i64, to: i64,
)
    requires
        spans.len() == versions.len(), versions.len() <= usize::MAX,
        forall|i: int| 0 <= i < versions.len() ==> (#[trigger] versions[i]).3 <= cut
            && spans[i] == (if versions[i].2 { (i64::MIN, i64::MAX) } else { (versions[i].0, versions[i].1) }),
        closed(spans, kept, from as int, to as int),
    ensures keeps_newest(versions, cut, |i: int| kept.contains(i as usize), from as int, to as int),
{
    assert forall|index: int, at: int| from <= at && at < to && #[trigger] newest(versions, cut, index, at)
        implies kept.contains(index as usize) by {
        assert(versions[index].3 <= cut);
        assert forall|newer: int| 0 <= newer < index implies !window_step::holds(#[trigger] spans[newer], at) by {
            assert(versions[newer].3 <= cut);
        }
        assert(window_step::newest(spans, (index as usize) as int, at));
    }
}

/// The versions after an erase of those `erased` names. Each keeps its slice and shows nothing there.
pub open spec fn masked(edits: Seq<Edit>, erased: spec_fn(int) -> bool) -> Seq<Edit> {
    Seq::new(edits.len(), |i: int| Edit { shows: edits[i].shows && !erased(i), ..edits[i] })
}

/// VISIBLE-SLICES-8: an erase refunds each slice of a version it names that is visible before it, and that slice alone
/// stops being visible. Nothing older shows through, and a second erase of the version finds no slice of it
/// (`RTDB.Erase.SliceRefund`).
proof fn an_erase_ends_exactly_the_slices_it_refunds(edits: Seq<Edit>, erased: spec_fn(int) -> bool)
    ensures
        forall|i: int, at: int| #[trigger] shown(masked(edits, erased), i, at) == (shown(edits, i, at) && !erased(i)),
{
    let after = masked(edits, erased);
    assert forall|i: int, at: int| #[trigger] shown(after, i, at) == (shown(edits, i, at) && !erased(i)) by {
        assert forall|j: int| 0 <= j < edits.len() implies (#[trigger] after[j]).defines(at) == edits[j].defines(at) by {}
        if shown(after, i, at) {
            assert forall|newer: int| 0 <= newer < i implies !(#[trigger] edits[newer]).defines(at) by {
                assert(!after[newer].defines(at));
            }
        }
        if shown(edits, i, at) {
            assert forall|newer: int| 0 <= newer < i implies !(#[trigger] after[newer]).defines(at) by {
                assert(!edits[newer].defines(at));
            }
        }
    }
}

/// The rank of a version is its recorded time, then its transaction, then its ordinal. `x` ranks above `y`.
// lean-link: slice_winner = RTDB.Core.Temporal.Outranks
pub open spec fn outranks(x: (i64, nat, nat), y: (i64, nat, nat)) -> bool {
    y.0 < x.0 || (y.0 == x.0 && (y.1 < x.1 || (y.1 == x.1 && y.2 < x.2)))
}

/// The version at `index` ranks above every other version that defines the instant. Only pieces of one write share a
/// rank, and of those the first listed wins.
// lean-link: slice_winner = RTDB.Core.Temporal.Wins
pub open spec fn wins(ranks: Seq<(i64, nat, nat)>, defines: spec_fn(int) -> bool, index: int) -> bool {
    &&& 0 <= index && index < ranks.len()
    &&& defines(index)
    &&& forall|other: int| 0 <= other && other < ranks.len() && #[trigger] defines(other) && other != index
            ==> outranks(ranks[index], ranks[other]) || (!outranks(ranks[other], ranks[index]) && index < other)
}

spec fn rank(key: event_order::Key) -> (i64, nat, nat) { (key.0.0, key.1.0 as nat, key.1.1 as nat) }

spec fn ranks(keys: Seq<event_order::Key>) -> Seq<(i64, nat, nat)> {
    Seq::new(keys.len(), |i: int| rank(keys[i]))
}

/// The order every reader sorts a row's versions into before it folds them.
spec fn newest_first(ranks: Seq<(i64, nat, nat)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ranks.len() ==> !outranks(#[trigger] ranks[j], #[trigger] ranks[i])
}

spec fn definers(edits: Seq<Edit>, at: int) -> spec_fn(int) -> bool { |i: int| edits[i].defines(at) }

/// VISIBLE-SLICES-9: over versions sorted by `EventHeader::precedence`, the version an instant shows is the one of the
/// greatest recorded time, then transaction, then ordinal. A version the reader may not see still wins its instants.
proof fn the_first_definer_wins(ranks: Seq<(i64, nat, nat)>, edits: Seq<Edit>, i: int, at: int)
    requires ranks.len() == edits.len(), newest_first(ranks),
    ensures
        shown(edits, i, at)
            == (0 <= i < edits.len() && edits[i].shows && !edits[i].erases && wins(ranks, definers(edits, at), i)),
{
    let defines = definers(edits, at);
    if shown(edits, i, at) {
        assert(defines(i));
        assert forall|other: int| 0 <= other && other < ranks.len() && #[trigger] defines(other) && other != i
            implies outranks(ranks[i], ranks[other]) || (!outranks(ranks[other], ranks[i]) && i < other) by {
            if other < i { assert(!edits[other].defines(at)); } else { assert(!outranks(ranks[other], ranks[i])); }
        }
    }
    if wins(ranks, defines, i) {
        assert(defines(i));
        assert forall|newer: int| 0 <= newer < i implies !(#[trigger] edits[newer]).defines(at) by {
            if edits[newer].defines(at) {
                assert(defines(newer));
                assert(!outranks(ranks[i], ranks[newer]));
            }
        }
    }
}

/// VISIBLE-SLICES-9 of the production fold: the slices `Timeline::take` answers for a version are the instants where it
/// wins. `keys` are the versions' sort keys.
fn a_row_shows_its_winners(keys: Ghost<Seq<event_order::Key>>, edits: Vec<Edit>) -> (out: Vec<Vec<(i64, i64)>>)
    requires keys@.len() == edits@.len(), newest_first(ranks(keys@)),
    ensures
        out@.len() == edits@.len(),
        forall|i: int, at: int| 0 <= i < edits@.len() ==> #[trigger] held(out@[i]@, at)
            == (edits@[i].shows && !edits@[i].erases && wins(ranks(keys@), definers(edits@, at), i)),
{
    let ghost versions = edits@;
    let out = a_row_shows_its_timeline(edits);
    proof {
        assert forall|i: int, at: int| 0 <= i < versions.len() implies #[trigger] held(out@[i]@, at)
            == (versions[i].shows && !versions[i].erases && wins(ranks(keys@), definers(versions, at), i)) by {
            the_first_definer_wins(ranks(keys@), versions, i, at);
        }
    }
    out
}

/// VISIBLE-SLICES-10: `VisibleHistory::insert` places a version before the first one it ranks above, so the versions it
/// holds stay newest first in whatever order a read's sources offer them.
#[verifier::spinoff_prover]
proof fn an_insertion_keeps_the_newest_first(held: Seq<(i64, nat, nat)>, at: int, new: (i64, nat, nat))
    requires
        newest_first(held),
        0 <= at <= held.len(),
        forall|i: int| 0 <= i < at ==> !outranks(new, #[trigger] held[i]),
        forall|i: int| at <= i < held.len() ==> outranks(new, #[trigger] held[i]),
    ensures newest_first(held.insert(at, new)),
{
    let after = held.insert(at, new);
    held.insert_ensures(at, new);
    assert forall|i: int, j: int| 0 <= i < j < after.len() implies !outranks(#[trigger] after[j], #[trigger] after[i]) by {
        if i == at {
            assert(after[j] == held[j - 1]);
        } else if j == at {
            assert(after[i] == held[i]);
        } else {
            let x = if i < at { i } else { i - 1 };
            let y = if j < at { j } else { j - 1 };
            assert(after[i] == held[x]);
            assert(after[j] == held[y]);
        }
    }
}

/// The sort key production computes ranks a version by its header: the time, then a transaction above every write that
/// has none, then the ordinal, which is the commit's own index where there is no transaction.
fn a_sort_key_ranks_its_header(system: super::timestamp::Timestamp, position: Option<(i64, u64)>, commit: u32) {
    let key = event_order::precedence(system, position, commit);
    assert(rank(key) == match position {
        None => (system.0, 0nat, commit as nat),
        Some((transaction, ordinal)) => (system.0, (transaction - i64::MIN + 1) as nat, ordinal as nat),
    });
}

/// What a history holds of the versions its sources have offered so far, in whatever order.
pub(crate) open spec fn holds_of(offered: spec_fn(Offer) -> bool, held: Seq<Offer>, settled: bool, from: int, to: int) -> bool {
    &&& descends(held)
    &&& settled ==> held.len() > 0 && covers(held, from, to)
    &&& forall|seen: Offer| #[trigger] held.contains(seen) ==> offered(seen)
    &&& forall|seen: Offer| #[trigger] offered(seen) ==> held.contains(seen) || spare(held, settled, seen)
}

/// VISIBLE-SLICES-11: taking the next version keeps that, whichever version it is.
proof fn a_gathered_version_loses_none(
    offered: spec_fn(Offer) -> bool, held: Seq<Offer>, settled: bool, offer: Offer, next: Seq<Offer>, now: bool, from: int, to: int,
)
    requires holds_of(offered, held, settled, from, to), !spare(held, settled, offer), gathers(held, offer, next, now, from, to),
    ensures holds_of(|seen: Offer| seen == offer || offered(seen), next, now, from, to),
{
    if held.contains(offer) {
        assert(next.contains(offer) || spare(next, now, offer));
    } else {
        assert(next.contains(offer) || spare(next, now, offer));
    }
    if next.contains(offer) {
        let i = choose|i: int| 0 <= i < next.len() && next[i] == offer;
        assert(next.len() > 0);
    }
    assert forall|seen: Offer| seen == offer || #[trigger] offered(seen) implies next.contains(seen) || spare(next, now, seen) by {
        if seen != offer && !held.contains(seen) {
            // The history was settled, so it still is, and its last version is no older than before.
            let last = held.last();
            assert(spare(held, settled, seen));
            assert(held[held.len() - 1] == last && held.contains(last));
            if !now {
                assert forall|at: int| from <= at < to implies #[trigger] defined(next, next.len() as int, at) by {
                    assert(defined(held, held.len() as int, at));
                    let i = choose|i: int| 0 <= i < held.len() && (#[trigger] held[i]).defines(at);
                    assert(held.contains(held[i]));
                    let j = choose|j: int| 0 <= j < next.len() && next[j] == held[i];
                    assert(next[j].defines(at));
                }
                assert(covers(next, from, to));
            }
            let end = next.last();
            assert(next[next.len() - 1] == end && next.contains(end));
            if end != offer {
                let i = choose|i: int| 0 <= i < held.len() && held[i] == end;
                if i < held.len() - 1 { assert(!held[held.len() - 1].newer(held[i])); }
            }
            assert(!last.newer(end));
            assert(!seen.newer(end));
        }
    }
}

/// VISIBLE-SLICES-12: so does leaving out a version the history does not want, or every version of a page it leaves
/// unread. `newest` bounds the system times of the page.
fn a_version_left_out_is_spare(
    Ghost(offered): Ghost<spec_fn(Offer) -> bool>, Ghost(held): Ghost<Seq<Offer>>, last: Option<Offer>, settled: bool,
    offer: Offer, newest: Option<i64>, from: i64, to: i64,
) -> (out: (bool, bool))
    requires
        holds_of(offered, held, settled, from as int, to as int),
        last == (if held.len() > 0 { Some(held.last()) } else { None }),
        newest matches Some(newest) ==> offer.order.0 <= newest,
    ensures
        !out.0 || !out.1 ==> holds_of(|seen: Offer| seen == offer || offered(seen), held, settled, from as int, to as int),
{
    let takes = wanted(settled, last, offer);
    let bound = match last { Some(last) => if settled { Some(last.order.0) } else { None }, None => None };
    let reads = page_may_add(bound, newest);
    proof {
        if !reads { assert(held.len() > 0 && settled && !offer.newer(held.last())); }
        if !takes || !reads { assert(spare(held, settled, offer)); }
    }
    (takes, reads)
}

/// The versions that the cut admits, as the history orders them.
pub(crate) open spec fn admitted(versions: Seq<(i64, i64, bool, u64)>, offers: Seq<Offer>, cut: u64) -> spec_fn(Offer) -> bool {
    |seen: Offer| exists|i: int| 0 <= i < offers.len() && versions[i].3 <= cut && #[trigger] offers[i] == seen
}

/// VISIBLE-SLICES-13: when every version of the key that the cut admits was offered, the history holds the newest version
/// of every instant of the window, as a page says it. `offers` are the versions as the history orders them. Versions
/// that share a rank, the pieces of one write, define no common instant.
proof fn a_gathered_history_keeps_the_newest(
    versions: Seq<(i64, i64, bool, u64)>, offers: Seq<Offer>, cut: u64, held: Seq<Offer>, settled: bool, from: int, to: int,
)
    requires
        offers.len() == versions.len(),
        forall|i: int| 0 <= i < versions.len() ==> (#[trigger] offers[i]).lo == versions[i].0 && offers[i].hi == versions[i].1
            && offers[i].erases == versions[i].2,
        forall|i: int, j: int| 0 <= i < j < offers.len() ==> !(#[trigger] offers[j]).newer(#[trigger] offers[i])
            && (offers[i].newer(offers[j]) || forall|at: int| !(#[trigger] offers[i].defines(at) && offers[j].defines(at))),
        holds_of(admitted(versions, offers, cut), held, settled, from, to),
    ensures keeps_newest(versions, cut, |i: int| held.contains(offers[i]), from, to),
{
    let offered = admitted(versions, offers, cut);
    assert forall|index: int, at: int| from <= at && at < to && #[trigger] newest(versions, cut, index, at)
        implies held.contains(offers[index]) by {
        assert(offered(offers[index]));
        if !held.contains(offers[index]) {
            assert(spare(held, settled, offers[index]));
            assert(defined(held, held.len() as int, at));
            let h = choose|h: int| 0 <= h < held.len() && (#[trigger] held[h]).defines(at);
            assert(held.contains(held[h]));
            assert(offered(held[h]));
            let j = choose|j: int| 0 <= j < offers.len() && versions[j].3 <= cut && #[trigger] offers[j] == held[h];
            assert(defined_by(versions[j], at));
            if j < index {
                assert(!defined_by(versions[j], at));
            } else if index < j {
                assert(offers[index].defines(at) && offers[j].defines(at));
                assert(offers[index].newer(offers[j]));
                if h < held.len() - 1 { assert(!held[held.len() - 1].newer(held[h])); }
                assert(offers[index].newer(held.last()));
            }
        }
    }
}

/// The history shows `offer` at the instant: it is the first version held that defines it.
spec fn shows_at(held: Seq<Offer>, at: int, offer: Offer) -> bool {
    exists|i: int| 0 <= i < held.len() && #[trigger] held[i] == offer && offer.defines(at) && !defined(held, i, at)
}

/// Two versions that define a common instant have an order. Only the pieces of one write share a rank, and they define
/// no common instant.
spec fn ranked(offered: spec_fn(Offer) -> bool) -> bool {
    forall|a: Offer, b: Offer, at: int| #![trigger offered(a), offered(b), a.defines(at)]
        offered(a) && offered(b) && a != b && a.defines(at) && b.defines(at) ==> a.newer(b) || b.newer(a)
}

/// The first version of `held` that defines the instant is no older than any offered one that does.
proof fn no_offer_is_newer(
    offered: spec_fn(Offer) -> bool, held: Seq<Offer>, settled: bool, from: int, to: int, at: int, i: int, other: Offer,
)
    requires
        holds_of(offered, held, settled, from, to),
        0 <= i < held.len(), held[i].defines(at), !defined(held, i, at),
        offered(other), other.defines(at),
    ensures !other.newer(held[i]),
{
    if held.contains(other) {
        let j = choose|j: int| 0 <= j < held.len() && held[j] == other;
        if j < i {
            assert(held[j].defines(at));
            assert(defined(held, i, at));
        } else if i < j {
            assert(!held[j].newer(held[i]));
        }
    } else {
        assert(spare(held, settled, other));
        if i < held.len() - 1 { assert(!held[held.len() - 1].newer(held[i])); }
    }
}

/// An offered version that defines an instant of the window leaves the history with a first version that does.
proof fn an_offered_instant_is_held(
    offered: spec_fn(Offer) -> bool, held: Seq<Offer>, settled: bool, from: int, to: int, at: int, other: Offer, count: int,
) -> (i: int)
    requires
        holds_of(offered, held, settled, from, to), from <= at < to, offered(other), other.defines(at),
        0 <= count <= held.len(), !defined(held, count, at),
    ensures count <= i < held.len(), held[i].defines(at), !defined(held, i, at),
    decreases held.len() - count,
{
    if count == held.len() {
        if held.contains(other) {
            let j = choose|j: int| 0 <= j < held.len() && held[j] == other;
            assert(held[j].defines(at));
        } else {
            assert(spare(held, settled, other));
        }
        assert(defined(held, held.len() as int, at));
        count
    } else if held[count].defines(at) {
        count
    } else {
        assert forall|j: int| 0 <= j < count + 1 implies !(#[trigger] held[j]).defines(at) by {
            if j < count && held[j].defines(at) { assert(defined(held, count, at)); }
        }
        an_offered_instant_is_held(offered, held, settled, from, to, at, other, count + 1)
    }
}

/// VISIBLE-SLICES-15: two histories of one row that were offered the same versions show the same version at every instant of
/// the window, or none. The order of the sources, the pages one of them left unread and the other rows of its batch leave
/// no trace. So what a page shows of a row follows from the cut, the reader and the row, and not from its limit or batch.
proof fn two_histories_of_a_row_answer_alike(
    offered: spec_fn(Offer) -> bool, one: (Seq<Offer>, bool), two: (Seq<Offer>, bool), from: int, to: int, at: int, offer: Offer,
)
    requires
        holds_of(offered, one.0, one.1, from, to), holds_of(offered, two.0, two.1, from, to), ranked(offered), from <= at < to,
    ensures shows_at(one.0, at, offer) == shows_at(two.0, at, offer),
{
    if shows_at(one.0, at, offer) { a_history_answers_as_another(offered, one, two, from, to, at, offer); }
    if shows_at(two.0, at, offer) { a_history_answers_as_another(offered, two, one, from, to, at, offer); }
}

proof fn a_history_answers_as_another(
    offered: spec_fn(Offer) -> bool, one: (Seq<Offer>, bool), two: (Seq<Offer>, bool), from: int, to: int, at: int, offer: Offer,
)
    requires
        holds_of(offered, one.0, one.1, from, to), holds_of(offered, two.0, two.1, from, to), ranked(offered), from <= at < to,
        shows_at(one.0, at, offer),
    ensures shows_at(two.0, at, offer),
{
    let i = choose|i: int| 0 <= i < one.0.len() && #[trigger] one.0[i] == offer && offer.defines(at) && !defined(one.0, i, at);
    assert(one.0.contains(one.0[i]));
    assert(offered(offer));
    assert(!defined(two.0, 0, at));
    let k = an_offered_instant_is_held(offered, two.0, two.1, from, to, at, offer, 0);
    let found = two.0[k];
    assert(two.0.contains(two.0[k]));
    assert(offered(found));
    no_offer_is_newer(offered, one.0, one.1, from, to, at, i, found);
    no_offer_is_newer(offered, two.0, two.1, from, to, at, k, offer);
    assert(found == offer);
}

// LAW: the newest of the erases shown covers each of them, in whatever order they came.
pub fn the_newest_event_covers_each_that_was_shown(
    seen: crate::event_order::NewestEvent, first: crate::event_order::Key, second: crate::event_order::Key,
) {
    let seen = seen.shown(first).shown(second);
    let covers_first = seen.covers(first);
    let covers_second = seen.covers(second);
    assert(covers_first && covers_second);
}

/// VISIBLE-SLICES-16: the parts that a scan asks for one by one, each from the end of the last, are all that no newer version
/// defines, and nothing else.
fn the_parts_come_one_by_one(covered: &ValidCoverage, lo: i64, hi: i64) -> (out: Vec<(i64, i64)>)
    requires covered.wf(),
    ensures forall|at: int| #[trigger] held(out@, at) == (lo <= at < hi && !covered.defines(at)),
{
    let mut out: Vec<(i64, i64)> = Vec::new();
    let mut from = lo;
    while from < hi
        invariant
            covered.wf(),
            lo <= from,
            forall|at: int| #[trigger] held(out@, at) == (lo <= at < from && at < hi && !covered.defines(at)),
        decreases hi - from,
    {
        match covered.first_uncovered(from, hi) {
            Some(part) => {
                proof {
                    pushed(out@, part);
                    assert forall|at: int| #[trigger] inside(part, at) == (from <= at < part.1 && !covered.defines(at)) by {
                        let _ = covered.defines(at);
                    }
                }
                out.push(part);
                from = part.1;
            }
            None => { from = hi; }
        }
    }
    out
}

}
