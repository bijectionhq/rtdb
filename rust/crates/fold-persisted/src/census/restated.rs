//! A timeline whose versions are all restated: some are masked, or each is measured again.
//!
//! An erase masks a version at every valid time that it counts at, also at the later ones. A version that the mask leaves
//! out goes on being counted, and one that it misses does not go away. The changes keep their order, and an edge at which
//! nothing changes any more is dropped. The Verus area `timeline_overwrite` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What becomes of a version that starts to count at an instant.
pub(super) type Restating<V> = spec_fn(int, V) -> V;

/// The versions that a mask covers.
pub(super) type Erased<W> = spec_fn(W) -> bool;

/// Each change starts after the one before it.
pub(super) open spec fn rises<V>(changes: Seq<(i64, V)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < changes.len() ==> (#[trigger] changes[i]).0 < (#[trigger] changes[j]).0
}

/// What counts at `at`: the version of the last change up to `at`, or the current one before every change.
#[verifier::opaque]
pub(super) open spec fn counts<V>(current: V, changes: Seq<(i64, V)>, at: int) -> V
    decreases changes.len(),
{
    if changes.len() == 0 {
        current
    } else if changes.last().0 <= at {
        changes.last().1
    } else {
        counts(current, changes.drop_last(), at)
    }
}

/// [`counts`] with the version of each change restated for the start of the change.
#[verifier::opaque]
pub(super) open spec fn restates<V>(current: V, changes: Seq<(i64, V)>, to: Restating<V>, at: int) -> V
    decreases changes.len(),
{
    if changes.len() == 0 {
        current
    } else if changes.last().0 <= at {
        to(changes.last().0 as int, changes.last().1)
    } else {
        restates(current, changes.drop_last(), to, at)
    }
}

/// What is left of a version under a mask that covers the versions of `erased`.
pub(super) open spec fn left<W>(version: Option<W>, erased: Erased<W>) -> Option<W> {
    match version { Some(held) => if erased(held) { None } else { Some(held) }, None => None }
}

/// A mask that is applied to each change is applied to what counts at each instant.
proof fn masks_every_instant<W>(
    current: Option<W>, changes: Seq<(i64, Option<W>)>, erased: Erased<W>, to: Restating<Option<W>>, at: int,
)
    requires forall|i: int| 0 <= i < changes.len() ==> #[trigger] to(changes[i].0 as int, changes[i].1) == left(changes[i].1, erased),
    ensures restates(left(current, erased), changes, to, at) == left(counts(current, changes, at), erased),
    decreases changes.len(),
{
    reveal(counts);
    reveal(restates);
    if changes.len() > 0 {
        if changes.last().0 <= at {
            assert(to(changes[changes.len() - 1].0 as int, changes[changes.len() - 1].1) == left(changes.last().1, erased));
        } else {
            let prefix = changes.drop_last();
            assert forall|i: int| 0 <= i < prefix.len() implies #[trigger] to(prefix[i].0 as int, prefix[i].1) == left(prefix[i].1, erased) by {
                assert(prefix[i] == changes[i]);
            }
            masks_every_instant(current, prefix, erased, to, at);
        }
    }
}

pub(super) closed spec fn total_restate<V, Restate: Fn(i64, V) -> V>(restate: Restate) -> bool {
    &&& forall|start: i64, version: V| #[trigger] call_requires(restate, (start, version))
    &&& forall|start: i64, version: V, a: V, b: V|
        #[trigger] call_ensures(restate, (start, version), a) && #[trigger] call_ensures(restate, (start, version), b) ==> a == b
}

pub(super) closed spec fn to_of<V, Restate: Fn(i64, V) -> V>(restate: Restate) -> Restating<V> {
    |start: int, version: V| choose|new: V| #[trigger] call_ensures(restate, (start as i64, version), new)
}

proof fn total_restate_projects<V, Restate: Fn(i64, V) -> V>(restate: Restate)
    requires total_restate(restate),
    ensures
        forall|start: i64, version: V, new: V| #[trigger] call_ensures(restate, (start, version), new)
            ==> new == to_of(restate)(start as int, version),
{
    assert forall|start: i64, version: V, new: V| #[trigger] call_ensures(restate, (start, version), new)
        implies new == to_of(restate)(start as int, version) by {
        assert(exists|y: V| #[trigger] call_ensures(restate, (start, version), y));
        let c = choose|y: V| #[trigger] call_ensures(restate, (start, version), y);
        assert(call_ensures(restate, (start, version), c));
        assert(to_of(restate)(start as int, version) == c);
    }
}

pub(super) closed spec fn total_covered<W, Covered: Fn(W) -> bool>(covered: Covered) -> bool {
    &&& forall|version: W| #[trigger] call_requires(covered, (version,))
    &&& forall|version: W, a: bool, b: bool|
        #[trigger] call_ensures(covered, (version,), a) && #[trigger] call_ensures(covered, (version,), b) ==> a == b
}

pub(super) closed spec fn erased_of<W, Covered: Fn(W) -> bool>(covered: Covered) -> Erased<W> {
    |version: W| choose|held: bool| #[trigger] call_ensures(covered, (version,), held)
}

proof fn total_covered_projects<W, Covered: Fn(W) -> bool>(covered: Covered)
    requires total_covered(covered),
    ensures
        forall|version: W, held: bool| #[trigger] call_ensures(covered, (version,), held) ==> held == erased_of(covered)(version),
{
    assert forall|version: W, held: bool| #[trigger] call_ensures(covered, (version,), held)
        implies held == erased_of(covered)(version) by {
        assert(exists|y: bool| #[trigger] call_ensures(covered, (version,), y));
        let c = choose|y: bool| #[trigger] call_ensures(covered, (version,), y);
        assert(call_ensures(covered, (version,), c));
        assert(erased_of(covered)(version) == c);
    }
}

}

/// The changes with each version restated for its start, for a timeline whose restated current version is `current`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        rises(changes@),
        total_restate(restate),
        forall|a: V, b: V| #[trigger] call_requires(same, (a, b)),
        forall|a: V, b: V, equal: bool| #[trigger] call_ensures(same, (a, b), equal) ==> equal == (a == b),
    ensures
        rises(out@),
        forall|at: int| #[trigger] counts(current, out@, at) == restates(current, changes@, to_of(restate), at),
        forall|i: int| 0 <= i < changes@.len() ==> #[trigger] call_ensures(restate, (changes@[i].0, changes@[i].1), to_of(restate)(changes@[i].0 as int, changes@[i].1)),
))]
pub(super) fn restated<V: Copy, Restate: Fn(i64, V) -> V, Same: Fn(V, V) -> bool>(
    current: V, changes: &[(i64, V)], restate: Restate, same: Same,
) -> Vec<(i64, V)> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost to = to_of(restate); }
    #[cfg(verus_keep_ghost)]
    proof! { total_restate_projects(restate); }
    let mut out: Vec<(i64, V)> = Vec::new();
    let mut previous = current;
    let mut next = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: int| #[trigger] counts(current, out@, at) == restates(current, changes@.take(0), to, at) by {
            reveal(counts);
            reveal(restates);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= changes@.len(),
            rises(changes@), rises(out@),
            out@.len() == 0 ==> previous == current,
            out@.len() > 0 ==> next > 0 && out@.last().0 <= changes@[next - 1].0 && out@.last().1 == previous,
            forall|at: int| #[trigger] counts(current, out@, at) == restates(current, changes@.take(next as int), to, at),
            forall|i: int| 0 <= i < next ==> #[trigger] call_ensures(restate, (changes@[i].0, changes@[i].1), to(changes@[i].0 as int, changes@[i].1)),
            forall|start: i64, version: V| #[trigger] call_requires(restate, (start, version)),
            forall|start: i64, version: V, new: V| #[trigger] call_ensures(restate, (start, version), new) ==> new == to(start as int, version),
            forall|a: V, b: V| #[trigger] call_requires(same, (a, b)),
            forall|a: V, b: V, equal: bool| #[trigger] call_ensures(same, (a, b), equal) ==> equal == (a == b),
        decreases changes@.len() - next,
    ))]
    while next < changes.len() {
        let (start, version) = changes[next];
        let version = restate(start, version);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = out@; }
        let kept = !same(version, previous);
        if kept {
            out.push((start, version));
            previous = version;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let seen = changes@.take(next as int + 1);
            assert(seen.drop_last() =~= changes@.take(next as int));
            assert(seen.last() == changes@[next as int]);
            if next > 0 { assert(changes@[next - 1].0 < changes@[next as int].0); }
            if kept { assert(out@.drop_last() =~= held); }
            assert forall|at: int| #[trigger] counts(current, out@, at) == restates(current, seen, to, at) by {
                reveal(counts);
                reveal(restates);
                assert(counts(current, held, at) == restates(current, changes@.take(next as int), to, at));
            }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(changes@.take(next as int) =~= changes@); }
    out
}

/// The current version and the changes of a timeline under a mask: what the mask covers counts at no instant, and at every
/// instant at which another version counted, or none, the timeline counts what it did.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        rises(changes@),
        total_covered(covered),
        forall|a: Option<W>, b: Option<W>| #[trigger] call_requires(same, (a, b)),
        forall|a: Option<W>, b: Option<W>, equal: bool| #[trigger] call_ensures(same, (a, b), equal) ==> equal == (a == b),
    ensures
        rises(out.1@),
        forall|at: int| #[trigger] counts(out.0, out.1@, at) == left(counts(current, changes@, at), erased_of(covered)),
))]
pub(super) fn masked<W: Copy, Covered: Fn(W) -> bool, Same: Fn(Option<W>, Option<W>) -> bool>(
    current: Option<W>, changes: &[(i64, Option<W>)], covered: Covered, same: Same,
) -> (Option<W>, Vec<(i64, Option<W>)>) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost erased = erased_of(covered);
        let ghost cleared = |version: Option<W>| left(version, erased);
    }
    #[cfg(verus_keep_ghost)]
    proof! { total_covered_projects(covered); }
    let mask = {
        #[cfg_attr(verus_keep_ghost, verus_spec(new => ensures new == cleared(version)))]
        |_start: i64, version: Option<W>| -> Option<W> {
            match version {
                Some(held) => if covered(held) { None } else { Some(held) },
                None => None,
            }
        }
    };
    let current_left = mask(0, current);
    let out = restated(current_left, changes, mask, same);
    #[cfg(verus_keep_ghost)]
    proof! {
        let to = to_of(mask);
        assert forall|i: int| 0 <= i < changes@.len() implies #[trigger] to(changes@[i].0 as int, changes@[i].1) == left(changes@[i].1, erased) by {
            assert(call_ensures(mask, (changes@[i].0, changes@[i].1), to(changes@[i].0 as int, changes@[i].1)));
        }
        assert forall|at: int| #[trigger] counts(current_left, out@, at) == left(counts(current, changes@, at), erased) by {
            masks_every_instant(current, changes@, erased, to, at);
        }
    }
    (current_left, out)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_mask_hides_a_version_at_every_instant_and_moves_no_other() {
        let same = |a, b| a == b;
        let changes = [(3, Some('b')), (5, Some('a')), (7, None), (9, Some('b')), (11, Some('c'))];
        assert_eq!(masked(Some('a'), &changes, |held| held == 'a', same), (None, vec![(3, Some('b')), (5, None), (9, Some('b')), (11, Some('c'))]));
        assert_eq!(masked(Some('a'), &changes, |held| held == 'b', same), (Some('a'), vec![(3, None), (5, Some('a')), (7, None), (11, Some('c'))]));
        assert_eq!(masked(Some('a'), &changes, |_| false, same), (Some('a'), changes.to_vec()));
        assert_eq!(masked(Some('a'), &changes, |_| true, same), (None, vec![]));
    }

    #[test]
    fn a_restated_version_starts_where_it_did() {
        let changes = [(3, 1), (5, 2), (7, 9)];
        assert_eq!(restated(0, &changes, |start, held| if start < 6 { 0 } else { held }, |a, b| a == b), vec![(7, 9)]);
    }
}
