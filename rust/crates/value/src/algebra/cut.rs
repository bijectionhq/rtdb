//! The one bisection: where a test stops holding along a slice.
//!
//! Every ordered lookup here is a cut. A lookup by version, address, start or identity asks how many leading items
//! still pass a test, and an ordered slice passes it on a prefix. [`partition_point`] finds that prefix.
//!
//! The search needs no order to be safe. It always ends beside a boundary: the item before it passes and the item at it
//! fails. On items that [`descends`] admits there is one boundary (`one_cut`), and that is the whole answer. A reader of
//! untrusted bytes can therefore search first and check the one interval it found.
//!
//! Rows that no slice holds are searched by place: [`partition_places`] cuts the places `from..to` themselves, and the
//! owner's test reads what stands at each.
//!
//! Lean `RTDB.Algebra.Cut` states the same laws.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What a test decides about an item.
pub type Test<T> = spec_fn(T) -> bool;

/// `test` answers as `passes` does on every item.
pub open spec fn tests<T, P: Fn(&T) -> bool>(test: P, passes: Test<T>) -> bool {
    forall|item: &T, held: bool| #[trigger] call_ensures(test, (item,), held) ==> held == passes(*item)
}

/// `test` answers as `passes` does whenever it succeeds.
pub open spec fn tries<T, E, P: Fn(&T) -> Result<bool, E>>(test: P, passes: Test<T>) -> bool {
    forall|item: &T, held: Result<bool, E>| #[trigger] call_ensures(test, (item,), held) && held is Ok
        ==> held->Ok_0 == passes(*item)
}

/// `test` answers as `passes` does on every place.
pub open spec fn tests_places<P: Fn(usize) -> bool>(test: P, passes: Test<usize>) -> bool {
    forall|place: usize, held: bool| #[trigger] call_ensures(test, (place,), held) ==> held == passes(place)
}

/// `test` answers as `passes` does on every place it reads.
pub open spec fn tries_places<E, P: Fn(usize) -> Result<bool, E>>(test: P, passes: Test<usize>) -> bool {
    forall|place: usize, held: Result<bool, E>| #[trigger] call_ensures(test, (place,), held) && held is Ok
        ==> held->Ok_0 == passes(place)
}

/// An item that passes has only passing items before it.
pub open spec fn descends<T>(items: Seq<T>, passes: Test<T>, from: int, to: int) -> bool {
    forall|i: int, j: int| from <= i < j < to && passes(#[trigger] items[j]) ==> passes(#[trigger] items[i])
}

/// The item before `at` passes and the item at `at` does not.
pub open spec fn boundary<T>(items: Seq<T>, passes: Test<T>, from: int, at: int, to: int) -> bool {
    &&& from <= at <= to
    &&& from < at ==> passes(items[at - 1])
    &&& at < to ==> !passes(items[at])
}

/// Exactly the items before `at` pass.
pub open spec fn cut<T>(items: Seq<T>, passes: Test<T>, from: int, at: int, to: int) -> bool {
    &&& from <= at <= to
    &&& forall|i: int| from <= i < at ==> passes(#[trigger] items[i])
    &&& forall|i: int| at <= i < to ==> !passes(#[trigger] items[i])
}

/// The places before `to`, as the items of a search by place.
pub open spec fn places(to: int) -> Seq<usize> {
    Seq::new(to as nat, |i: int| i as usize)
}

/// On ordered items a boundary is the cut.
pub proof fn boundary_cuts<T>(items: Seq<T>, passes: Test<T>, from: int, at: int, to: int)
    requires descends(items, passes, from, to), boundary(items, passes, from, at, to),
    ensures cut(items, passes, from, at, to),
{
    assert forall|i: int| from <= i < at implies passes(#[trigger] items[i]) by {
        if i < at - 1 { assert(passes(items[at - 1])); }
    }
    assert forall|i: int| at <= i < to implies !passes(#[trigger] items[i]) by {
        if at < i && passes(items[i]) { assert(passes(items[at])); }
    }
}

/// There is one cut, so the way it was searched decides nothing.
pub proof fn one_cut<T>(items: Seq<T>, passes: Test<T>, from: int, a: int, b: int, to: int)
    requires cut(items, passes, from, a, to), cut(items, passes, from, b, to),
    ensures a == b,
{
    if a < b { assert(passes(items[a])); }
    if b < a { assert(passes(items[b])); }
}

/// A slice that a test cuts is ordered for it.
pub proof fn a_cut_descends<T>(items: Seq<T>, passes: Test<T>, from: int, at: int, to: int)
    requires cut(items, passes, from, at, to),
    ensures descends(items, passes, from, to),
{
}

/// A weaker test passes at least as far: a cut never falls when its bound rises.
pub proof fn cuts_rise<T>(items: Seq<T>, narrow: Test<T>, wide: Test<T>, from: int, a: int, b: int, to: int)
    requires
        cut(items, narrow, from, a, to), cut(items, wide, from, b, to),
        forall|item: T| #[trigger] narrow(item) ==> wide(item),
    ensures a <= b,
{
    if b < a { assert(narrow(items[b])); }
}

/// The last item of a narrow cut lies inside every wider one. So a read that sees any item before it sees that item too.
pub proof fn the_last_is_seen<T>(items: Seq<T>, narrow: Test<T>, wide: Test<T>, a: int, b: int)
    requires
        cut(items, narrow, 0, a, items.len() as int), cut(items, wide, 0, b, items.len() as int),
        forall|item: T| #[trigger] narrow(item) ==> wide(item),
    ensures 0 < a ==> a - 1 < b,
{
    cuts_rise(items, narrow, wide, 0, a, b, items.len() as int);
}

#[verifier::spinoff_prover]
proof fn pages_filter<T>(items: Seq<T>, passes: Test<T>, at: int)
    requires cut(items, passes, 0, at, items.len() as int),
    ensures items.filter(passes) == items.take(at),
    decreases items.len(),
{
    reveal_with_fuel(Seq::filter, 1);
    if items.len() > 0 {
        let rest = items.drop_last();
        let last = items.len() - 1;
        if at == items.len() {
            assert(passes(items[last]));
            pages_filter(rest, passes, last);
            assert(rest.take(last) =~= rest);
            assert(items.take(at) =~= rest.push(items[last]));
        } else {
            assert(!passes(items[last]));
            pages_filter(rest, passes, at);
            assert(rest.take(at) =~= items.take(at));
        }
    } else {
        assert(items.filter(passes) =~= items.take(at));
    }
}

/// A page that stops at a cut and the page that starts there hold every item once.
#[verifier::spinoff_prover]
pub proof fn pages_join<T>(items: Seq<T>, passes: Test<T>, at: int)
    requires cut(items, passes, 0, at, items.len() as int),
    ensures
        items.take(at) + items.skip(at) == items,
        items.filter(passes) == items.take(at),
{
    pages_filter(items, passes, at);
    assert(items.take(at) + items.skip(at) =~= items);
}

}

/// The boundary of `test` in `items[from..to]`: how far it passes, on items that [`descends`] admits.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(at =>
    with Ghost(passes): Ghost<Test<T>>
    requires
        from <= to <= items@.len(),
        forall|item: &T| #[trigger] call_requires(test, (item,)),
    ensures
        from <= at <= to,
        tests(test, passes) ==> {
            &&& boundary(items@, passes, from as int, at as int, to as int)
            &&& descends(items@, passes, from as int, to as int) ==> cut(items@, passes, from as int, at as int, to as int)
        },
        forall|other: Test<T>| #[trigger] tests(test, other) ==> {
            &&& boundary(items@, other, from as int, at as int, to as int)
            &&& descends(items@, other, from as int, to as int) ==> cut(items@, other, from as int, at as int, to as int)
        },
))]
pub fn partition_within<T, P: Fn(&T) -> bool>(items: &[T], from: usize, to: usize, test: P) -> usize {
    let mut low = from;
    let mut high = to;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= low <= high <= to <= items@.len(),
            forall|item: &T| #[trigger] call_requires(test, (item,)),
            forall|other: Test<T>| #[trigger] tests(test, other) ==> {
                &&& (from < low ==> other(items@[low - 1]))
                &&& (high < to ==> !other(items@[high as int]))
            },
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        if test(&items[middle]) { low = middle + 1; } else { high = middle; }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: Test<T>| #[trigger] tests(test, other) implies {
            &&& boundary(items@, other, from as int, low as int, to as int)
            &&& descends(items@, other, from as int, to as int) ==> cut(items@, other, from as int, low as int, to as int)
        } by {
            if descends(items@, other, from as int, to as int) {
                boundary_cuts(items@, other, from as int, low as int, to as int);
            }
        }
        if tests(test, passes) && descends(items@, passes, from as int, to as int) {
            boundary_cuts(items@, passes, from as int, low as int, to as int);
        }
    }
    low
}

/// [`partition_within`] the whole slice.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(at =>
    with Ghost(passes): Ghost<Test<T>>
    requires
        forall|item: &T| #[trigger] call_requires(test, (item,)),
    ensures
        at <= items@.len(),
        tests(test, passes) ==> {
            &&& boundary(items@, passes, 0, at as int, items@.len() as int)
            &&& descends(items@, passes, 0, items@.len() as int) ==> cut(items@, passes, 0, at as int, items@.len() as int)
        },
        forall|other: Test<T>| #[trigger] tests(test, other) ==> {
            &&& boundary(items@, other, 0, at as int, items@.len() as int)
            &&& descends(items@, other, 0, items@.len() as int) ==> cut(items@, other, 0, at as int, items@.len() as int)
        },
))]
pub fn partition_point<T, P: Fn(&T) -> bool>(items: &[T], test: P) -> usize {
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(passes) }
    let at = partition_within(items, 0, items.len(), test);
    at
}

/// How many leading items the item after them can stand for: every item that passes but the last. A history that is folded
/// below a floor folds these into the next one, and no read at the floor or above it can tell (`the_last_is_seen`).
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|item: &T| #[trigger] call_requires(test, (item,)),
    ensures
        out <= items@.len(),
        forall|passes: Test<T>| #[trigger] tests(test, passes) && descends(items@, passes, 0, items@.len() as int) ==> exists|at: int| {
            &&& #[trigger] cut(items@, passes, 0, at, items@.len() as int)
            &&& out as int == if at == 0 { 0 } else { at - 1 }
        },
))]
pub fn superseded<T, P: Fn(&T) -> bool>(items: &[T], test: P) -> usize {
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_item: T| false) }
    let at = partition_point(items, test);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|passes: Test<T>| #[trigger] tests(test, passes) && descends(items@, passes, 0, items@.len() as int)
            implies exists|cut_at: int| {
                &&& #[trigger] cut(items@, passes, 0, cut_at, items@.len() as int)
                &&& (if at == 0 { 0usize } else { (at - 1) as usize }) as int == if cut_at == 0 { 0 } else { cut_at - 1 }
            } by {
            assert(cut(items@, passes, 0, at as int, items@.len() as int));
        }
    }
    if at == 0 { 0 } else { at - 1 }
}

/// [`partition_point`] of a test that reads its item from somewhere that can fail. The first failure ends the search.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(passes): Ghost<Test<T>>
    requires
        forall|item: &T| #[trigger] call_requires(test, (item,)),
    ensures out matches Ok(at) ==> {
        &&& at <= items@.len()
        &&& (tries(test, passes) ==> {
            &&& boundary(items@, passes, 0, at as int, items@.len() as int)
            &&& descends(items@, passes, 0, items@.len() as int) ==> cut(items@, passes, 0, at as int, items@.len() as int)
        })
        &&& forall|other: Test<T>| #[trigger] tries(test, other) ==> {
            &&& boundary(items@, other, 0, at as int, items@.len() as int)
            &&& descends(items@, other, 0, items@.len() as int) ==> cut(items@, other, 0, at as int, items@.len() as int)
        }
    },
))]
pub fn try_partition_point<T, E, P: Fn(&T) -> Result<bool, E>>(items: &[T], test: P) -> Result<usize, E> {
    let mut low = 0;
    let mut high = items.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high <= items@.len(),
            forall|item: &T| #[trigger] call_requires(test, (item,)),
            forall|other: Test<T>| #[trigger] tries(test, other) ==> {
                &&& (0 < low ==> other(items@[low - 1]))
                &&& (high < items@.len() ==> !other(items@[high as int]))
            },
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        let held = match test(&items[middle]) { Ok(held) => held, Err(error) => return Err(error) };
        if held { low = middle + 1; } else { high = middle; }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: Test<T>| #[trigger] tries(test, other) implies {
            &&& boundary(items@, other, 0, low as int, items@.len() as int)
            &&& descends(items@, other, 0, items@.len() as int) ==> cut(items@, other, 0, low as int, items@.len() as int)
        } by {
            if descends(items@, other, 0, items@.len() as int) {
                boundary_cuts(items@, other, 0, low as int, items@.len() as int);
            }
        }
        if tries(test, passes) && descends(items@, passes, 0, items@.len() as int) {
            boundary_cuts(items@, passes, 0, low as int, items@.len() as int);
        }
    }
    Ok(low)
}

/// The boundary of `test` in the places `from..to`: the first place at which it fails, on places that [`descends`] admits.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(at =>
    with Ghost(passes): Ghost<Test<usize>>
    requires
        from <= to,
        forall|place: usize| from <= place < to ==> #[trigger] call_requires(test, (place,)),
    ensures
        from <= at <= to,
        tests_places(test, passes) ==> {
            &&& boundary(places(to as int), passes, from as int, at as int, to as int)
            &&& descends(places(to as int), passes, from as int, to as int)
                ==> cut(places(to as int), passes, from as int, at as int, to as int)
        },
        forall|other: Test<usize>| #[trigger] tests_places(test, other) ==> {
            &&& boundary(places(to as int), other, from as int, at as int, to as int)
            &&& descends(places(to as int), other, from as int, to as int)
                ==> cut(places(to as int), other, from as int, at as int, to as int)
        },
))]
pub fn partition_places<P: Fn(usize) -> bool>(from: usize, to: usize, test: P) -> usize {
    let mut low = from;
    let mut high = to;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= low <= high <= to,
            forall|place: usize| from <= place < to ==> #[trigger] call_requires(test, (place,)),
            forall|other: Test<usize>| #[trigger] tests_places(test, other) ==> {
                &&& (from < low ==> other((low - 1) as usize))
                &&& (high < to ==> !other(high))
            },
        decreases high - low,
    ))]
    while low < high {
        let place = low + (high - low) / 2;
        if test(place) { low = place + 1; } else { high = place; }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let all = places(to as int);
        if from < low { assert(all[low - 1] == (low - 1) as usize); }
        if low < to { assert(all[low as int] == low); }
        assert forall|other: Test<usize>| #[trigger] tests_places(test, other) implies {
            &&& boundary(all, other, from as int, low as int, to as int)
            &&& descends(all, other, from as int, to as int) ==> cut(all, other, from as int, low as int, to as int)
        } by {
            if descends(all, other, from as int, to as int) {
                boundary_cuts(all, other, from as int, low as int, to as int);
            }
        }
        if tests_places(test, passes) && descends(all, passes, from as int, to as int) {
            boundary_cuts(all, passes, from as int, low as int, to as int);
        }
    }
    low
}

/// [`partition_places`] of a test that can fail to read a place. The first failure ends the search.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(passes): Ghost<Test<usize>>
    requires
        from <= to,
        forall|place: usize| from <= place < to ==> #[trigger] call_requires(test, (place,)),
    ensures out matches Ok(at) ==> {
        &&& from <= at <= to
        &&& (tries_places(test, passes) ==> {
            &&& boundary(places(to as int), passes, from as int, at as int, to as int)
            &&& descends(places(to as int), passes, from as int, to as int)
                ==> cut(places(to as int), passes, from as int, at as int, to as int)
        })
        &&& forall|other: Test<usize>| #[trigger] tries_places(test, other) ==> {
            &&& boundary(places(to as int), other, from as int, at as int, to as int)
            &&& descends(places(to as int), other, from as int, to as int)
                ==> cut(places(to as int), other, from as int, at as int, to as int)
        }
    },
))]
pub fn try_partition_places<E, P: Fn(usize) -> Result<bool, E>>(from: usize, to: usize, test: P) -> Result<usize, E> {
    let mut low = from;
    let mut high = to;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= low <= high <= to,
            forall|place: usize| from <= place < to ==> #[trigger] call_requires(test, (place,)),
            forall|other: Test<usize>| #[trigger] tries_places(test, other) ==> {
                &&& (from < low ==> other((low - 1) as usize))
                &&& (high < to ==> !other(high))
            },
        decreases high - low,
    ))]
    while low < high {
        let place = low + (high - low) / 2;
        let below = match test(place) { Ok(below) => below, Err(error) => return Err(error) };
        if below { low = place + 1; } else { high = place; }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let all = places(to as int);
        if from < low { assert(all[low - 1] == (low - 1) as usize); }
        if low < to { assert(all[low as int] == low); }
        assert forall|other: Test<usize>| #[trigger] tries_places(test, other) implies {
            &&& boundary(all, other, from as int, low as int, to as int)
            &&& descends(all, other, from as int, to as int) ==> cut(all, other, from as int, low as int, to as int)
        } by {
            if descends(all, other, from as int, to as int) {
                boundary_cuts(all, other, from as int, low as int, to as int);
            }
        }
        if tries_places(test, passes) && descends(all, passes, from as int, to as int) {
            boundary_cuts(all, passes, from as int, low as int, to as int);
        }
    }
    Ok(low)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_search_counts_the_items_that_pass() {
        for length in 0..9usize {
            let items: Vec<usize> = (0..length).map(|i| i / 2).collect();
            for bound in 0..6 {
                let expected = items.iter().filter(|item| **item < bound).count();
                assert_eq!(partition_point(&items, |item| *item < bound), expected);
                assert_eq!(try_partition_point(&items, |item| Ok::<_, ()>(*item < bound)), Ok(expected));
                for from in 0..=length {
                    assert_eq!(partition_within(&items, from, length, |item| *item < bound), expected.max(from));
                }
            }
        }
    }

    #[test]
    fn the_last_item_below_a_floor_stands_for_the_ones_before_it() {
        let below = |floor: u64| superseded(&[10, 20, 20, 30], |at| *at < floor);
        assert_eq!([10, 11, 20, 21, 30, 31].map(below), [0, 0, 0, 2, 2, 3]);
        assert_eq!(superseded(&[], |_: &u64| true), 0);
    }

    #[test]
    fn a_search_by_place_reads_only_the_places_it_is_given() {
        for to in 0..9usize {
            for from in 0..=to {
                for stop in 0..10usize {
                    let expected = stop.clamp(from, to);
                    let test = |place: usize| { assert!((from..to).contains(&place)); place < stop };
                    assert_eq!(partition_places(from, to, test), expected);
                    assert_eq!(try_partition_places(from, to, |place| Ok::<_, ()>(test(place))), Ok(expected));
                }
            }
        }
        assert_eq!(try_partition_places(0, 3, |_| Err::<bool, _>("unread")), Err("unread"));
    }

    #[test]
    fn a_search_of_unordered_items_ends_beside_a_boundary() {
        for bits in 0..256u32 {
            let items: Vec<bool> = (0..8).map(|i| bits >> i & 1 == 1).collect();
            let at = partition_point(&items, |item| *item);
            assert!(at == 0 || items[at - 1]);
            assert!(at == items.len() || !items[at]);
        }
    }

    #[test]
    fn a_failed_read_ends_the_search() {
        assert_eq!(try_partition_point(&[1, 2, 3], |item| if *item == 2 { Err("unread") } else { Ok(true) }), Err("unread"));
    }
}
