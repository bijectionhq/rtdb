//! What a list of rows gives once a rule chose from it: no row that the rule chose is missing, and none stands there twice.
//!
//! A chain of iterator steps says nothing in a proof. These functions say it once, each with one contract, and the rule of
//! the caller is the closure that it passes:
//!
//! - [`first`]: the first place that a rule holds at.
//! - [`gather`]: what a rule makes of each place, where it makes something.
//! - [`keep`]: the rows of a list that a rule keeps, in place.
//! - [`matching`]: the rows of an ordered list that match one probe. A join of two lists is this for each row of one of them.
//! - [`push_under`]: one more row under its key. No other key changes.
//! - [`climbs`]: whether each row stands before the next one.
//!
//! `verification/verus/chosen_rows` mounts this file. Its laws say what a caller holds who chose, joined or grouped a list.

#![allow(unexpected_cfgs)]

use std::{cmp::Ordering, collections::BTreeMap, ops::Range};

use crate::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

#[cfg(verus_keep_ghost)]
verus! {

/// Every result the callback can return agrees with this filter.
pub open spec fn filters<T, F: Fn(&T) -> bool>(keeps: F, stays: spec_fn(T) -> bool) -> bool {
    forall|row: &T, said: bool| #[trigger] keeps.ensures((row,), said) ==> said == stays(*row)
}

broadcast use {
    lemma_btree_map_get_mut_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

/// What a rule makes of the row at each place.
pub type Told<U> = spec_fn(int) -> Option<U>;

/// Every possible reply at a visited place agrees with this selection.
pub open spec fn selects<U, F: Fn(usize) -> Option<U>>(choose: F, count: usize, told: Told<U>) -> bool {
    forall|at: usize, said: Option<U>| at < count && #[trigger] choose.ensures((at,), said) ==> said == told(at as int)
}

pub open spec fn produced<U, F: Fn(usize) -> Option<U>>(choose: F, count: usize, row: U) -> bool {
    exists|slot: usize| slot < count && #[trigger] choose.ensures((slot,), Some(row))
}

/// What the rule made of the first `count` places, in their order.
#[verifier::opaque]
pub open spec fn gathered<U>(told: Told<U>, count: int) -> Seq<U>
    decreases count,
{
    if count <= 0 {
        Seq::empty()
    } else {
        match told(count - 1) {
            Some(row) => gathered(told, count - 1).push(row),
            None => gathered(told, count - 1),
        }
    }
}

/// How the row at each place compares with the probe.
pub type Stand = spec_fn(int) -> Ordering;

/// A comparison rule for this probe, restricted to the suffix the search may inspect.
pub open spec fn compares<F: Fn(usize) -> Ordering>(order: F, from: usize, count: usize, stand: Stand) -> bool {
    forall|at: usize, said: Ordering| from <= at < count && #[trigger] order.ensures((at,), said)
        ==> said == stand(at as int)
}

spec fn lower_bound(stand: Stand, from: usize, start: usize, count: usize) -> bool {
    &&& forall|at: int| from <= at < start ==> #[trigger] stand(at) == Ordering::Less
    &&& start < count ==> stand(start as int) != Ordering::Less
}

pub open spec fn rank(said: Ordering) -> int {
    match said { Ordering::Less => 0, Ordering::Equal => 1, Ordering::Greater => 2 }
}

/// No row from `from` on stands before one that comes earlier.
pub open spec fn ascends(stand: Stand, from: int, count: int) -> bool {
    forall|i: int, j: int| from <= i < j < count ==> rank(#[trigger] stand(i)) <= rank(#[trigger] stand(j))
}

/// The keys have a lawful order under which equal keys are one key, and the map was built under it.
pub open spec fn stands<K: Ord, V>(map: &BTreeMap<K, V>) -> bool {
    obeys_cmp::<K>() && obeys_cmp_concrete_eq::<K>() && btree_map_inv(map)
}

/// What a comparison says of the row at `at` and the one before it.
pub open spec fn compared<T, F: Fn(&T, &T) -> bool>(below: F, rows: Seq<T>, at: int, said: bool) -> bool {
    call_ensures(below, (&rows[at - 1], &rows[at]), said)
}

/// The rows under a key.
pub open spec fn under<K, V>(map: Map<K, Vec<V>>, key: K) -> Seq<V> {
    if map.contains_key(key) { map[key]@ } else { Seq::empty() }
}

}

/// The first of `count` places at which `holds`. `None` says that it holds at none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|at: usize| at < count ==> #[trigger] holds.requires((at,)),
    ensures match out {
        Some(found) => found < count && holds.ensures((found,), true)
            && forall|at: usize| at < found ==> #[trigger] holds.ensures((at,), false),
        None => forall|at: usize| at < count ==> #[trigger] holds.ensures((at,), false),
    },
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub fn first<F: Fn(usize) -> bool>(count: usize, holds: F) -> Option<usize> {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= count,
            forall|slot: usize| slot < count ==> #[trigger] holds.requires((slot,)),
            forall|slot: usize| slot < at ==> #[trigger] holds.ensures((slot,), false),
        decreases count - at,
    ))]
    while at < count {
        if holds(at) { return Some(at); }
        at += 1;
    }
    None
}

/// What `choose` makes of each of `count` places, where it makes something, in the order of the places.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|at: usize| at < count ==> #[trigger] choose.requires((at,)),
    ensures
        out@.len() <= count,
        forall|i: int| 0 <= i < out@.len() ==> produced(choose, count, #[trigger] out@[i]),
        forall|told: Told<U>| #[trigger] selects(choose, count, told) ==> out@ == gathered(told, count as int),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub fn gather<U, F: Fn(usize) -> Option<U>>(count: usize, choose: F) -> Vec<U> {
    let mut out = Vec::new();
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|told: Told<U>| #[trigger] selects(choose, count, told) implies
            out@ == gathered(told, 0) by { reveal(gathered); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= count,
            forall|slot: usize| slot < count ==> #[trigger] choose.requires((slot,)),
            out@.len() <= at,
            forall|i: int| 0 <= i < out@.len() ==> produced(choose, count, #[trigger] out@[i]),
            forall|told: Told<U>| #[trigger] selects(choose, count, told) ==> out@ == gathered(told, at as int),
        decreases count - at,
    ))]
    while at < count {
        let selected = choose(at);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|told: Told<U>| #[trigger] selects(choose, count, told) implies
                gathered(told, at + 1) == match selected {
                    Some(row) => out@.push(row),
                    None => out@,
                } by {
                reveal(gathered);
                assert(selected == told(at as int));
            }
            if selected is Some {
                let row = selected->Some_0;
                assert(choose.ensures((at,), Some(row)));
                assert(produced(choose, count, row));
            }
        }
        if let Some(row) = selected { out.push(row); }
        at += 1;
    }
    out
}

/// Leaves in `rows` those that `keeps` holds of, in their order.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires forall|row: &T| #[trigger] keeps.requires((row,)),
    ensures
        final(rows)@.len() <= old(rows)@.len(),
        forall|i: int| 0 <= i < final(rows)@.len() ==> keeps.ensures((&#[trigger] final(rows)@[i],), true),
        forall|stays: spec_fn(T) -> bool| #[trigger] filters(keeps, stays)
            ==> final(rows)@ == old(rows)@.filter(stays),
))]
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the sums in range and every index in bounds.")]
pub fn keep<T, F: Fn(&T) -> bool>(rows: &mut Vec<T>, keeps: F) {
    let mut at = 0;
    let mut kept = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|row: &T| #[trigger] keeps.requires((row,)),
            kept <= at <= rows@.len(),
            rows@.len() == old(rows)@.len(),
            forall|i: int| 0 <= i < kept ==> keeps.ensures((&#[trigger] rows@[i],), true),
            forall|stays: spec_fn(T) -> bool| #[trigger] filters(keeps, stays)
                ==> rows@.take(kept as int) == old(rows)@.take(at as int).filter(stays),
            forall|i: int| at <= i < rows@.len() ==> #[trigger] rows@[i] == old(rows)@[i],
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost held = rows@.take(kept as int);
            let ghost row = rows@[at as int];
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let prefix = old(rows)@.take(at as int);
            assert(old(rows)@.take(at + 1) =~= prefix.push(row));
            assert forall|stays: spec_fn(T) -> bool| #[trigger] filters(keeps, stays) implies
                old(rows)@.take(at + 1).filter(stays) ==
                    (if stays(row) { held.push(row) } else { held }) by {
                prefix.lemma_filter_push(row, stays);
            }
        }
        if keeps(&rows[at]) {
            if kept != at { rows.swap(kept, at); }
            #[cfg(verus_keep_ghost)]
            proof! { assert(rows@.take(kept + 1) =~= held.push(row)); }
            kept += 1;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(old(rows)@.take(at as int) =~= old(rows)@); }
    rows.truncate(kept);
}

/// The places from `from` on whose rows match a probe, in rows that ascend. `order` compares the row at a place with the probe.
///
/// `walks` says how the first match is found: place by place for a probe whose matches begin near `from`, by halves for any
/// other. The answer is the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        from <= count,
        forall|at: usize| from <= at < count ==> #[trigger] order.requires((at,)),
    ensures
        from <= out.start <= out.end <= count,
        forall|stand: Stand| #[trigger] compares(order, from, count, stand) && ascends(stand, from as int, count as int)
            ==> forall|at: int| from <= at < count ==> (out.start <= at < out.end) == (#[trigger] stand(at) == Ordering::Equal),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub fn matching<F: Fn(usize) -> Ordering>(from: usize, count: usize, walks: bool, order: F) -> Range<usize> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = cut::places(count as int);
        let ghost order_g = Ghost(order);
    }
    let start = if walks {
        let reached = {
            #[cfg_attr(verus_keep_ghost, verus_spec(said =>
                requires step < count - from,
                ensures forall|stand: Stand| #[trigger] compares(order_g@, from, count, stand)
                    ==> said == (stand(from + step) != Ordering::Less),
            ))]
            |step: usize| -> bool { !matches!(order(from + step), Ordering::Less) }
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost told = reached; }
        let found = first(count - from, reached);
        let start = match found { Some(steps) => from + steps, None => count };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|stand: Stand| #[trigger] compares(order, from, count, stand)
                implies lower_bound(stand, from, start, count) by {
                assert forall|at: int| from <= at < start implies #[trigger] stand(at) == Ordering::Less by {
                    let step = (at - from) as usize;
                    assert(told.ensures((step,), false));
                    assert(from + step == at);
                }
                if start < count { assert(told.ensures(((start - from) as usize,), true)); }
            }
        }
        start
    } else {
        let below = {
            #[cfg_attr(verus_keep_ghost, verus_spec(said =>
                requires from <= at, at < count,
                ensures forall|stand: Stand| #[trigger] compares(order_g@, from, count, stand)
                    ==> said == (stand(at as int) == Ordering::Less),
            ))]
            |at: usize| -> bool { matches!(order(at), Ordering::Less) }
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost probe = below; }
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(|at: usize| order.ensures((at,), Ordering::Less)) }
        let start = cut::partition_places(from, count, below);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|stand: Stand| #[trigger] compares(order, from, count, stand) && ascends(stand, from as int, count as int)
                implies lower_bound(stand, from, start, count) by {
                let lower: cut::Test<usize> = |at: usize| stand(at as int) == Ordering::Less;
                assert(cut::tests_places(probe, lower));
                assert forall|i: int, j: int| from <= i < j < count && lower(#[trigger] all[j]) implies lower(#[trigger] all[i]) by {
                    assert(all[i] == i as usize && all[j] == j as usize);
                    assert(rank(stand(i)) <= rank(stand(j)));
                }
                assert(cut::descends(all, lower, from as int, count as int));
                assert forall|at: int| from <= at < start implies #[trigger] stand(at) == Ordering::Less by {
                    assert(all[at] == at as usize && lower(all[at]));
                }
                if start < count { assert(all[start as int] == start && !lower(all[start as int])); }
            }
        }
        start
    };
    let through = {
        #[cfg_attr(verus_keep_ghost, verus_spec(said =>
            requires from <= at, at < count,
            ensures forall|stand: Stand| #[trigger] compares(order_g@, from, count, stand)
                ==> said == (stand(at as int) != Ordering::Greater),
        ))]
        |at: usize| -> bool { !matches!(order(at), Ordering::Greater) }
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost probe = through; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| !order.ensures((at,), Ordering::Greater)) }
    let end = cut::partition_places(start, count, through);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|stand: Stand| #[trigger] compares(order, from, count, stand) && ascends(stand, from as int, count as int)
            implies forall|at: int| from <= at < count ==> (start <= at < end) == (#[trigger] stand(at) == Ordering::Equal) by {
            assert(lower_bound(stand, from, start, count));
            let upper: cut::Test<usize> = |at: usize| stand(at as int) != Ordering::Greater;
            assert(cut::tests_places(probe, upper));
            assert forall|i: int, j: int| start <= i < j < count && upper(#[trigger] all[j]) implies upper(#[trigger] all[i]) by {
                assert(all[i] == i as usize && all[j] == j as usize);
                assert(rank(stand(i)) <= rank(stand(j)));
            }
            assert(cut::descends(all, upper, start as int, count as int));
            assert forall|at: int| from <= at < count implies
                (start <= at < end) == (#[trigger] stand(at) == Ordering::Equal) by {
                assert(all[at] == at as usize);
                if start < at { assert(rank(stand(start as int)) <= rank(stand(at))); }
                if start <= at && at < end { assert(upper(all[at])); }
                if end <= at { assert(!upper(all[at])); }
            }
        }
    }
    start..end
}

/// Adds `row` behind the rows under `key`. No other key changes.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    stands(old(map)) ==> {
        &&& stands(final(map))
        &&& under(final(map)@, key) == under(old(map)@, key).push(row)
        &&& final(map)@.dom() == old(map)@.dom().insert(key)
        &&& forall|other: K| other != key ==> #[trigger] under(final(map)@, other) == under(old(map)@, other)
    },
))]
#[allow(clippy::vec_init_then_push, reason = "Verus has no contract for a list written out.")]
pub fn push_under<K: Ord, V>(map: &mut BTreeMap<K, Vec<V>>, key: K, row: V) {
    match map.get_mut(&key) {
        Some(rows) => rows.push(row),
        None => {
            let mut rows = Vec::new();
            rows.push(row);
            map.insert(key, rows);
        },
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if stands(old(map)) {
            assert(under(map@, key) =~= under(old(map)@, key).push(row));
            assert(map@.dom() =~= old(map)@.dom().insert(key));
        }
    }
}

/// Whether `below` holds of each row and the one after it. Under a transitive order each row then stands before every later one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|left: &T, right: &T| #[trigger] call_requires(below, (left, right)),
    ensures
        out ==> forall|at: int| 0 < at < rows@.len() ==> #[trigger] compared(below, rows@, at, true),
        !out ==> exists|at: int| 0 < at < rows@.len() && #[trigger] compared(below, rows@, at, false),
))]
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the sums in range and every index in bounds.")]
pub fn climbs<T, F: Fn(&T, &T) -> bool>(rows: &[T], below: F) -> bool {
    let mut at: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at >= 1,
            forall|left: &T, right: &T| #[trigger] call_requires(below, (left, right)),
            forall|before: int| 0 < before < at && before < rows@.len() ==> #[trigger] compared(below, rows@, before, true),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let said = below(&rows[at - 1], &rows[at]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(compared(below, rows@, at as int, said)); }
        if !said { return false; }
        at += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_climb_where_each_stands_before_the_next() {
        let below = |left: &u8, right: &u8| left < right;
        assert!(climbs(&[], below) && climbs(&[4], below) && climbs(&[1, 2, 9], below));
        assert!(!climbs(&[2, 1], below) && !climbs(&[1, 1], below) && !climbs(&[1, 2, 9, 9], below));
    }

    #[test]
    fn the_first_place_is_found_wherever_it_stands() {
        let open = [false, true, false, true];
        assert_eq!(first(4, |at| open[at]), Some(1));
        assert_eq!(first(4, |at| at == 3), Some(3), "the last place counts too");
        assert_eq!(first(4, |_| false), None);
        assert_eq!(first(0, |_| true), None);
    }

    #[test]
    fn a_choice_loses_no_row_and_tells_none_twice() {
        for chosen in 0_u32..64 {
            let picks = |at: usize| chosen & (1 << at) != 0;
            let expected: Vec<usize> = (0..6).filter(|at| picks(*at)).collect();
            assert_eq!(gather(6, |at| picks(at).then_some(at)), expected);
            let mut rows: Vec<usize> = (0..6).collect();
            keep(&mut rows, |at| picks(*at));
            assert_eq!(rows, expected);
        }
    }

    #[test]
    fn a_choice_keeps_equal_results_from_distinct_places() {
        let answers = [Some(3), None, Some(3), Some(1), None];
        assert_eq!(gather(answers.len(), |at| answers[at]), [3, 3, 1]);
    }

    #[test]
    fn the_rows_that_match_are_one_run_however_it_is_found() {
        let rows = [1, 3, 3, 3, 5, 9, 9];
        for probe in 0..11 {
            let expected: Vec<usize> = (0..rows.len()).filter(|at| rows[*at] == probe).collect();
            for walks in [false, true] {
                for from in 0..=rows.len() {
                    let suffix = expected.iter().copied().filter(|at| *at >= from).collect::<Vec<_>>();
                    assert_eq!(matching(from, rows.len(), walks, |at| rows[at].cmp(&probe)).collect::<Vec<_>>(), suffix);
                }
            }
        }
        for walks in [false, true] { assert_eq!(matching(0, 0, walks, |_| Ordering::Equal), 0..0); }
    }

    #[test]
    fn a_row_goes_under_its_own_key() {
        let mut map = BTreeMap::new();
        for (key, row) in [(2, 'a'), (1, 'b'), (2, 'c')] { push_under(&mut map, key, row); }
        assert_eq!(map, BTreeMap::from([(1, vec!['b']), (2, vec!['a', 'c'])]));
    }
}
