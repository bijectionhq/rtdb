#![allow(unexpected_cfgs)]

//! A set in one ordered list, whose last item is the first in order.
//!
//! A walk takes the first item, over and over, so the first one stands where a list gives it up without a move. New items
//! join together ([`join`]): that moves the items that come before the last new one, and no other. An item that ties with
//! one of the list is dropped, so the list holds each once.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Which of two items comes first.
pub type Ahead<T> = spec_fn(T, T) -> bool;

pub open spec fn leads<T>(ahead: Ahead<T>, a: T, b: T) -> bool { ahead(a, b) }

/// `ahead` orders all items. Items of which neither comes first tie.
pub open spec fn orders<T>(ahead: Ahead<T>) -> bool {
    &&& forall|a: T, b: T| #[trigger] leads(ahead, a, b) ==> !leads(ahead, b, a)
    &&& forall|a: T, b: T, c: T| #[trigger] leads(ahead, a, b) && !#[trigger] leads(ahead, c, b) ==> leads(ahead, a, c)
}

/// The caller's comparison answers for all items, and answers with `ahead`.
pub open spec fn tells<T, F: Fn(&T, &T) -> bool>(test: F, ahead: Ahead<T>) -> bool {
    &&& forall|a: &T, b: &T| #[trigger] call_requires(test, (a, b))
    &&& forall|a: &T, b: &T, out: bool| #[trigger] call_ensures(test, (a, b), out) ==> out == leads(ahead, *a, *b)
}

pub open spec fn tie<T>(ahead: Ahead<T>, a: T, b: T) -> bool { !leads(ahead, a, b) && !leads(ahead, b, a) }

/// Each item comes before every item that stands in front of it.
pub open spec fn is_near<T>(items: Seq<T>, ahead: Ahead<T>) -> bool {
    forall|i: int, j: int| 0 <= i < j < items.len() ==> leads(ahead, #[trigger] items[j], #[trigger] items[i])
}

/// The list holds `item`, or one that ties with it.
pub open spec fn held<T>(items: Seq<T>, ahead: Ahead<T>, item: T) -> bool {
    exists|i: int| 0 <= i < items.len() && tie(ahead, #[trigger] items[i], item)
}

/// Each item is one of `a` or of `b`.
pub open spec fn come_from<T>(items: Seq<T>, a: Seq<T>, b: Seq<T>) -> bool {
    forall|i: int| 0 <= i < items.len() ==> a.contains(#[trigger] items[i]) || b.contains(items[i])
}

/// The items in their order.
spec fn walks<T>(items: Seq<T>, ahead: Ahead<T>) -> bool {
    forall|i: int, j: int| 0 <= i < j < items.len() ==> leads(ahead, #[trigger] items[i], #[trigger] items[j])
}

spec fn all_lead<T>(first: Seq<T>, rest: Seq<T>, ahead: Ahead<T>) -> bool {
    forall|i: int, j: int| 0 <= i < first.len() && 0 <= j < rest.len() ==> leads(ahead, #[trigger] first[i], #[trigger] rest[j])
}

proof fn through<T>(ahead: Ahead<T>, a: T, b: T, c: T)
    requires orders(ahead), leads(ahead, a, b), leads(ahead, b, c),
    ensures leads(ahead, a, c),
{
    assert(!leads(ahead, c, b));
}

proof fn a_tie_leads_as_its_twin<T>(ahead: Ahead<T>, a: T, twin: T, c: T)
    requires orders(ahead), tie(ahead, a, twin),
    ensures
        leads(ahead, twin, c) ==> leads(ahead, a, c),
        leads(ahead, c, twin) ==> leads(ahead, c, a),
{
    if leads(ahead, twin, c) && !leads(ahead, a, c) { assert(leads(ahead, twin, a)); }
    if leads(ahead, c, twin) { assert(!leads(ahead, a, twin)); }
}

proof fn ties_chain<T>(ahead: Ahead<T>, a: T, b: T, c: T)
    requires orders(ahead), tie(ahead, a, b), tie(ahead, b, c),
    ensures tie(ahead, a, c),
{
    a_tie_leads_as_its_twin(ahead, b, a, c);
    a_tie_leads_as_its_twin(ahead, a, b, c);
}

/// By `first`, and by `then` where that ties.
pub open spec fn one_then<T>(first: Ahead<T>, then: Ahead<T>) -> Ahead<T> {
    |a: T, b: T| leads(first, a, b) || (tie(first, a, b) && leads(then, a, b))
}

pub proof fn one_order_then_another<T>(first: Ahead<T>, then: Ahead<T>)
    requires orders(first), orders(then),
    ensures orders(one_then(first, then)),
{
    let both = one_then(first, then);
    assert forall|a: T, b: T| #[trigger] leads(both, a, b) implies !leads(both, b, a) by {
        if leads(first, a, b) { assert(!leads(first, b, a)); } else { assert(leads(then, a, b) && !leads(then, b, a)); }
    }
    assert forall|a: T, b: T, c: T| #[trigger] leads(both, a, b) && !#[trigger] leads(both, c, b) implies leads(both, a, c) by {
        assert(!leads(first, c, b));
        if leads(first, a, b) {
            assert(leads(first, a, c));
        } else if leads(first, b, c) {
            a_tie_leads_as_its_twin(first, a, b, c);
        } else {
            ties_chain(first, a, b, c);
            assert(leads(then, a, b) && !leads(then, c, b));
            assert(leads(then, a, c));
        }
    }
}

/// A list holds its own items.
pub proof fn an_item_is_held<T>(items: Seq<T>, ahead: Ahead<T>, i: int)
    requires orders(ahead), 0 <= i < items.len(),
    ensures held(items, ahead, items[i]),
{
    assert(leads(ahead, items[i], items[i]) ==> !leads(ahead, items[i], items[i]));
    assert(tie(ahead, items[i], items[i]));
}

proof fn held_but_the_last<T>(items: Seq<T>, ahead: Ahead<T>, item: T)
    requires items.len() > 0, held(items, ahead, item),
    ensures held(items.drop_last(), ahead, item) || tie(ahead, items.last(), item),
{
    let i = choose|i: int| 0 <= i < items.len() && tie(ahead, #[trigger] items[i], item);
    if i < items.len() - 1 { assert(items.drop_last()[i] == items[i]); }
}

proof fn held_with_one_more<T>(items: Seq<T>, more: T, ahead: Ahead<T>, item: T)
    ensures held(items, ahead, item) || tie(ahead, more, item) ==> held(items.push(more), ahead, item),
{
    let all = items.push(more);
    if held(items, ahead, item) {
        let i = choose|i: int| 0 <= i < items.len() && tie(ahead, #[trigger] items[i], item);
        assert(all[i] == items[i]);
    }
    if tie(ahead, more, item) { assert(all[items.len() as int] == more); }
}

}

/// Puts the items of `other` in `list`. It moves the items of `list` that come before the last one of `other`, and those
/// of `other`, twice each.
#[cfg_attr(verus_keep_ghost, verus_spec(
    with Ghost(ahead): Ghost<Ahead<T>>
    requires
        orders(ahead), tells(test, ahead), is_near(old(list)@, ahead), is_near(other@, ahead),
    ensures
        is_near(final(list)@, ahead),
        come_from(final(list)@, old(list)@, other@),
        final(list)@.len() <= old(list)@.len() + other@.len(),
        forall|item: T| #[trigger] held(old(list)@, ahead, item) ==> held(final(list)@, ahead, item),
        forall|item: T| #[trigger] held(other@, ahead, item) ==> held(final(list)@, ahead, item),
))]
pub fn join<T, F: Fn(&T, &T) -> bool + Copy>(list: &mut Vec<T>, other: Vec<T>, test: F) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost first = list@;
        let ghost second = other@;
    }
    let mut other = other;
    if list.is_empty() {
        *list = other;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < list@.len() implies first.contains(#[trigger] list@[i]) || second.contains(list@[i]) by {
                assert(second[i] == list@[i]);
            }
            assert forall|item: T| #[trigger] held(first, ahead, item) implies held(list@, ahead, item) by {}
        }
        return;
    }
    // The items that come before all that is left of the two, in their order.
    let mut near: Vec<T> = Vec::with_capacity(other.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            orders(ahead), tells(test, ahead), is_near(list@, ahead), is_near(other@, ahead), walks(near@, ahead),
            all_lead(near@, list@, ahead), all_lead(near@, other@, ahead),
            come_from(list@, first, second), come_from(other@, first, second), come_from(near@, first, second),
            list@.len() + other@.len() + near@.len() <= first.len() + second.len(),
            forall|item: T| #![trigger held(first, ahead, item)] #![trigger held(second, ahead, item)]
                held(first, ahead, item) || held(second, ahead, item)
                    ==> held(list@, ahead, item) || held(other@, ahead, item) || held(near@, ahead, item),
        decreases list@.len() + other@.len(),
    ))]
    while other.len() > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost l = list@;
            let ghost o = other@;
            let ghost n = near@;
        }
        let held_first = list.len() > 0 && !test(&other[other.len() - 1], &list[list.len() - 1]);
        let twin = held_first && !test(&list[list.len() - 1], &other[other.len() - 1]);
        if held_first {
            if twin { let _ = other.pop(); }
            if let Some(item) = list.pop() { near.push(item); }
        } else if let Some(item) = other.pop() {
            near.push(item);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let item = if held_first { l.last() } else { o.last() };
            assert(near@ == n.push(item));
            assert(list@ == if held_first { l.drop_last() } else { l });
            assert(other@ == if held_first && !twin { o } else { o.drop_last() });
            assert forall|j: int| 0 <= j < list@.len() implies leads(ahead, item, #[trigger] list@[j]) by {
                assert(list@[j] == l[j]);
                if !held_first {
                    assert(leads(ahead, item, l.last()));
                    if j < l.len() - 1 { through(ahead, item, l.last(), l[j]); }
                }
            }
            assert forall|j: int| 0 <= j < other@.len() implies leads(ahead, item, #[trigger] other@[j]) by {
                assert(other@[j] == o[j]);
                if held_first {
                    if j < o.len() - 1 {
                        assert(leads(ahead, o.last(), o[j]));
                        if twin { a_tie_leads_as_its_twin(ahead, item, o.last(), o[j]); } else { through(ahead, item, o.last(), o[j]); }
                    }
                }
            }
            assert forall|i: int| 0 <= i < n.len() implies leads(ahead, #[trigger] n[i], item) by {
                if held_first { assert(l[l.len() - 1] == item); } else { assert(o[o.len() - 1] == item); }
            }
            assert(walks(near@, ahead));
            assert(all_lead(near@, list@, ahead));
            assert(all_lead(near@, other@, ahead));
            assert(first.contains(item) || second.contains(item)) by {
                if held_first { assert(l[l.len() - 1] == item); } else { assert(o[o.len() - 1] == item); }
            }
            assert(come_from(near@, first, second));
            assert forall|x: T| #![trigger held(first, ahead, x)] #![trigger held(second, ahead, x)]
                held(first, ahead, x) || held(second, ahead, x)
                implies held(list@, ahead, x) || held(other@, ahead, x) || held(near@, ahead, x) by {
                held_with_one_more(n, item, ahead, x);
                if held(l, ahead, x) && held_first { held_but_the_last(l, ahead, x); }
                if held(o, ahead, x) && (twin || !held_first) {
                    held_but_the_last(o, ahead, x);
                    if twin && tie(ahead, o.last(), x) { ties_chain(ahead, item, o.last(), x); }
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|x: T| !#[trigger] held(other@, ahead, x) by {}
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            orders(ahead), is_near(list@, ahead), walks(near@, ahead), all_lead(near@, list@, ahead),
            come_from(list@, first, second), come_from(near@, first, second),
            list@.len() + near@.len() <= first.len() + second.len(),
            forall|item: T| #![trigger held(first, ahead, item)] #![trigger held(second, ahead, item)]
                held(first, ahead, item) || held(second, ahead, item) ==> held(list@, ahead, item) || held(near@, ahead, item),
        decreases near@.len(),
    ))]
    while near.len() > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost l = list@;
            let ghost n = near@;
        }
        if let Some(item) = near.pop() { list.push(item); }
        #[cfg(verus_keep_ghost)]
        proof! {
            let item = n.last();
            assert(near@ == n.drop_last() && list@ == l.push(item));
            assert(n[n.len() - 1] == item);
            assert(is_near(list@, ahead));
            assert forall|i: int, j: int| 0 <= i < near@.len() && 0 <= j < list@.len()
                implies leads(ahead, #[trigger] near@[i], #[trigger] list@[j]) by {
                assert(near@[i] == n[i]);
                if j < l.len() { assert(list@[j] == l[j]); } else { assert(leads(ahead, n[i], n[n.len() - 1])); }
            }
            assert forall|x: T| #![trigger held(first, ahead, x)] #![trigger held(second, ahead, x)]
                held(first, ahead, x) || held(second, ahead, x)
                implies held(list@, ahead, x) || held(near@, ahead, x) by {
                held_with_one_more(l, item, ahead, x);
                if held(n, ahead, x) { held_but_the_last(n, ahead, x); }
            }
        }
    }
}

/// `items` as such a list, whatever their order. It costs their number times its logarithm.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(ahead): Ghost<Ahead<T>>
    requires orders(ahead), tells(test, ahead),
    ensures
        is_near(out@, ahead), come_from(out@, items@, items@), out@.len() <= items@.len(),
        forall|item: T| #[trigger] held(items@, ahead, item) ==> held(out@, ahead, item),
    decreases items@.len(),
))]
pub fn arrange<T, F: Fn(&T, &T) -> bool + Copy>(mut items: Vec<T>, test: F) -> Vec<T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = items@; }
    if items.len() <= 1 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < all.len() implies all.contains(#[trigger] all[i]) by {}
        }
        return items;
    }
    // Fast path for inputs already strictly ordered in either direction (e.g. sorted
    // pages and live runs): zero heap allocations instead of O(n) merge-sort splits.
    let mut is_already_near = true;
    let mut is_strictly_forward = true;
    let mut idx: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= idx <= items@.len(),
            orders(ahead), tells(test, ahead),
            items@ == all,
            is_already_near ==> is_near(items@.take(idx as int), ahead),
            is_strictly_forward ==> walks(items@.take(idx as int), ahead),
        decreases items@.len() - idx,
    ))]
    while idx < items.len() && (is_already_near || is_strictly_forward) {
        if is_already_near && !test(&items[idx], &items[idx - 1]) {
            is_already_near = false;
        }
        if is_strictly_forward && !test(&items[idx - 1], &items[idx]) {
            is_strictly_forward = false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if is_already_near {
                assert(leads(ahead, items@[idx as int], items@[(idx - 1) as int]));
                assert forall|i: int, j: int| 0 <= i < j < (idx + 1) as int
                    implies leads(ahead, #[trigger] items@.take((idx + 1) as int)[j], #[trigger] items@.take((idx + 1) as int)[i]) by {
                    if j == idx as int {
                        if i < (idx - 1) as int {
                            assert(items@.take(idx as int)[(idx - 1) as int] == items@[(idx - 1) as int]);
                            assert(items@.take(idx as int)[i] == items@[i]);
                            assert(leads(ahead, items@[(idx - 1) as int], items@[i]));
                            through(ahead, items@[idx as int], items@[(idx - 1) as int], items@[i]);
                        }
                    } else {
                        assert(leads(ahead, items@.take(idx as int)[j], items@.take(idx as int)[i]));
                    }
                }
            }
            if is_strictly_forward {
                assert(leads(ahead, items@[(idx - 1) as int], items@[idx as int]));
                assert forall|i: int, j: int| 0 <= i < j < (idx + 1) as int
                    implies leads(ahead, #[trigger] items@.take((idx + 1) as int)[i], #[trigger] items@.take((idx + 1) as int)[j]) by {
                    if j == idx as int {
                        if i < (idx - 1) as int {
                            assert(items@.take(idx as int)[i] == items@[i]);
                            assert(items@.take(idx as int)[(idx - 1) as int] == items@[(idx - 1) as int]);
                            assert(leads(ahead, items@[i], items@[(idx - 1) as int]));
                            through(ahead, items@[i], items@[(idx - 1) as int], items@[idx as int]);
                        }
                    } else {
                        assert(leads(ahead, items@.take(idx as int)[i], items@.take(idx as int)[j]));
                    }
                }
            }
        }
        idx += 1;
    }
    if is_already_near {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(items@.take(items@.len() as int) =~= items@);
            assert forall|i: int| 0 <= i < items@.len() implies all.contains(#[trigger] items@[i]) by {}
            assert forall|item: T| #[trigger] held(all, ahead, item) implies held(items@, ahead, item) by {}
        }
        return items;
    }
    if is_strictly_forward {
        let len = items.len();
        let half_len = len / 2;
        let mut lo: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                half_len == len / 2,
                lo <= half_len,
                items@.len() == len,
                len == all.len(),
                forall|k: int| 0 <= k < lo ==> #[trigger] items@[k] == all[len - 1 - k],
                forall|k: int| 0 <= k < lo ==> items@[len - 1 - k] == #[trigger] all[k],
                forall|k: int| lo <= k < len - lo ==> items@[k] == all[k],
            decreases half_len - lo,
        ))]
        while lo < half_len {
            let hi = len - 1 - lo;
            items.swap(lo, hi);
            lo += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(all.len() as int) =~= all);
            assert forall|k: int| 0 <= k < len implies items@[k] == all[len - 1 - k] by {
                if k < half_len {
                } else if k >= len - half_len {
                    let m = len - 1 - k;
                    assert(0 <= m < half_len);
                } else {
                    assert(k == len - 1 - k);
                }
            }
            assert forall|i: int, j: int| 0 <= i < j < items@.len()
                implies leads(ahead, #[trigger] items@[j], #[trigger] items@[i]) by {
                assert(items@[i] == all[len - 1 - i]);
                assert(items@[j] == all[len - 1 - j]);
                assert(0 <= len - 1 - j < len - 1 - i < len);
            }
            assert forall|i: int| 0 <= i < items@.len() implies all.contains(#[trigger] items@[i]) by {
                assert(items@[i] == all[len - 1 - i]);
            }
            assert forall|item: T| #[trigger] held(all, ahead, item) implies held(items@, ahead, item) by {
                let k = choose|k: int| 0 <= k < all.len() && tie(ahead, #[trigger] all[k], item);
                assert(items@[len - 1 - k] == all[k]);
            }
        }
        return items;
    }
    let mut left = items;
    let half = left.len() / 2;
    let right = left.split_off(half);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost one = left@;
        let ghost two = right@;
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(ahead) }
    let mut list = arrange(left, test);
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(ahead) }
    let other = arrange(right, test);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost l = list@;
        let ghost o = other@;
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(ahead) }
    join(&mut list, other, test);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < list@.len() implies all.contains(#[trigger] list@[i]) by {
            let item = list@[i];
            if l.contains(item) {
                let k = choose|k: int| 0 <= k < l.len() && l[k] == item;
                assert(one.contains(l[k]));
                let at = choose|at: int| 0 <= at < one.len() && one[at] == item;
                assert(all[at] == item);
            } else {
                let k = choose|k: int| 0 <= k < o.len() && o[k] == item;
                assert(two.contains(o[k]));
                let at = choose|at: int| 0 <= at < two.len() && two[at] == item;
                assert(all[at + half] == item);
            }
        }
        assert forall|item: T| #[trigger] held(all, ahead, item) implies held(list@, ahead, item) by {
            let i = choose|i: int| 0 <= i < all.len() && tie(ahead, #[trigger] all[i], item);
            if i < half {
                assert(one[i] == all[i]);
                assert(held(one, ahead, item));
                assert(held(l, ahead, item));
            } else {
                assert(two[i - half] == all[i]);
                assert(held(two, ahead, item));
                assert(held(o, ahead, item));
            }
        }
    }
    list
}

/// Takes the first `count` items out of the list, in their order, or all of them where it has fewer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let taken = if count < old(list)@.len() { count as int } else { old(list)@.len() as int };
        &&& final(list)@ == old(list)@.take(old(list)@.len() - taken)
        &&& out@.len() == taken
        &&& forall|k: int| 0 <= k < taken ==> #[trigger] out@[k] == old(list)@[old(list)@.len() - 1 - k]
    }),
))]
pub fn take<T>(list: &mut Vec<T>, count: usize) -> Vec<T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = list@; }
    let mut out: Vec<T> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == old(list)@,
            out@.len() <= count, out@.len() <= all.len(),
            list@ == all.take(all.len() - out@.len()),
            forall|k: int| 0 <= k < out@.len() ==> #[trigger] out@[k] == all[all.len() - 1 - k],
        decreases count - out@.len(),
    ))]
    while out.len() < count {
        match list.pop() {
            Some(item) => out.push(item),
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(all.take(0) =~= list@); }
                return out;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(list@ =~= all.take(all.len() - out@.len())); }
    }
    out
}

/// Cuts the list to its first `keep` items and gives the others, the first of them last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let kept = if keep < old(list)@.len() { keep as int } else { old(list)@.len() as int };
        &&& final(list)@ == old(list)@.skip(old(list)@.len() - kept)
        &&& out@ == old(list)@.take(old(list)@.len() - kept)
    }),
))]
pub fn cut_to<T>(list: &mut Vec<T>, keep: usize) -> Vec<T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = list@; }
    let gone = if keep < list.len() { list.len() - keep } else { 0 };
    let mut rest = list.split_off(gone);
    std::mem::swap(list, &mut rest);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(list@ =~= all.skip(gone as int));
        assert(rest@ =~= all.take(gone as int));
    }
    rest
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_gives_each_item_once_and_in_order_however_the_items_joined() {
        let less = |a: &u32, b: &u32| a < b;
        let mut seed = 7u32;
        for size in [0usize, 1, 2, 3, 17, 200] {
            let mut expected = std::collections::BTreeSet::new();
            let mut list = Vec::new();
            for _ in 0..4 {
                let more: Vec<u32> = (0..size).map(|_| { seed = seed.wrapping_mul(48271) % 2147483647; seed % 150 }).collect();
                expected.extend(more.iter().copied());
                join(&mut list, arrange(more, less), less);
            }
            let first = take(&mut list, 5);
            let rest = take(&mut list, usize::MAX);
            assert_eq!([first, rest].concat(), expected.into_iter().collect::<Vec<_>>());
            assert!(list.is_empty());
        }
        let mut list = arrange(vec![3, 1, 2, 5, 4], less);
        assert_eq!(cut_to(&mut list, 2), [5, 4, 3]);
        assert_eq!(cut_to(&mut list, 9), Vec::<u32>::new());
        assert_eq!(take(&mut list, 9), [1, 2]);
    }
}
