//! What a reader checks of the values in a decoded record: an exact width, and entries in their one order.
//!
//! [`crate::record_reader::RecordReader`] turns a failed check into the owner's refusal.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether one item may stand directly before another.
pub type Order<T> = spec_fn(T, T) -> bool;

/// `before` answers according to `order`.
pub open spec fn orders<T, Before: Fn(&T, &T) -> bool>(before: Before, order: Order<T>) -> bool {
    forall|a: &T, b: &T, held: bool| #[trigger] call_ensures(before, (a, b), held) ==> held == order(*a, *b)
}

/// Each of the first `through` items may stand after the one before it.
pub open spec fn chained<T>(items: Seq<T>, order: Order<T>, through: int) -> bool {
    forall|i: int| 0 < i < through && i < items.len() ==> order(items[i - 1], #[trigger] items[i])
}

/// An order that no item has to itself, and that carries over.
pub open spec fn strict<T>(order: Order<T>) -> bool {
    &&& forall|a: T| !#[trigger] order(a, a)
    &&& forall|a: T, b: T, c: T| #[trigger] order(a, b) && #[trigger] order(b, c) ==> order(a, c)
}

/// In a strict order, a chain orders every two items, so none stands in it twice.
pub proof fn a_chain_repeats_nothing<T>(items: Seq<T>, order: Order<T>, i: int, j: int)
    requires strict(order), chained(items, order, items.len() as int), 0 <= i < j < items.len(),
    ensures order(items[i], items[j]), items[i] != items[j],
    decreases j - i,
{
    assert(order(items[j - 1], items[j]));
    if i < j - 1 {
        a_chain_repeats_nothing(items, order, i, j - 1);
    }
}

}

/// `bytes` as exactly `N` bytes.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes@.len() == N,
    out matches Some(field) ==> field@ == bytes@,
))]
pub fn fixed<const N: usize>(bytes: &[u8]) -> Option<[u8; N]> {
    if bytes.len() != N {
        return None;
    }
    let mut field = [0u8; N];
    field.copy_from_slice(bytes);
    Some(field)
}

/// Whether each item may stand after the one before it.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|a: &T, b: &T| #[trigger] call_requires(before, (a, b)),
    ensures
        forall|order: Order<T>| #[trigger] orders(before, order) ==> out == chained(items@, order, items@.len() as int),
))]
pub fn ascends<T, Before: Fn(&T, &T) -> bool>(items: &[T], before: Before) -> bool {
    let mut at: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at,
            forall|order: Order<T>| #[trigger] orders(before, order) ==> chained(items@, order, at as int),
            forall|a: &T, b: &T| #[trigger] call_requires(before, (a, b)),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        if !before(&items[at - 1], &items[at]) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|order: Order<T>| #[trigger] orders(before, order) implies
                    !order(items@[at - 1], items@[at as int]) by {}
            }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_field_has_exactly_its_width() {
        assert_eq!(fixed::<2>(&[1, 2]), Some([1, 2]));
        assert_eq!(fixed::<2>(&[1]), None);
        assert_eq!(fixed::<2>(&[1, 2, 3]), None);
        assert_eq!(fixed::<0>(&[]), Some([]));
    }

    #[test]
    fn a_repeated_or_a_lower_item_breaks_the_order() {
        let ascending = |items: &[u8]| ascends(items, |left, right| left < right);
        assert!(ascending(&[]) && ascending(&[3]) && ascending(&[1, 2, 9]));
        assert!(!ascending(&[1, 1]) && !ascending(&[1, 3, 2]));
    }
}
