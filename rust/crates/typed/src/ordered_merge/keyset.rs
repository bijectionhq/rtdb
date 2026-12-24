//! The order of two positions that carry any number of values.
//!
//! The values that both carry decide, each in the direction of its key. Where they tie, the shorter position comes first. A
//! listing that is merged by this order needs one fact of it, [`positions_are_ordered`]. It rests on the order of one value,
//! which [`super::position::lawful`] states.
//!
//! `verification/verus/keyset_order` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use super::position::settle;
#[cfg(verus_keep_ghost)]
use super::{page::reversed, position::{Keys, Steps, a_chained_comparison, a_difference_stays, a_mirrored_comparison, beside, lawful, settled}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn shorter(left: int, right: int) -> int { if left < right { left } else { right } }

/// Of two positions that tie as far as both go, the shorter comes first.
pub(crate) open spec fn by_length(said: Ordering, left: int, right: int) -> Ordering {
    if said != Ordering::Equal {
        said
    } else if left < right {
        Ordering::Less
    } else if left == right {
        Ordering::Equal
    } else {
        Ordering::Greater
    }
}

/// How two positions compare. `keys.len` plays no part.
pub(crate) open spec fn between<V>(keys: Keys<V>, a: Seq<V>, b: Seq<V>) -> Ordering {
    by_length(settled(beside(keys, a, b), shorter(a.len() as int, b.len() as int)), a.len() as int, b.len() as int)
}

pub(crate) open spec fn comes_first<V>(keys: Keys<V>, a: Seq<V>, b: Seq<V>) -> bool { between(keys, a, b) == Ordering::Less }

/// What differs early differs in the end.
proof fn an_early_difference_stays<V>(keys: Keys<V>, a: Seq<V>, b: Seq<V>, at: int)
    requires 0 <= at <= shorter(a.len() as int, b.len() as int), settled(beside(keys, a, b), at) != Ordering::Equal,
    ensures between(keys, a, b) == settled(beside(keys, a, b), at),
{
    a_difference_stays(beside(keys, a, b), at, shorter(a.len() as int, b.len() as int));
}

proof fn a_mirrored_position<V>(keys: Keys<V>, a: Seq<V>, b: Seq<V>)
    requires lawful(keys.ord),
    ensures between(keys, a, b) == reversed(between(keys, b, a)),
{
    a_mirrored_comparison(keys, a, b, shorter(a.len() as int, b.len() as int));
}

/// `a >= b >= c`, and `a` ties with `c` only where all three tie.
proof fn a_chained_position<V>(keys: Keys<V>, a: Seq<V>, b: Seq<V>, c: Seq<V>)
    requires lawful(keys.ord), between(keys, a, b) != Ordering::Less, between(keys, b, c) != Ordering::Less,
    ensures
        between(keys, a, c) != Ordering::Less,
        (between(keys, a, c) == Ordering::Equal)
            == (between(keys, a, b) == Ordering::Equal && between(keys, b, c) == Ordering::Equal),
{
    let all = shorter(shorter(a.len() as int, b.len() as int), c.len() as int);
    let (ab, bc, ac) = (settled(beside(keys, a, b), all), settled(beside(keys, b, c), all), settled(beside(keys, a, c), all));
    if ab != Ordering::Equal { an_early_difference_stays(keys, a, b, all); }
    if bc != Ordering::Equal { an_early_difference_stays(keys, b, c, all); }
    a_chained_comparison(keys, a, b, c, all);
    if ac != Ordering::Equal {
        an_early_difference_stays(keys, a, c, all);
    } else {
        assert(ab == Ordering::Equal && bc == Ordering::Equal);
        assert(b.len() == all ==> c.len() == all);
        assert(a.len() == all ==> b.len() == all);
        assert(c.len() == all);
    }
}

// LAW KEYSET-ORDER-1. Positions have one order, whatever their lengths and the directions of the keys: no two come before
// each other, and what comes before a position comes before everything that does not. `page_merge::orders` asks for this.
pub(crate) proof fn positions_are_ordered<V>(keys: Keys<V>)
    requires lawful(keys.ord),
    ensures
        forall|a: Seq<V>, b: Seq<V>| #[trigger] comes_first(keys, a, b) ==> !comes_first(keys, b, a),
        forall|a: Seq<V>, b: Seq<V>, c: Seq<V>|
            #[trigger] comes_first(keys, a, b) && !#[trigger] comes_first(keys, c, b) ==> comes_first(keys, a, c),
{
    assert forall|a: Seq<V>, b: Seq<V>| #[trigger] comes_first(keys, a, b) implies !comes_first(keys, b, a) by {
        a_mirrored_position(keys, a, b);
    }
    assert forall|a: Seq<V>, b: Seq<V>, c: Seq<V>|
        #[trigger] comes_first(keys, a, b) && !#[trigger] comes_first(keys, c, b) implies comes_first(keys, a, c) by {
        a_mirrored_position(keys, a, b);
        a_mirrored_position(keys, a, c);
        a_chained_position(keys, c, b, a);
    }
}

}

/// Compares a position of `left` values with one of `right`. `step` compares one pair and says whether its key descends. It
/// is asked only for places that both have, and for none after the first difference.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(steps): Ghost<Steps>
    requires
        forall|i: usize| i < left && i < right ==> #[trigger] step.requires((i,)),
        forall|i: usize, said: (Ordering, bool)| i < left && i < right && #[trigger] step.ensures((i,), said) ==> said == steps(i as int),
    ensures out == by_length(settled(steps, shorter(left as int, right as int)), left as int, right as int),
))]
pub(crate) fn compare<F: Fn(usize) -> (Ordering, bool)>(left: usize, right: usize, step: F) -> Ordering {
    let both = if left < right { left } else { right };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(steps) }
    let said = settle(both, step);
    match said {
        Ordering::Equal => {
            if left < right {
                Ordering::Less
            } else if left == right {
                Ordering::Equal
            } else {
                Ordering::Greater
            }
        }
        decided => decided,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The first key ascends, the second descends, and what follows ascends.
    fn between(left: &[u8], right: &[u8]) -> Ordering {
        compare(left.len(), right.len(), |at| (left[at].cmp(&right[at]), at == 1))
    }

    #[test]
    fn positions_of_any_length_have_one_order() {
        let mut all: Vec<Vec<u8>> = vec![vec![]];
        for length in 0..3 {
            let longer: Vec<_> = all.iter().filter(|held| held.len() == length)
                .flat_map(|held| [1, 2].map(|next| [&held[..], &[next]].concat())).collect();
            all.extend(longer);
        }
        for a in &all {
            for b in &all {
                assert_eq!(between(a, b), between(b, a).reverse(), "{a:?} {b:?}");
                assert_eq!(between(a, b).is_eq(), a == b, "{a:?} {b:?}");
                for c in &all {
                    if between(a, b).is_lt() && !between(c, b).is_lt() { assert!(between(a, c).is_lt(), "{a:?} {b:?} {c:?}"); }
                }
            }
        }
        assert_eq!([between(&[1], &[1, 2]), between(&[1, 2], &[1, 1])], [Ordering::Less; 2]);
    }
}
