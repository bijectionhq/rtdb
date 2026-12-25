//! Whether a vector points somewhere, so that a cosine distance to it can be taken.
//!
//! The components are read as their bits, which need no premise about floating-point arithmetic. The Verus area is
//! `vector_direction`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the components of a vector say of its direction.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Direction {
    /// The components are finite and not all zero.
    Given,
    /// Each component is zero, or there is none.
    Zero,
    /// A component is infinite or no number.
    NotFinite,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bits of a float without its sign.
pub open spec fn magnitude(bits: u32) -> int { bits as int % 0x8000_0000 }

/// The bits of a number: neither an infinity nor a NaN.
pub open spec fn finite(bits: u32) -> bool { magnitude(bits) < 0x7f80_0000 }

/// The bits of zero of either sign.
pub open spec fn zero(bits: u32) -> bool { magnitude(bits) == 0 }

}

/// The direction of the vector whose components have these bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NotFinite <==> exists|i: int| 0 <= i < components@.len() && !#[trigger] finite(components@[i]),
        out is Zero <==> forall|i: int| 0 <= i < components@.len() ==> #[trigger] zero(components@[i]),
))]
pub fn direction(components: &[u32]) -> Direction {
    let mut all_zero = true;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= components@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] finite(components@[i]),
            all_zero <==> forall|i: int| 0 <= i < at ==> #[trigger] zero(components@[i]),
        decreases components@.len() - at,
    ))]
    while at < components.len() {
        let size = components[at] % 0x8000_0000;
        #[cfg(verus_keep_ghost)]
        proof! {
            let bits = components@[at as int];
            assert(finite(bits) == (magnitude(bits) < 0x7f80_0000) && zero(bits) == (magnitude(bits) == 0));
        }
        if size >= 0x7f80_0000 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!finite(components@[at as int]) && !zero(components@[at as int])); }
            return Direction::NotFinite;
        }
        if size != 0 { all_zero = false; }
        at += 1;
    }
    if all_zero { Direction::Zero } else { Direction::Given }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// (Unrun.)
    #[test]
    fn a_vector_has_a_direction_only_where_it_is_finite_and_not_zero() {
        for (components, expected) in [
            (vec![0.0, 1.0], Direction::Given), (vec![0.0, f32::from_bits(1)], Direction::Given), (vec![f32::MAX; 4], Direction::Given),
            (vec![], Direction::Zero), (vec![0.0, -0.0], Direction::Zero),
            (vec![1.0, f32::NAN], Direction::NotFinite), (vec![f32::NEG_INFINITY, 0.0], Direction::NotFinite),
        ] {
            let bits: Vec<_> = components.iter().map(|component: &f32| component.to_bits()).collect();
            assert_eq!(direction(&bits), expected, "{components:?}");
        }
    }
}
