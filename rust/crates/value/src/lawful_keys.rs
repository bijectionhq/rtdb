//! Lifting a lawful order through a value.

#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::{obeys_eq, obeys_eq_spec_properties},
    prelude::*,
    std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec},
};

#[cfg(verus_keep_ghost)]
verus! {
/// A key that compares as the part it holds has as lawful an order as that part.
pub proof fn lawful_through<K: Ord, P: Ord>(part: spec_fn(K) -> P)
    requires
        obeys_cmp::<P>(),
        K::obeys_eq_spec(), K::obeys_partial_cmp_spec(), K::obeys_cmp_spec(),
        forall|x: K, y: K| #[trigger] x.eq_spec(&y) == part(x).eq_spec(&part(y)),
        forall|x: K, y: K| #[trigger] x.partial_cmp_spec(&y) == part(x).partial_cmp_spec(&part(y)),
        forall|x: K, y: K| #[trigger] x.cmp_spec(&y) == part(x).cmp_spec(&part(y)),
    ensures obeys_cmp::<K>(),
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_cmp_ord);
    assert(obeys_eq::<K>());
}
}
