//! Keys that compare equal, for the proofs over ordered sets and maps. The module holds nothing outside a proof.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties}, laws_eq::obeys_eq_spec_properties, prelude::*,
    std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec},
};

#[cfg(verus_keep_ghost)]
verus! {

/// The key's own comparison. Equal strings may still differ in capacity or address.
pub open spec fn same<K: Ord>(a: K, b: K) -> bool { a.cmp_spec(&b) is Equal }

/// Keys that compare equal are one class.
pub proof fn comparison<K: Ord>()
    requires obeys_cmp::<K>(),
    ensures
        forall|a: K| #[trigger] same(a, a),
        forall|a: K, b: K| #[trigger] same(a, b) ==> same(b, a),
        forall|a: K, b: K, c: K| #[trigger] same(a, b) && #[trigger] same(b, c) ==> same(a, c),
{
    reveal(obeys_cmp_ord);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    assert forall|a: K, b: K| #[trigger] same(a, b) == a.eq_spec(&b) by {
        assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
    }
    assert forall|a: K| #[trigger] same(a, a) by {
        assert(a.partial_cmp_spec(&a) == Some(a.cmp_spec(&a)));
    }
}

}
