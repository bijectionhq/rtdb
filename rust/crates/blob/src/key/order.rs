//! The order of object keys: their text's, byte by byte.
//!
//! [`object_keys_are_ordered`] is what a proof over an ordered set or map of object keys calls first.
//! `verification/verus/object_key_order` mounts this file.
#![allow(unexpected_cfgs)]

use super::path::ObjectKey;
#[cfg(verus_keep_ghost)]
use {rtdb_scalar::byte_order_keys::{byte_order, lawful_by}, rtdb_scalar::text_order::{texts_compare_by_their_bytes, two_texts}};
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::obeys_cmp, prelude::*,
    std_specs::cmp::{self as orders, OrdSpec},
};

#[cfg(verus_keep_ghost)]
verus! {

/// What an ordered set or map of object keys needs. Two keys that compare equal name one object.
pub proof fn object_keys_are_ordered()
    ensures
        obeys_cmp::<ObjectKey>(),
        forall|a: ObjectKey, b: ObjectKey| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a.raw() == b.raw(),
{
    let shown = |key: ObjectKey| key.raw();
    lawful_by::<ObjectKey>(shown);
    assert forall|a: ObjectKey, b: ObjectKey| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a.raw() == b.raw() by {
        assert(shown(a) == a.raw() && shown(b) == b.raw());
    }
}

impl orders::PartialEqSpecImpl for ObjectKey {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { self.raw() == other.raw() }
}

impl orders::PartialOrdSpecImpl for ObjectKey {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(byte_order(self.raw(), other.raw())) }
}

impl orders::OrdSpecImpl for ObjectKey {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { byte_order(self.raw(), other.raw()) }
}

}

impl PartialEq for ObjectKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.raw() == other.raw())))]
    fn eq(&self, other: &Self) -> bool {
        let (left, right) = (self.as_str(), other.as_str());
        #[cfg(verus_keep_ghost)]
        proof! { two_texts(left@, right@); }
        left == right
    }
}

impl Eq for ObjectKey {}

impl PartialOrd for ObjectKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(byte_order(self.raw(), other.raw()))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for ObjectKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == byte_order(self.raw(), other.raw())))]
    fn cmp(&self, other: &Self) -> Ordering {
        let (left, right) = (self.as_str(), other.as_str());
        #[cfg(verus_keep_ghost)]
        proof! { texts_compare_by_their_bytes(); }
        left.cmp(right)
    }
}
