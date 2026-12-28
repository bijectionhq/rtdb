//! The order of row ids: an [`Iid`] compares as its sixteen bytes.
//!
//! An ordered set or map answers by the order of its keys, so a proof over the rows of a table first needs
//! [`iids_are_ordered`]. The order is the one that the derived comparison had: no map lists its rows in another order.
//!
//! `verification/verus/write_touch` mounts this file.

#![allow(unexpected_cfgs)]

use crate::id::Iid;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::byte_order_keys::{byte_order, byte_strings_compare_lexicographically, lawful_by};
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq},
    prelude::*,
    std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

#[cfg(verus_keep_ghost)]
verus! {

/// What an ordered set or map of rows needs. Two ids that compare equal are one id.
pub proof fn iids_are_ordered()
    ensures
        obeys_cmp::<Iid>(),
        obeys_cmp_concrete_eq::<Iid>(),
{
    let shown = |iid: Iid| iid.0@;
    lawful_by::<Iid>(shown);
    assert forall|a: Iid, b: Iid| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {
        if a.0@ == b.0@ { assert(a.0 =~= b.0); }
        assert((a.cmp_spec(&b) == Ordering::Equal) <==> shown(a) == shown(b));
    }
}

impl orders::PartialEqSpecImpl for Iid {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { self.0@ == other.0@ }
}

impl orders::PartialOrdSpecImpl for Iid {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(byte_order(self.0@, other.0@)) }
}

impl orders::OrdSpecImpl for Iid {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { byte_order(self.0@, other.0@) }
}

}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
impl PartialEq for Iid {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.0@ == other.0@)))]
    fn eq(&self, other: &Self) -> bool {
        let same = self.0 == other.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.0@ =~= other.0@); } }
        same
    }
}

impl Eq for Iid {}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
impl PartialOrd for Iid {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(byte_order(self.0@, other.0@))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
impl Ord for Iid {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == byte_order(self.0@, other.0@)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { byte_strings_compare_lexicographically::<16>(); }
        self.0.cmp(&other.0)
    }
}

/// Key order already includes direction and null placement. Only a tied, bounded IID needs ordering.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match bound {
        Some(limit) if keys == Ordering::Equal => if descending {
            byte_order(limit.0@, iid.0@)
        } else {
            byte_order(iid.0@, limit.0@)
        },
        _ => keys,
    },
))]
pub(crate) fn resolve_tie(keys: Ordering, iid: Iid, bound: Option<Iid>, descending: bool) -> Ordering {
    if !matches!(keys, Ordering::Equal) { return keys; }
    let Some(limit) = bound else { return Ordering::Equal };
    if descending { limit.cmp(&iid) } else { iid.cmp(&limit) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (order == Ordering::Less)))]
pub(crate) fn strictly_before(order: Ordering) -> bool {
    matches!(order, Ordering::Less)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_id_compares_as_its_bytes() {
        let sorted = [[0; 16], [0x7f; 16], [0x80; 16], [0xff; 16]].map(Iid);
        for (i, left) in sorted.iter().enumerate() {
            for (j, right) in sorted.iter().enumerate() {
                assert_eq!((left.cmp(right), left == right), (i.cmp(&j), i == j), "{left:?} {right:?}");
            }
        }
    }
}
