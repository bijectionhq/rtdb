//! The actor that owns fence lineages and owner counters, and the order of actors.
//!
//! The counters of a cell and the count that each actor holds stand in ordered maps under this key. A map answers by the order
//! of its keys, so [`actors_are_ordered`] proves that order lawful, and that only one actor ties with itself.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::hash::Digest;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use rtdb_value::byte_order_keys::{byte_order, byte_strings_compare_lexicographically, lawful_by};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::cmp::{self as orders, OrdSpec}};

/// The authenticated, stable actor that owns fence lineages and owner counters: the digest `rtdb_trust::principal::Principal::fence_actor` derives
/// from the proved actor (a key-only chain's `CapabilityKey { cell, first-delegated key }`, or a proved account's
/// issuer-qualified identity). It never comes from a data-plane request; only the cell operator names one explicitly.
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the bytes alone.")]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct FenceActor(Digest);

#[cfg(verus_keep_ghost)]
verus! {

impl FenceActor {
    pub closed spec fn bytes(self) -> Seq<u8> { self.0@ }
}

/// What an ordered set or map of actors needs. Two that compare equal are one.
pub proof fn actors_are_ordered()
    ensures
        obeys_cmp::<FenceActor>(), obeys_cmp_concrete_eq::<FenceActor>(),
        forall|a: FenceActor, b: FenceActor| #[trigger] a.bytes() == #[trigger] b.bytes() ==> a == b,
{
    let shown = |actor: FenceActor| actor.bytes();
    lawful_by::<FenceActor>(shown);
    assert forall|a: FenceActor, b: FenceActor| #[trigger] a.bytes() == #[trigger] b.bytes() implies a == b by {
        assert(a.0 =~= b.0);
    }
    assert forall|a: FenceActor, b: FenceActor| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {
        assert(shown(a) == a.bytes() && shown(b) == b.bytes());
    }
}

impl orders::PartialEqSpecImpl for FenceActor {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { self.bytes() == other.bytes() }
}

impl orders::PartialOrdSpecImpl for FenceActor {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(byte_order(self.bytes(), other.bytes())) }
}

impl orders::OrdSpecImpl for FenceActor {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { byte_order(self.bytes(), other.bytes()) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FenceActor {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.bytes() == digest@))]
    pub const fn new(digest: Digest) -> Self { Self(digest) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.bytes()))]
    pub const fn digest(self) -> Digest { self.0 }
}

impl PartialEq for FenceActor {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.bytes() == other.bytes())))]
    fn eq(&self, other: &Self) -> bool {
        let same = self.0 == other.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.0@ =~= other.0@); } }
        same
    }
}

impl Eq for FenceActor {}

impl PartialOrd for FenceActor {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(byte_order(self.bytes(), other.bytes()))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for FenceActor {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == byte_order(self.bytes(), other.bytes())))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { byte_strings_compare_lexicographically::<32>(); }
        self.0.cmp(&other.0)
    }
}
