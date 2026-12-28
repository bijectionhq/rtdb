//! A row, or a tuple of rows, with the bytes that say which one it is.
//!
//! The bags of a live join are ordered maps, and a map answers by the order of its keys. The derived order of a row walks the
//! nested maps and lists of its values and is not proved lawful. The order of the bytes is ([`shown_are_ordered`]), so the bags
//! hold a row under the bytes that its columns show, and every map of groups holds a group under the bytes of its key. Whoever
//! makes a [`Shown`] answers for the bytes: the areas `value_bytes` and `group_key` say what they tell apart. The Verus area
//! of the order is `shown_rows`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_scalar::byte_order_keys::{byte_order, byte_strings_compare_lexicographically, compares_by, lawful_by, two_byte_strings};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::obeys_cmp,
    prelude::*,
    std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

/// `held`, compared by the bytes alone.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Shown<T> {
    held: T,
    bytes: Vec<u8>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl<T> Shown<T> {
    pub closed spec fn thing(self) -> T { self.held }

    pub closed spec fn name(self) -> Seq<u8> { self.bytes@ }
}

/// What an ordered set or map of them needs. Two of them tie exactly where they show the same bytes.
pub proof fn shown_are_ordered<T>()
    ensures
        obeys_cmp::<Shown<T>>(),
        forall|a: Shown<T>, b: Shown<T>| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a.name() == b.name(),
{
    let name = |row: Shown<T>| row.name();
    assert forall|x: Shown<T>, y: Shown<T>| #[trigger] x.eq_spec(&y) == (name(x) == name(y)) by {}
    assert forall|x: Shown<T>, y: Shown<T>| #[trigger] x.partial_cmp_spec(&y) == Some(byte_order(name(x), name(y))) by {}
    assert forall|x: Shown<T>, y: Shown<T>| #[trigger] x.cmp_spec(&y) == byte_order(name(x), name(y)) by {}
    assert(compares_by(name));
    lawful_by(name);
    assert forall|a: Shown<T>, b: Shown<T>| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a.name() == b.name() by {
        two_byte_strings(a.name(), b.name());
    }
}

impl<T> orders::PartialEqSpecImpl for Shown<T> {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { self.name() == other.name() }
}

impl<T> orders::PartialOrdSpecImpl for Shown<T> {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(byte_order(self.name(), other.name())) }
}

impl<T> orders::OrdSpecImpl for Shown<T> {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { byte_order(self.name(), other.name()) }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Shown<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.thing() == held, out.name() == bytes@))]
    pub fn new(held: T, bytes: Vec<u8>) -> Self { Self { held, bytes } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.thing()))]
    pub fn held(&self) -> &T { &self.held }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.name()))]
    pub fn bytes(&self) -> &[u8] { self.bytes.as_slice() }

    /// The row and its bytes, for a tuple that begins with it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.thing(), out.1@ == self.name()))]
    pub fn into_parts(self) -> (T, Vec<u8>) { (self.held, self.bytes) }
}

impl<T> PartialEq for Shown<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.name() == other.name())))]
    fn eq(&self, other: &Self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { two_byte_strings(self.name(), other.name()); }
        matches!(self.cmp(other), Ordering::Equal)
    }
}

impl<T> Eq for Shown<T> {}

impl<T> PartialOrd for Shown<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(byte_order(self.name(), other.name()))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl<T> Ord for Shown<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == byte_order(self.name(), other.name())))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { byte_strings_compare_lexicographically::<0>(); }
        self.bytes.cmp(&other.bytes)
    }
}
