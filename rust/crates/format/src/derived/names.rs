//! Which texts may name a derived kind and a side index, and which metadata key names a patched view.
//!
//! A kind is one component of an object key, so its name has no byte that parts a key ([`a_kind_is_one_component`]).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most bytes that the name of an index has.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const LONGEST_INDEX: usize = 256;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn small(byte: u8) -> bool { 97 <= byte <= 122 }

pub open spec fn digit(byte: u8) -> bool { 48 <= byte <= 57 }

/// A small letter, a digit, `-` or `_`.
pub open spec fn in_kind(byte: u8) -> bool { small(byte) || digit(byte) || byte == 45 || byte == 95 }

/// A letter, a digit, `-`, `_` or `.`.
pub open spec fn in_index(byte: u8) -> bool { in_kind(byte) || 65 <= byte <= 90 || byte == 46 }

pub open spec fn kind_name(name: Seq<u8>) -> bool {
    &&& name.len() > 0 && small(name[0])
    &&& forall|at: int| 0 <= at < name.len() ==> in_kind(#[trigger] name[at])
}

pub open spec fn index_name(name: Seq<u8>) -> bool {
    &&& 1 <= name.len() <= 256
    &&& forall|at: int| 0 <= at < name.len() ==> in_index(#[trigger] name[at])
}

/// No byte of a kind is `/`, `\\` or `.`, so it is one component of a key and names no parent.
pub proof fn a_kind_is_one_component(name: Seq<u8>, at: int)
    requires kind_name(name), 0 <= at < name.len(),
    ensures name[at] != 47, name[at] != 92, name[at] != 46,
{
    assert(in_kind(name[at]));
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_kind(byte)))]
const fn kind_byte(byte: u8) -> bool {
    (b'a' <= byte && byte <= b'z') || (b'0' <= byte && byte <= b'9') || byte == b'-' || byte == b'_'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_index(byte)))]
const fn index_byte(byte: u8) -> bool { kind_byte(byte) || (b'A' <= byte && byte <= b'Z') || byte == b'.' }

/// Whether `name` names a kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kind_name(name@)))]
pub const fn names_kind(name: &[u8]) -> bool {
    if name.len() == 0 { return false; }
    let first = name[0];
    if first < b'a' || b'z' < first { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= name@.len(), forall|i: int| 0 <= i < at ==> in_kind(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if !kind_byte(name[at]) { return false; }
        at += 1;
    }
    true
}

/// Whether `name` names a side index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == index_name(name@)))]
pub fn names_index(name: &[u8]) -> bool {
    if name.len() == 0 || name.len() > LONGEST_INDEX { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= name@.len(), forall|i: int| 0 <= i < at ==> in_index(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if !index_byte(name[at]) { return false; }
        at += 1;
    }
    true
}

/// The metadata object that a view is patched by. An empty key names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> key is None || (key matches Some(key) && key@.len() == 0),
    out is Some ==> out == key,
))]
pub fn patched_by(key: Option<&str>) -> Option<&str> {
    match key {
        Some(key) => if key.is_empty() { None } else { Some(key) },
        None => None,
    }
}
