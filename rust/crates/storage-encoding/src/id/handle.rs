//! The bytes of a complete typed identity: a kind tag, then the payload of that kind.
//!
//! The owned and the borrowed identity both write and read their handles here. An integer's payload is sign-biased, so
//! the handles of integers sort as the numbers do. Whether a text payload is UTF-8 is for the reader of the payload.
//!
//! `verification/verus/entity_handle` mounts this file.

#![allow(unexpected_cfgs)]

use crate::signed_word::{ordered_instant, split_instant};
#[cfg(verus_keep_ghost)]
use {rtdb_value::big_endian, crate::signed_word::signed_spec};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An identity as its kind and the bytes or number that it holds.
#[derive(Clone, Copy)]
pub enum Handle<'a> {
    String(&'a [u8]),
    Keyword(&'a [u8]),
    Integer(i64),
    /// Sixteen bytes.
    Uuid(&'a [u8]),
    Binary(&'a [u8]),
}

#[cfg(verus_keep_ghost)]
verus! {

pub enum Identity {
    String(Seq<u8>),
    Keyword(Seq<u8>),
    Integer(i64),
    Uuid(Seq<u8>),
    Binary(Seq<u8>),
}

pub open spec fn identity(handle: Handle<'_>) -> Identity {
    match handle {
        Handle::String(text) => Identity::String(text@),
        Handle::Keyword(name) => Identity::Keyword(name@),
        Handle::Integer(number) => Identity::Integer(number),
        Handle::Uuid(bytes) => Identity::Uuid(bytes@),
        Handle::Binary(bytes) => Identity::Binary(bytes@),
    }
}

pub open spec fn whole(id: Identity) -> bool { id matches Identity::Uuid(bytes) ==> bytes.len() == 16 }

pub open spec fn tag(id: Identity) -> u8 {
    match id {
        Identity::String(_) => 0u8,
        Identity::Keyword(_) => 1u8,
        Identity::Integer(_) => 2u8,
        Identity::Uuid(_) => 3u8,
        Identity::Binary(_) => 4u8,
    }
}

pub open spec fn payload(id: Identity) -> Seq<u8> {
    match id {
        Identity::String(text) => text,
        Identity::Keyword(name) => name,
        Identity::Integer(number) => big_endian::bytes(signed_spec(number)),
        Identity::Uuid(bytes) => bytes,
        Identity::Binary(bytes) => bytes,
    }
}

pub open spec fn encoded(id: Identity) -> Seq<u8> { seq![tag(id)] + payload(id) }

pub proof fn encoded_shape(id: Identity)
    requires whole(id),
    ensures
        encoded(id).len() == 1 + payload(id).len(),
        encoded(id)[0] == tag(id),
        encoded(id).skip(1) == payload(id),
        tag(id) <= 4,
        tag(id) == 2 ==> payload(id).len() == 8,
        tag(id) == 3 ==> payload(id).len() == 16,
{
    assert(encoded(id).skip(1) =~= payload(id));
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Handle<'a> {
    /// The eight payload bytes of an integer. Zeros for every other kind, whose payload is its own bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures self is Integer ==> out@ == payload(identity(self)),
    ))]
    pub fn word(self) -> [u8; 8] {
        match self {
            Self::Integer(number) => ordered_instant(number),
            _ => [0; 8],
        }
    }

    /// The tag and the payload. `word` is this handle's own [`Handle::word`].
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self is Integer ==> word@ == payload(identity(self)),
        ensures
            out.0 == tag(identity(self)),
            out.1@ == payload(identity(self)),
    ))]
    pub fn parts(self, word: &'a [u8; 8]) -> (u8, &'a [u8]) {
        match self {
            Self::String(text) => (0, text),
            Self::Keyword(name) => (1, name),
            Self::Integer(_) => (2, word),
            Self::Uuid(bytes) => (3, bytes),
            Self::Binary(bytes) => (4, bytes),
        }
    }

    /// The identity that `handle` is the bytes of. `None` for bytes that no identity has.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(split) => whole(identity(split)) && encoded(identity(split)) == handle@,
            None => forall|id: Identity| whole(id) ==> #[trigger] encoded(id) != handle@,
        },
    ))]
    pub fn split(handle: &'a [u8]) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|id: Identity| whole(id) && #[trigger] encoded(id) == handle@ implies
                handle@.len() > 0 && handle@[0] <= 4
                && (handle@[0] == 2 ==> handle@.len() == 9) && (handle@[0] == 3 ==> handle@.len() == 17)
            by { encoded_shape(id); }
        }
        if handle.len() == 0 { return None; }
        let payload = &handle[1..];
        #[cfg(verus_keep_ghost)]
        proof! { assert(handle@ =~= seq![handle@[0]] + payload@); }
        let tag = handle[0];
        match tag {
            0 => Some(Self::String(payload)),
            1 => Some(Self::Keyword(payload)),
            2 => match split_instant(payload) {
                Some((number, rest)) if rest.len() == 0 => {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(payload@ =~= big_endian::bytes(signed_spec(number))); }
                    Some(Self::Integer(number))
                }
                _ => None,
            },
            3 if payload.len() == 16 => Some(Self::Uuid(payload)),
            4 => Some(Self::Binary(payload)),
            _ => None,
        }
    }
}
