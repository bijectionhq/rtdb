//! A row's typed identity, and a half-open range of them.
//!
//! The order of identities is the byte order of their handles, so a range is a pair of byte strings.
//! `verification/verus/row_identity` mounts this file.

#![allow(unexpected_cfgs)]

use super::handle::Handle;
#[cfg(verus_keep_ghost)]
use super::handle::{Identity, encoded, encoded_shape, identity, tag, whole};
use rtdb_value::lex_native;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex::{before, before_is_precedes};
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(from = "String", into = "String"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Keyword(pub(super) String);

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum EntityId {
    String(String),
    Keyword(Keyword),
    Integer(i64),
    Uuid([u8; 16]),
    Binary(Vec<u8>),
}

/// A half-open range of entity ids in [`EntityId`]'s order, over its order-preserving encoding, the complete typed
/// handle ([`EntityId::handle_bytes`]): one tag byte, 0 for a string, 1 for a keyword, 2 for an integer, 3 for a uuid
/// and 4 for binary, then the payload: the UTF-8 bytes of a string or a keyword's name, the integer's eight bytes
/// big-endian with the sign bit flipped, the uuid's sixteen bytes, or the binary bytes. Unsigned lexicographic order of
/// encodings is the ids' order, across types and within each.
///
/// A bound is any byte string, not only an id's encoding, so a range can name every id of one type: `[2]` to `[3]`
/// holds every integer id. Entity ids carry no float or timestamp, so the encoding has none to mis-order.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TypedRange {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

/// Why two bounds are no range.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RangeFault {
    Empty,
    TwoTypes,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RangeFault {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Empty => "A typed range's end must lie above its start"@,
        Self::TwoTypes => "A typed range's ends must be ids of one type"@,
    }))]
    pub(super) fn text(self) -> &'static str {
        match self {
            Self::Empty => "A typed range's end must lie above its start",
            Self::TwoTypes => "A typed range's ends must be ids of one type",
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

impl Keyword {
    pub closed spec fn text(self) -> Seq<char> { self.0@ }
}

pub open spec fn identity_of(id: EntityId) -> Identity {
    match id {
        EntityId::String(text) => Identity::String(encode_utf8(text@)),
        EntityId::Keyword(name) => Identity::Keyword(encode_utf8(name.text())),
        EntityId::Integer(number) => Identity::Integer(number),
        EntityId::Uuid(bytes) => Identity::Uuid(bytes@),
        EntityId::Binary(bytes) => Identity::Binary(bytes@),
    }
}

/// The complete handle of an id.
pub open spec fn handle_of(id: EntityId) -> Seq<u8> { encoded(identity_of(id)) }

impl TypedRange {
    pub closed spec fn lower(self) -> Seq<u8> { self.start@ }

    pub closed spec fn upper(self) -> Option<Seq<u8>> {
        match self.end { Some(end) => Some(end@), None => None }
    }

    /// The handle lies in the range: not before its start, and before its end where it has one.
    pub open spec fn covers(self, handle: Seq<u8>) -> bool {
        !before(handle, self.lower()) && (self.upper() matches Some(end) ==> before(handle, end))
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Keyword {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub fn as_str(&self) -> &str { self.0.as_str() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub(super) fn into_text(self) -> String { self.0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.text() == name@))]
    pub(super) fn named(name: String) -> Self { Self(name) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EntityId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures identity(out) == identity_of(*self), whole(identity_of(*self))))]
    pub(super) fn handle(&self) -> Handle<'_> {
        match self {
            Self::String(value) => Handle::String(value.as_str().as_bytes()),
            Self::Keyword(value) => Handle::Keyword(value.as_str().as_bytes()),
            Self::Integer(value) => Handle::Integer(*value),
            Self::Uuid(value) => Handle::Uuid(value),
            Self::Binary(value) => Handle::Binary(value.as_slice()),
        }
    }

    /// The handle's tag and payload; the sign-biased integer payload keeps typed identity order bytewise.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == tag(identity_of(*self)),
        out.1@ == super::handle::payload(identity_of(*self)),
        seq![out.0] + out.1@ == handle_of(*self),
    ))]
    pub fn handle_parts<'a>(&'a self, integer: &'a mut [u8; 8]) -> (u8, &'a [u8]) {
        let handle = self.handle();
        *integer = handle.word();
        handle.parts(integer)
    }

    /// Complete typed handle bytes. The enclosing value frames its length.
    /// No logical identifier equality depends on the IID digest.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == handle_of(*self)))]
    pub fn handle_bytes(&self) -> Vec<u8> {
        let handle = self.handle();
        let word = handle.word();
        let (tag, payload) = handle.parts(&word);
        let mut bytes = Vec::with_capacity(payload.len().saturating_add(1));
        bytes.push(tag);
        bytes.extend_from_slice(payload);
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes@ =~= handle_of(*self)); }
        bytes
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (tag(identity_of(*self)) == tag(identity_of(*other)))))]
    fn is_of_type(&self, other: &Self) -> bool {
        let (left, right) = (self.handle(), other.handle());
        let (left_word, right_word) = (left.word(), right.word());
        left.parts(&left_word).0 == right.parts(&right_word).0
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TypedRange {
    /// `[start, end)` over encodings; no `end` is unbounded. Refuses an end that is not above the start.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> (end matches Some(end) ==> before(start@, end@)),
        out matches Ok(range) ==> range.lower() == start@
            && range.upper() == (match end { Some(end) => Some(end@), None => None }),
        out matches Err(fault) ==> fault is Empty,
    ))]
    pub(super) fn stated(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self, RangeFault> {
        if let Some(end) = &end {
            if !matches!(lex_native::compare(start.as_slice(), end.as_slice()), Ordering::Less) { return Err(RangeFault::Empty); }
        }
        Ok(Self { start, end })
    }

    /// `[start, end)` between two ids of one type. A range between two types would hold every id of the types between them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> (end matches Some(end) ==>
            tag(identity_of(*start)) == tag(identity_of(*end)) && before(handle_of(*start), handle_of(*end))),
        out matches Ok(range) ==> range.lower() == handle_of(*start)
            && range.upper() == (match end { Some(end) => Some(handle_of(*end)), None => None }),
        out matches Err(fault) ==>
            (fault is TwoTypes <==> (end matches Some(end) && tag(identity_of(*start)) != tag(identity_of(*end)))),
    ))]
    pub(super) fn among(start: &EntityId, end: Option<&EntityId>) -> Result<Self, RangeFault> {
        match end {
            None => Self::stated(start.handle_bytes(), None),
            Some(end) => {
                if !start.is_of_type(end) { return Err(RangeFault::TwoTypes); }
                Self::stated(start.handle_bytes(), Some(end.handle_bytes()))
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.lower()))]
    pub fn start(&self) -> &[u8] { self.start.as_slice() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == self.upper().is_some(),
        out matches Some(end) ==> self.upper() == Some(end@),
    ))]
    pub fn end(&self) -> Option<&[u8]> {
        match &self.end {
            Some(end) => Some(end.as_slice()),
            None => None,
        }
    }

    /// Whether `id` lies in the range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.covers(handle_of(*id))))]
    pub fn contains(&self, id: &EntityId) -> bool {
        let handle = id.handle();
        let word = handle.word();
        let (tag, payload) = handle.parts(&word);
        #[cfg(verus_keep_ghost)]
        proof! { assert(handle_of(*id) =~= seq![tag] + payload@); }
        if !reaches(tag, payload, self.start.as_slice()) { return false; }
        match &self.end {
            Some(end) => !reaches(tag, payload, end.as_slice()),
            None => true,
        }
    }
}

/// Whether the handle of `tag` and `payload` is at or above `bound`.
#[allow(clippy::indexing_slicing, reason = "The bound is not empty there.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !before(seq![tag] + payload@, bound@)))]
fn reaches(tag: u8, payload: &[u8], bound: &[u8]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        let handle = seq![tag] + payload@;
        reveal(rtdb_scalar::lex::precedes);
        before_is_precedes(handle, bound@);
        assert(handle.len() == 1 + payload@.len());
        assert(handle[0] == tag);
        assert(handle.drop_first() =~= payload@);
        if bound@.len() > 0 {
            assert(bound@.drop_first() =~= bound@.subrange(1, bound@.len() as int));
            before_is_precedes(payload@, bound@.drop_first());
        }
    }
    if bound.is_empty() { return true; }
    if tag != bound[0] { return tag > bound[0]; }
    !matches!(lex_native::compare(payload, &bound[1..]), Ordering::Less)
}
