//! Canonical outer fields of rtdb.tx.StoredReceipt. Leave the embedded
//! Receipt to its own codec. No unknown or repeated field can replace
//! the fingerprint, namespace or publication intent of a retained row.

#![allow(unexpected_cfgs)]

use {rtdb_storage_encoding::submessage, rtdb_scalar::varint};

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::sequence::{exact_word, word};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) struct Fields {
    pub(super) fingerprint: [u8; 32],
    pub(super) namespace: Option<[u8; 32]>,
    pub(super) intent: Option<[u8; 32]>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn field(tag: u8, value: [u8; 32]) -> Seq<u8> {
    submessage::bytes(tag, value@)
}

pub(super) open spec fn optional(tag: u8, value: Option<[u8; 32]>) -> Seq<u8> {
    match value { Some(word) => field(tag, word), None => Seq::empty() }
}

pub(super) open spec fn suffix(fields: Fields) -> Seq<u8> {
    field(18, fields.fingerprint) + optional(26, fields.namespace) + optional(34, fields.intent)
}

pub(super) open spec fn prefix(length: u64) -> Seq<u8> {
    seq![10u8] + varint::bytes(length)
}

pub(super) open spec fn frame(payload: Seq<u8>, fields: Fields) -> Seq<u8> {
    submessage::bytes(10, payload) + suffix(fields)
}

pub(super) open spec fn size(length: u64, fields: Fields) -> int {
    prefix(length).len() + length + suffix(fields).len()
}

spec fn take(input: Seq<u8>, tag: u8) -> Option<([u8; 32], Seq<u8>)> {
    match submessage::parse(input, tag) {
        Some((bytes, rest)) if bytes.len() == 32 => Some((word(bytes), rest)),
        _ => None,
    }
}

spec fn last(input: Seq<u8>, fingerprint: [u8; 32], namespace: Option<[u8; 32]>) -> Option<Fields> {
    if input.len() == 0 { Some(Fields { fingerprint, namespace, intent: None }) }
    else {
        match take(input, 34) {
            Some((word, next)) if next.len() == 0 => Some(Fields { fingerprint, namespace, intent: Some(word) }),
            _ => None,
        }
    }
}

spec fn tail(input: Seq<u8>) -> Option<Fields> {
    match take(input, 18) {
        None => None,
        Some((fingerprint, rest)) => if rest.len() != 0 && rest[0] == 26 {
            match take(rest, 26) {
                None => None,
                Some((word, next)) => last(next, fingerprint, Some(word)),
            }
        } else { last(rest, fingerprint, None) },
    }
}

pub(super) closed spec fn parse(input: Seq<u8>) -> Option<(Seq<u8>, Fields)> {
    match submessage::parse(input, 10) {
        Some((payload, rest)) => match tail(rest) {
            None => None,
            Some(fields) => Some((payload, fields)),
        },
        None => None,
    }
}

proof fn prepend_field(tag: u8, value: [u8; 32], rest: Seq<u8>)
    ensures take(field(tag, value) + rest, tag) == Some((value, rest)),
{
    submessage::appended(tag, value@, rest);
    exact_word(value@, value);
}

proof fn recover_fields(fields: Fields)
    ensures tail(suffix(fields)) == Some(fields),
{
    let intent = optional(34, fields.intent);
    let after = optional(26, fields.namespace) + intent;
    if let Some(value) = fields.intent {
        prepend_field(34, value, Seq::empty());
        assert(field(34, value) + Seq::<u8>::empty() =~= intent);
        assert(intent[0] == 34);
    }
    assert(last(intent, fields.fingerprint, fields.namespace) == Some(fields));
    if let Some(value) = fields.namespace {
        prepend_field(26, value, intent);
        assert(after[0] == 26);
    } else {
        assert(after =~= intent);
    }
    prepend_field(18, fields.fingerprint, after);
    assert(suffix(fields) =~= field(18, fields.fingerprint) + after);
}

/// Complete in all four cases of optional field presence. The embedded
/// message can contain arbitrary bytes, including any of the field tags.
pub(super) proof fn recover(payload: Seq<u8>, fields: Fields)
    requires payload.len() <= u64::MAX,
    ensures parse(frame(payload, fields)) == Some((payload, fields)),
{
    submessage::appended(10, payload, suffix(fields));
    recover_fields(fields);
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Fields {
    /// Only a recorded adapter decision can carry a publication intent.
    /// An inline adapter decision still occupies its key without one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.intent is Some ==> adapter),
    ))]
    pub(super) fn admits(&self, adapter: bool) -> bool {
        self.intent.is_none() || adapter
    }

    /// Reserve exactly one complete body. Refuse a writer that fails
    /// or appends a different number of bytes from its stated length.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            size(length as u64, self) <= isize::MAX ==>
                forall|v: Vec<u8>| v@ == prefix(length as u64) ==> #[trigger] call_requires(write, (v,)),
        ensures
            out is Some ==> size(length as u64, self) <= isize::MAX,
            forall|payload: Option<Seq<u8>>|
                size(length as u64, self) <= isize::MAX
                && #[trigger] submessage::writer(write, prefix(length as u64), payload) ==> {
                    &&& out is Some <==> (payload matches Some(p) && p.len() == length)
                    &&& out matches Some(bytes) ==> payload matches Some(p) &&
                        bytes@ == frame(p, self) && bytes@.len() == size(length as u64, self)
                },
    ))]
    pub(super) fn encode<F: FnOnce(Vec<u8>) -> Option<Vec<u8>>>(self, length: usize, write: F) -> Option<Vec<u8>> {
        let width = varint::encoded_len(length as u64);
        let count = 1 + self.namespace.is_some() as u128 + self.intent.is_some() as u128;
        let size = 1 + width as u128 + length as u128 + 34 * count;
        if size > isize::MAX as u128 { return None; }
        let mut bytes = Vec::with_capacity(size as usize);
        bytes.push(10);
        varint::append(&mut bytes, length as u64);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before_write = bytes; }
        let mut bytes = write(bytes)?;
        if bytes.len() != 1 + width + length { return None; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost written = bytes; }
        submessage::append(&mut bytes, 18, &self.fingerprint);
        if let Some(namespace) = self.namespace { submessage::append(&mut bytes, 26, &namespace); }
        if let Some(intent) = self.intent { submessage::append(&mut bytes, 34, &intent); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|payload: Option<Seq<u8>>|
                #[trigger] submessage::writer(write, prefix(length as u64), payload)
            implies
                payload matches Some(p) && p.len() == length
                && bytes@ == frame(p, self) && bytes@.len() == self::size(length as u64, self)
            by {
                assert(call_ensures(write, (before_write,), Some(written)));
                assert(payload is Some);
                assert(bytes@ =~= frame(payload.unwrap(), self));
            }
        }
        Some(bytes)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((word, rest)) ==> take(input@, tag) == Some((word, rest@)) &&
            input@ == field(tag, word) + rest@,
        out is None ==> take(input@, tag) is None,
))]
fn read(input: &[u8], tag: u8) -> Option<([u8; 32], &[u8])> {
    let (bytes, rest) = submessage::split(input, tag)?;
    if bytes.len() != 32 { return None; }
    let mut word = [0; 32];
    word.copy_from_slice(bytes);
    #[cfg(verus_keep_ghost)]
    proof! { exact_word(bytes@, word); }
    Some((word, rest))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tail(input@), out matches Some(fields) ==> input@ == suffix(fields),
))]
fn fields(input: &[u8]) -> Option<Fields> {
    let (fingerprint, rest) = read(input, 18)?;
    let (namespace, rest) = if !rest.is_empty() && rest[0] == 26 {
        let (word, next) = read(rest, 26)?;
        (Some(word), next)
    } else { (None, rest) };
    let intent = if rest.is_empty() { None }
    else {
        let (word, next) = read(rest, 34)?;
        if !next.is_empty() { return None; }
        Some(word)
    };
    let result = Fields { fingerprint, namespace, intent };
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ =~= suffix(result)); }
    Some(result)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((receipt, fields)) ==> parse(input@) == Some((receipt@, fields)) &&
            input@ == frame(receipt@, fields),
        out is None ==> parse(input@) is None,
))]
pub(super) fn decode(input: &[u8]) -> Option<(&[u8], Fields)> {
    let (receipt, rest) = submessage::split(input, 10)?;
    let fields = fields(rest)?;
    Some((receipt, fields))
}
