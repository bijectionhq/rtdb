#![allow(unexpected_cfgs)]

//! The keys of a set or a map as a frame carries them: each behind its length in eight big-endian bytes, and each after the
//! one before it. A set that is written in one order only has one form, so a frame does not say the same twice.
//! `verification/verus/frame_keys` mounts this file.

use std::cmp::Ordering;

use {rtdb_storage_encoding::byte_reader::Reader, rtdb_value::lex_native::compare};
#[cfg(verus_keep_ghost)]
use {
    rtdb_value::big_endian,
    rtdb_scalar::lex::{before, transitive},
    rtdb_storage_encoding::field::{joined, one_more_entry},
    vstd::prelude::*,
};

/// The keys that were read so far, by the last of them.
pub(super) struct Ascent<'a> {
    last: Option<&'a [u8]>,
}

#[cfg(verus_keep_ghost)]
verus! {
/// A key behind its length.
pub(super) open spec fn key_bytes(key: Seq<u8>) -> Seq<u8> { big_endian::bytes(key.len() as u64) + key }

pub(super) open spec fn ascending(keys: Seq<Seq<u8>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < keys.len() ==> before(#[trigger] keys[i], #[trigger] keys[j])
}

pub(super) open spec fn texts(keys: Seq<&[u8]>) -> Seq<Seq<u8>> { Seq::new(keys.len(), |i: int| keys[i]@) }

/// The keys one behind the other.
pub(super) open spec fn written(keys: Seq<Seq<u8>>) -> Seq<u8> { joined(Seq::new(keys.len(), |i: int| key_bytes(keys[i]))) }

pub(super) proof fn one_more_key(keys: Seq<Seq<u8>>, next: Seq<u8>)
    ensures written(keys.push(next)) == written(keys) + key_bytes(next),
{
    let parts = Seq::new(keys.len(), |i: int| key_bytes(keys[i]));
    one_more_entry(parts, key_bytes(next));
    assert(Seq::new(keys.push(next).len(), |i: int| key_bytes(keys.push(next)[i])) =~= parts.push(key_bytes(next)));
}

impl Ascent<'_> {
    pub(super) closed spec fn last(&self) -> Option<Seq<u8>> {
        match self.last { Some(last) => Some(last@), None => None }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Ascent<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.last() is None))]
    pub(super) fn new() -> Self { Self { last: None } }

    /// The next key. `None` where the frame ends inside it, and where it does not come after the one before.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(key) ==> key@.len() <= u64::MAX
            && old(reader).rest() == key_bytes(key@) + final(reader).rest()
            && final(self).last() == Some(key@)
            && (old(self).last() matches Some(last) ==> before(last, key@)),
        out is None ==> final(reader).rest() == old(reader).rest() && final(self).last() == old(self).last(),
    ))]
    pub(super) fn next(&mut self, reader: &mut Reader<'a>) -> Option<&'a [u8]> {
        let mut ahead = *reader;
        let key = match ahead.prefixed64_be(usize::MAX) { Ok(key) => key, Err(_) => return None };
        if let Some(last) = self.last {
            if !matches!(compare(last, key), Ordering::Less) { return None; }
        }
        self.last = Some(key);
        *reader = ahead;
        Some(key)
    }
}

/// The next `count` keys. `None` where one of them does not come after the one before it, and where the frame ends too early.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(keys) ==> keys@.len() == count && ascending(texts(keys@))
        && old(reader).rest() == written(texts(keys@)) + final(reader).rest(),
))]
pub(super) fn listed<'a>(reader: &mut Reader<'a>, count: usize) -> Option<Vec<&'a [u8]>> {
    let mut ascent = Ascent::new();
    let mut keys: Vec<&'a [u8]> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = reader.rest(); }
    #[cfg(verus_keep_ghost)]
    proof! { assert(written(texts(keys@)) + reader.rest() =~= all); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            keys@.len() <= count, ascending(texts(keys@)),
            written(texts(keys@)) + reader.rest() == all,
            ascent.last() == (if keys@.len() == 0 { None } else { Some(texts(keys@).last()) }),
        decreases count - keys@.len(),
    ))]
    while keys.len() < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost held = texts(keys@);
            let ghost ahead = reader.rest();
        }
        let key = match ascent.next(reader) { Some(key) => key, None => return None };
        keys.push(key);
        #[cfg(verus_keep_ghost)]
        proof! {
            let now = texts(keys@);
            assert(now =~= held.push(key@));
            one_more_key(held, key@);
            assert(written(now) + reader.rest() =~= written(held) + ahead);
            assert forall|i: int, j: int| 0 <= i < j < now.len() implies before(#[trigger] now[i], #[trigger] now[j]) by {
                if j < held.len() {
                    assert(before(held[i], held[j]));
                } else if i < held.len() - 1 {
                    assert(before(held[i], held[held.len() - 1]));
                    transitive(held[i], held.last(), key@);
                }
            }
        }
    }
    Some(keys)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn keys_are_listed_only_in_their_order_and_only_as_many_as_there_are() {
        let frame: Vec<u8> = [b"a".as_slice(), b"b"].iter().flat_map(|key| [&(key.len() as u64).to_be_bytes()[..], key].concat()).collect();
        assert_eq!(listed(&mut Reader::new(&frame), 2), Some(vec![b"a".as_slice(), b"b"]));
        assert_eq!(listed(&mut Reader::new(&frame), 3), None);
        let twice = [&frame[..9], &frame[..9]].concat();
        assert_eq!(listed(&mut Reader::new(&twice), 2), None);
    }
}
