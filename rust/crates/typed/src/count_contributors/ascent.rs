#![allow(unexpected_cfgs)]

//! The keys of a set or a map as a frame carries them: each behind its length in eight big-endian bytes, and each after the
//! one before it. A set that is written in one order only has one form, so a frame does not say the same twice.
//! `verification/verus/frame_keys` mounts this file.

use std::cmp::Ordering;

use rtdb_value::{byte_reader::Reader, lex_native::compare};
#[cfg(verus_keep_ghost)]
use {rtdb_value::{big_endian, lex::before}, vstd::prelude::*};

/// The keys that were read so far, by the last of them.
pub(super) struct Ascent<'a> {
    last: Option<&'a [u8]>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A key behind its length.
pub(super) open spec fn key_bytes(key: Seq<u8>) -> Seq<u8> { big_endian::bytes(key.len() as u64) + key }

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
