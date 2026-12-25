//! Both staged-body formats consume canonical 64 KiB chunks. A clear
//! tree has one empty row for an empty body. Protected payload pages
//! are nonempty and each direct reference is charged exactly once.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(super) const BODY_PAGE_BYTES: usize = 64 * 1024;
/// RootRef with an empty summary, wrapped in a length-delimited protobuf field.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
const PROTECTED_PAGE_REFERENCE_BYTES: u64 = rtdb_format::cow_page::ROOT_REF_FIXED_BYTES as u64 + 2;

#[derive(Clone, Copy)]
pub(super) struct Pages {
    remaining: u64,
    index: u64,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub(super) open spec fn references(bytes: u64) -> int {
    (bytes as int + 65535) / 65536
}

impl Pages {
    pub(super) closed spec fn left(self) -> int { self.remaining as int }

    pub(super) closed spec fn ordinal(self) -> int { self.index as int }

    pub(super) open spec fn valid(self) -> bool {
        0 <= self.left() && 0 <= self.ordinal() && self.left() + self.ordinal() <= u64::MAX
    }

    pub(super) open spec fn accepts(self, length: u64) -> bool {
        &&& self.left() > 0 || self.ordinal() == 0
        &&& length == if self.left() > 65536 { 65536int } else { self.left() }
    }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == 75 * references(bytes),
))]
pub(super) fn reference_bytes(bytes: u64) -> u64 {
    if bytes == 0 { return 0; }
    let count = 1 + (bytes - 1) / BODY_PAGE_BYTES as u64;
    count * PROTECTED_PAGE_REFERENCE_BYTES
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out.valid(), out.left() == bytes, out.ordinal() == 0,
))]
pub(super) fn begin(bytes: u64) -> Pages {
    Pages { remaining: bytes, index: 0 }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Pages {
    /// Reject a short interior page, wrong final length or any trailing page.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ok =>
        requires old(self).valid(),
        ensures
            final(self).valid(),
            ok == old(self).accepts(length),
            ok ==> final(self).left() == old(self).left() - length
                && final(self).ordinal() == old(self).ordinal() + 1,
            !ok ==> *final(self) == *old(self),
    ))]
    fn consume(&mut self, length: u64) -> bool {
        if self.index != 0 && self.remaining == 0 { return false; }
        if length != self.remaining.min(BODY_PAGE_BYTES as u64) { return false; }
        self.remaining -= length;
        self.index += 1;
        true
    }

    /// Tree rows name successive indices from zero, even for an empty body.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ok =>
        requires old(self).valid(),
        ensures
            final(self).valid(),
            ok == (key@ == big_endian::bytes(old(self).ordinal() as u64)
                && old(self).accepts(length as u64)),
            ok ==> final(self).left() == old(self).left() - length
                && final(self).ordinal() == old(self).ordinal() + 1,
            !ok ==> *final(self) == *old(self),
    ))]
    pub(super) fn tree_row(&mut self, key: &[u8], length: usize) -> bool {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { big_endian::value_bytes(self.index); };
        let Some((index, suffix)) = big_endian::split(key) else { return false; };
        if index != self.index || !suffix.is_empty() { return false; }
        self.consume(length as u64)
    }

    /// Direct references are nonempty leaves with no summary.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ok =>
        requires old(self).valid(),
        ensures
            final(self).valid(),
            ok == (length > 0 && height == 0 && summary@.len() == 0 && old(self).accepts(length)),
            ok ==> final(self).left() == old(self).left() - length
                && final(self).ordinal() == old(self).ordinal() + 1,
            !ok ==> *final(self) == *old(self),
    ))]
    pub(super) fn protected(&mut self, length: u64, height: u8, summary: &[u8]) -> bool {
        length != 0 && height == 0 && summary.is_empty() && self.consume(length)
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures out == (self.ordinal() > 0 && self.left() == 0),
    ))]
    pub(super) fn complete(&self) -> bool {
        self.index != 0 && self.remaining == 0
    }
}
