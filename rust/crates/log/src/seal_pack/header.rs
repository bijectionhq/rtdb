//! The pack header determines one complete layout. Check the physical
//! coordinates and exact object length before any indexed reads.

#![allow(unexpected_cfgs)]

use super::{cuts::Cuts, seek};
use logkeeper_contract::Lsn;
use logkeeper_primitives::big_endian;
use std::ops::Range;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAGIC: &[u8; 11] = &[b'R', b'T', b'D', b'B', b'-', b'S', b'E', b'A', b'L', b'S', 5];
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const INDEX_STRIDE: u32 = 256;

/// Upper bound on the number of records in a placed segment.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_RECORDS: u64 = 1 << 20;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const HEADER_BYTES: u64 = 11 + 29;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Header {
    pub(super) first: Lsn,
    pub(super) last: Lsn,
    pub(super) count: u32,
    pub(super) genesis_bytes: u32,
    pub(super) opening_bytes: u32,
    pub(super) birth: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Header {
    pub(super) open spec fn frames(&self) -> int {
        self.last.0 - self.first.0 + 1
    }

    pub closed spec fn bounds(&self) -> bool {
        &&& 0 < self.first.0 <= self.last.0
        &&& 0 < self.count <= self.frames() <= 1048576
    }

    pub(super) proof fn limits(&self)
        requires self.bounds(),
        ensures
            0 < self.first.0 <= self.last.0,
            0 < self.count <= self.frames() <= 1048576,
            self.sparse().total == self.frames(),
            self.sparse().count == 1 + (self.count - 1) / 256,
            (self.sparse().count - 1) * 256 < self.count <= self.sparse().count * 256,
    {}

    pub(super) open spec fn sparse(&self) -> Cuts {
        Cuts { count: (1 + (self.count - 1) / 256) as u32, total: self.frames() as u32 }
    }

    pub(super) open spec fn valid(&self, genesis_min: int, other_min: int) -> bool {
        &&& self.bounds()
        &&& self.genesis_bytes > 0
        &&& seek::known(self.count as int, self.frames(), 0, self.birth)
        &&& self.opening_bytes >= if self.birth { genesis_min + (self.frames() - 1) * other_min }
            else { self.frames() * other_min }
    }

    pub(super) open spec fn payload_start(&self) -> int {
        40 + self.genesis_bytes + 4 * ((self.count - 1) / 256) + 4 * (self.frames() - 1)
    }

    pub(super) open spec fn size(&self) -> int {
        self.payload_start() + self.opening_bytes + 184 * self.count
    }

    pub closed spec fn marks_birth(&self) -> bool { self.birth }

    pub closed spec fn prefix_extent(&self, p: (Range<u64>, usize)) -> bool {
        &&& p.0.start == 40
        &&& p.0.end == 40 + self.genesis_bytes + 4 * ((self.count - 1) / 256)
        &&& p.1 == self.genesis_bytes
    }

    pub(super) open spec fn wire(&self) -> Seq<u8> {
        MAGIC@ + big_endian::word(self.first.0) + big_endian::word(self.last.0)
            + big_endian::word32(self.count) + big_endian::word32(self.genesis_bytes)
            + big_endian::word32(self.opening_bytes) + seq![if self.birth { 1u8 } else { 0u8 }]
    }

    pub(super) open spec fn framed(bytes: Seq<u8>) -> bool {
        bytes.len() == 40 && bytes.take(11) == MAGIC@ && bytes[39] <= 1
    }

    pub(super) open spec fn admits(
        &self, bytes: Seq<u8>, length: u64, first: Lsn, last: Lsn, genesis_min: u32, other_min: u32,
    ) -> bool {
        &&& self.wire() == bytes
        &&& self.first == first && self.last == last
        &&& self.valid(genesis_min as int, other_min as int)
        &&& self.size() == length
    }

    // At fixed opening floors an accepted header names one complete
    // object and one physical interval. Appending or truncating even a
    // single byte invalidates this header, regardless of the query.
    pub(super) proof fn exact_match(
        &self, other: &Self, bytes: Seq<u8>, length: u64, n: u64,
        first: Lsn, last: Lsn, from: Lsn, to: Lsn, genesis_min: u32, other_min: u32,
    )
        requires self.admits(bytes, length, first, last, genesis_min, other_min),
        ensures other.admits(bytes, n, from, to, genesis_min, other_min) ==
            (self == other && n == length && from == first && to == last),
    {
        if self.wire() == other.wire() { self.injective(other); }
    }

    pub(super) proof fn recover(&self)
        ensures ({
            let b = self.wire();
            &&& Self::framed(b)
            &&& big_endian::value(b.subrange(11, 19)) == self.first.0
            &&& big_endian::value(b.subrange(19, 27)) == self.last.0
            &&& big_endian::value32(b.subrange(27, 31)) == self.count
            &&& big_endian::value32(b.subrange(31, 35)) == self.genesis_bytes
            &&& big_endian::value32(b.subrange(35, 39)) == self.opening_bytes
            &&& self.birth == (b[39] == 1)
        }),
    {
        let b = self.wire();
        assert(b.take(11) =~= MAGIC@);
        assert(b.subrange(11, 19) =~= big_endian::word(self.first.0));
        assert(b.subrange(19, 27) =~= big_endian::word(self.last.0));
        assert(b.subrange(27, 31) =~= big_endian::word32(self.count));
        assert(b.subrange(31, 35) =~= big_endian::word32(self.genesis_bytes));
        assert(b.subrange(35, 39) =~= big_endian::word32(self.opening_bytes));
        big_endian::read_back(self.first.0);
        big_endian::read_back(self.last.0);
        big_endian::read_back32(self.count);
        big_endian::read_back32(self.genesis_bytes);
        big_endian::read_back32(self.opening_bytes);
    }

    pub(super) proof fn injective(&self, other: &Self)
        requires self.wire() == other.wire(),
        ensures self == other,
    {
        self.recover();
        other.recover();
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Header {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.marks_birth()))]
    pub fn birth(&self) -> bool { self.birth }

    /// Translate the inclusive physical interval before narrowing either endpoint.
    /// The two outer cuts are implicit, so a singleton pack needs no offset words.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.bounds(),
        ensures
            out.is_some() == (self.first.0 <= first.0 <= last.0 <= self.last.0),
            out matches Some((from, to, a, b)) ==> {
                &&& self.first.0 + from == first.0
                &&& self.first.0 + to == last.0
                &&& from <= to < self.frames()
                &&& a == if from == 0 { 0int } else { from - 1 }
                &&& b == if to + 1 == self.frames() { to as int } else { to + 1 }
                &&& a <= b < self.frames()
                &&& (a == b) == (self.first.0 == self.last.0)
            },
    ))]
    pub(super) fn opening_cuts(&self, first: Lsn, last: Lsn) -> Option<(u32, u32, u32, u32)> {
        if first.0 < self.first.0 || first.0 > last.0 || last.0 > self.last.0 { return None; }
        let from = (first.0 - self.first.0) as u32;
        let to = (last.0 - self.first.0) as u32;
        let (a, b) = self.openings().span(from, to)?;
        Some((from, to, a, b))
    }

    /// Fetch genesis and the sparse index together, splitting at the
    /// returned length even when the index occupies no bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.bounds(),
        ensures self.prefix_extent(out),
    ))]
    pub fn prefix(&self) -> (Range<u64>, usize) {
        (HEADER_BYTES..self.index().end, self.genesis_bytes as usize)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.bounds(),
        ensures out.count == self.frames(), out.total == self.opening_bytes,
    ))]
    pub(super) fn openings(&self) -> Cuts {
        Cuts { count: (self.last.0 - self.first.0 + 1) as u32, total: self.opening_bytes }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.bounds(),
        ensures
            out == self.sparse(),
            out.count == 1 + (self.count - 1) / 256,
            (out.count - 1) * 256 < self.count <= out.count * 256,
            out.total == self.frames(),
    ))]
    pub(super) fn indexed(&self) -> Cuts {
        Cuts { count: 1 + (self.count - 1) / INDEX_STRIDE, total: self.openings().count }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.bounds(),
        ensures
            out.start == 40 + self.genesis_bytes,
            out.end == out.start + 4 * ((self.count - 1) / 256),
    ))]
    pub(super) fn index(&self) -> Range<u64> {
        let start = HEADER_BYTES + u64::from(self.genesis_bytes);
        start..start + self.indexed().bytes()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.bounds(),
        ensures out == self.payload_start(),
    ))]
    pub(super) fn offsets_end(&self) -> u64 {
        self.index().end + self.openings().bytes()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.bounds(),
        ensures out == self.payload_start() + self.opening_bytes,
    ))]
    pub(super) fn seals_start(&self) -> u64 {
        self.offsets_end() + u64::from(self.opening_bytes)
    }

    /// Validate the shape before using any unchecked table arithmetic.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == self.valid(genesis_min as int, other_min as int),
        out matches Some(n) ==> n == self.size(),
    ))]
    pub(super) fn measured(&self, genesis_min: u32, other_min: u32) -> Option<u64> {
        #[cfg(verus_keep_ghost)]
        proof! { assert(MAX_RECORDS == 1048576) by (bit_vector); }
        if self.first.0 == 0 || self.first.0 > self.last.0 || self.genesis_bytes == 0
            || self.last.0 - self.first.0 >= MAX_RECORDS
        {
            return None;
        }
        let frames = self.last.0 - self.first.0 + 1;
        if !seek::fits(self.count, frames, self.birth) { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.bounds());
            assert(frames * other_min <= u64::MAX) by (nonlinear_arith)
                requires frames <= 1048576;
            assert(genesis_min + (frames - 1) * other_min <= u64::MAX) by (nonlinear_arith)
                requires 1 <= frames <= 1048576;
        }
        let minimum = if self.birth {
            u64::from(genesis_min) + (frames - 1) * u64::from(other_min)
        } else {
            frames * u64::from(other_min)
        };
        if u64::from(self.opening_bytes) < minimum { return None; }
        #[cfg(verus_keep_ghost)]
        proof! { logkeeper_contract::batch_wire::sizes(); }
        let (_, end) = seek::extent(self.seals_start(), self.count, 0, usize::MAX)?;
        Some(end)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(out)@ == old(out)@ + self.wire(),
    ))]
    pub(super) fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&big_endian::bytes(self.first.0));
        out.extend_from_slice(&big_endian::bytes(self.last.0));
        out.extend_from_slice(&big_endian::bytes32(self.count));
        out.extend_from_slice(&big_endian::bytes32(self.genesis_bytes));
        out.extend_from_slice(&big_endian::bytes32(self.opening_bytes));
        out.push(if self.birth { 1 } else { 0 });
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= old(out)@ + self.wire()); }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == Self::framed(bytes@),
        out matches Some(h) ==> h.wire() == bytes@,
    ))]
    fn parse(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != HEADER_BYTES as usize || bytes[..11] != MAGIC[..] || bytes[39] > 1 {
            return None;
        }
        let h = Self {
            first: Lsn(big_endian::read_word(&bytes[11..19])),
            last: Lsn(big_endian::read_word(&bytes[19..27])),
            count: big_endian::read32(&bytes[27..31]),
            genesis_bytes: big_endian::read32(&bytes[31..35]),
            opening_bytes: big_endian::read32(&bytes[35..39]),
            birth: bytes[39] == 1,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bytes@.take(11) =~= MAGIC@);
            big_endian::canonical_field(bytes@.subrange(11, 19));
            big_endian::canonical_field(bytes@.subrange(19, 27));
            big_endian::canonical_field32(bytes@.subrange(27, 31));
            big_endian::canonical_field32(bytes@.subrange(31, 35));
            big_endian::canonical_field32(bytes@.subrange(35, 39));
            assert(h.wire() =~= bytes@);
        }
        Some(h)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|h: Self| #[trigger] h.admits(bytes@, length, first, last, genesis_min, other_min)
            == (out == Some(h)),
    ))]
    pub(super) fn matched(
        bytes: &[u8], length: u64, first: Lsn, last: Lsn, genesis_min: u32, other_min: u32,
    ) -> Option<Self> {
        let parsed = Self::parse(bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|h: Self| #[trigger] h.admits(bytes@, length, first, last, genesis_min, other_min)
                implies parsed == Some(h) by {
                h.recover();
                assert(parsed.is_some());
                h.injective(&parsed.unwrap());
            }
        }
        let header = parsed?;
        if header.first.0 != first.0 || header.last.0 != last.0
            || header.measured(genesis_min, other_min)? != length
        {
            return None;
        }
        Some(header)
    }
}
