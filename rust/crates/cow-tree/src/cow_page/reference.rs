//! Allocated copy-on-write page references. The 24-byte allocation
//! occurs both in a root's wire image and in each Arrow branch row.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::{CanonicalCodec, image, read_image};
#[cfg(verus_keep_ghost)]
use rtdb_value::codec::{Image, Pair, image_spec};

use super::stored::{Allocation, Header};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAGIC: &[u8; 8] = &[b'R', b'T', b'D', b'B', b'C', b'O', b'W', b'2'];
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const ALLOCATION_BYTES: usize = 24;
/// Encoded reference width without trailing summary bytes.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const ROOT_REF_FIXED_BYTES: usize = 8 + ALLOCATION_BYTES + 32 + 8 + 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_PAGE_BYTES: u64 = 128 * 1024 * 1024;

pub(super) struct Reference<'a> {
    pub header: Header,
    pub summary: &'a [u8],
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Invalid {
    Magic,
    AddressWidth,
    Database,
    Truncated,
    Limits,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn allowed_database(id: Seq<u8>) -> bool {
    &&& id.len() == 16
    &&& (forall|i: int| 0 <= i < 16 ==> #[trigger] id[i] == 0)
        || (64 <= id[6] < 80 && 128 <= id[8] < 192)
}

pub(super) open spec fn bounds(height: u8, length: u64) -> bool {
    height <= 64 && 1 <= length <= 134217728
}

pub(super) open spec fn admitted(header: Header) -> bool {
    &&& header.magic@ == MAGIC@
    &&& allowed_database(header.allocation.database@)
    &&& bounds(header.height@[0], header.length)
}

impl Reference<'_> {
    pub(super) open spec fn wire(self) -> Seq<u8> { self.header.ahead(self.summary@) }

    pub(super) open spec fn valid(self) -> bool { admitted(self.header) }
}

/// Every header can be written, and all have one width.
pub(super) proof fn one_width(header: Header, rest: Seq<u8>)
    ensures header.fits(), header.ahead(rest).len() == ROOT_REF_FIXED_BYTES + rest.len(),
{
    reveal(Header::__codec_pack);
    reveal(Allocation::__codec_pack);
    reveal(Pair::__fits);
    reveal(Pair::__ahead);
}

/// Two references of the same bytes state the same.
pub(super) proof fn one_reference(a: Header, b: Header, rest: Seq<u8>, tail: Seq<u8>)
    requires a.ahead(rest) == b.ahead(tail),
    ensures
        a.magic@ == b.magic@,
        a.allocation.database@ == b.allocation.database@, a.allocation.sequence == b.allocation.sequence,
        a.digest@ == b.digest@, a.length == b.length, a.height@ == b.height@, rest == tail,
{
    one_width(a, rest);
    one_width(b, tail);
    a.exact(&b, rest, tail);
    reveal(Header::__codec_pack);
    reveal(Allocation::__codec_pack);
    reveal(Pair::__same);
}

/// The same for the address in a row of a branch page.
pub(super) proof fn one_allocation(a: Allocation, b: Allocation)
    ensures
        a.fits(),
        image_spec(&a) == image_spec(&b) ==> a.database@ == b.database@ && a.sequence == b.sequence,
{
    reveal(Allocation::__codec_pack);
    reveal(Pair::__fits);
    reveal(Pair::__same);
    if image_spec(&a) == image_spec(&b) { a.exact(&b, Seq::empty(), Seq::empty()); }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounds(height, length),
))]
pub(super) fn in_bounds(height: u8, length: u64) -> bool {
    height <= 64 && length != 0 && length <= MAX_PAGE_BYTES
}

/// Allocation names admit the nil sentinel or a variant 10, version 4 UUID.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allowed_database(id@),
))]
pub(super) fn valid_database(id: &[u8; 16]) -> bool {
    if id[6] >= 64 && id[6] < 80 && id[8] >= 128 && id[8] < 192 { return true; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 16,
            !(64 <= id@[6] < 80 && 128 <= id@[8] < 192),
            forall|j: int| 0 <= j < i ==> #[trigger] id@[j] == 0,
        decreases 16 - i,
    ))]
    while i < 16 {
        if id[i] != 0 { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(read) ==> allowed_database(read.database@) && bytes@ == image_spec(&read),
        out is Err ==> forall|other: Allocation| allowed_database(other.database@) ==> #[trigger] image_spec(&other) != bytes@,
))]
pub(super) fn open_allocation(bytes: &[u8]) -> Result<Allocation, Invalid> {
    let read = match read_image::<Allocation>(bytes) {
        Ok(read) => read,
        Err(_) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: Allocation| allowed_database(other.database@) implies
                    #[trigger] image_spec(&other) != bytes@ by { one_allocation(other, other); }
            }
            return Err(Invalid::AddressWidth);
        },
    };
    if !valid_database(&read.database) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: Allocation| allowed_database(other.database@) implies
                #[trigger] image_spec(&other) != bytes@ by { one_allocation(other, read); }
        }
        return Err(Invalid::Database);
    }
    Ok(read)
}

impl Reference<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == self.wire(), out@.len() == ROOT_REF_FIXED_BYTES + self.summary@.len(),
    ))]
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut bytes = image(&self.header);
        #[cfg(verus_keep_ghost)]
        proof! {
            one_width(self.header, self.summary@);
            assert(self.header.ahead(self.summary@) == bytes@ + self.summary@);
        }
        bytes.extend_from_slice(self.summary);
        bytes
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(root) ==> root.valid() && bytes@ == root.wire(),
        out is Err ==> forall|other: Header, rest: Seq<u8>| admitted(other) ==> #[trigger] other.ahead(rest) != bytes@,
))]
pub(super) fn decode(bytes: &[u8]) -> Result<Reference<'_>, Invalid> {
    let (header, summary) = match Header::restore(bytes) {
        Ok(read) => read,
        Err(_) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: Header, rest: Seq<u8>| admitted(other) implies
                    #[trigger] other.ahead(rest) != bytes@ by { one_width(other, rest); }
            }
            return Err(Invalid::Truncated);
        },
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: Header, rest: Seq<u8>| admitted(other) && !admitted(header) implies
            #[trigger] other.ahead(rest) != bytes@ by {
            if other.ahead(rest) == bytes@ { one_reference(other, header, rest, summary@); }
        }
        assert(header.magic@.subrange(0, 8) =~= header.magic@);
        assert(MAGIC@.subrange(0, 8) =~= MAGIC@);
    }
    if header.magic[..] != MAGIC[..] { return Err(Invalid::Magic); }
    if !valid_database(&header.allocation.database) { return Err(Invalid::Database); }
    if !in_bounds(header.height[0], header.length) { return Err(Invalid::Limits); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(header.magic@ =~= MAGIC@);
        assert(allowed_database(header.allocation.database@));
        assert(bounds(header.height@[0], header.length));
        assert(bytes@ == header.ahead(summary@));
    }
    Ok(Reference { header, summary })
}
