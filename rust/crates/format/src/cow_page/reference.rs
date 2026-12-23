//! Allocated copy-on-write page references. The 24-byte allocation
//! occurs both in a root's wire image and in each Arrow branch row.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;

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

#[derive(Clone, Copy)]
pub(super) struct Reference<'a> {
    pub database: [u8; 16],
    pub sequence: u64,
    pub digest: [u8; 32],
    pub length: u64,
    pub height: u8,
    pub summary: &'a [u8],
}

#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(super) enum Invalid {
    Magic,
    TruncatedAddress,
    AddressWidth,
    Database,
    TruncatedDescriptor,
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

impl Reference<'_> {
    pub(super) open spec fn wire(self) -> Seq<u8> {
        MAGIC@ + self.database@ + big_endian::bytes(self.sequence) + self.digest@
            + big_endian::bytes(self.length) + seq![self.height] + self.summary@
    }

    pub(super) open spec fn valid(self) -> bool {
        allowed_database(self.database@) && bounds(self.height, self.length)
    }
}

pub(super) open spec fn complete(bytes: Seq<u8>) -> bool {
    &&& bytes.len() >= 73
    &&& bytes.take(8) == MAGIC@
    &&& allowed_database(bytes.subrange(8, 24))
    &&& bounds(bytes[72], big_endian::value(bytes.skip(64)))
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
    ensures out@ == database@ + big_endian::bytes(sequence),
))]
pub(super) fn allocation(database: &[u8; 16], sequence: u64) -> [u8; ALLOCATION_BYTES] {
    let mut bytes = [0; ALLOCATION_BYTES];
    bytes[..16].copy_from_slice(database);
    bytes[16..].copy_from_slice(&big_endian::encode(sequence));
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> (bytes@.len() == 24 && allowed_database(bytes@.take(16))),
        out matches Ok((id, n)) ==> allowed_database(id@) && bytes@ == id@ + big_endian::bytes(n),
))]
pub(super) fn open_allocation(bytes: &[u8]) -> Result<([u8; 16], u64), Invalid> {
    if bytes.len() != ALLOCATION_BYTES { return Err(Invalid::AddressWidth); }
    let mut database = [0; 16];
    database.copy_from_slice(&bytes[..16]);
    if !valid_database(&database) { return Err(Invalid::Database); }
    let (sequence, _) = big_endian::split(&bytes[16..]).unwrap();
    Ok((database, sequence))
}

impl Reference<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == self.wire(), out@.len() == ROOT_REF_FIXED_BYTES + self.summary@.len(),
    ))]
    pub(super) fn encode(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(ROOT_REF_FIXED_BYTES.saturating_add(self.summary.len()));
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&allocation(&self.database, self.sequence));
        bytes.extend_from_slice(&self.digest);
        bytes.extend_from_slice(&big_endian::encode(self.length));
        bytes.push(self.height);
        bytes.extend_from_slice(self.summary);
        bytes
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> complete(bytes@),
        out matches Ok(root) ==> root.valid() && bytes@ == root.wire(),
))]
pub(super) fn decode(bytes: &[u8]) -> Result<Reference<'_>, Invalid> {
    if bytes.len() < 8 || bytes[..8] != MAGIC[..] { return Err(Invalid::Magic); }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(8) =~= MAGIC@); };
    if bytes.len() < 32 { return Err(Invalid::TruncatedAddress); }
    let (database, sequence) = open_allocation(&bytes[8..32])?;
    if bytes.len() < ROOT_REF_FIXED_BYTES { return Err(Invalid::TruncatedDescriptor); }
    let mut digest = [0; 32];
    digest.copy_from_slice(&bytes[32..64]);
    let (length, _) = big_endian::split(&bytes[64..]).unwrap();
    let height = bytes[72];
    if !in_bounds(height, length) { return Err(Invalid::Limits); }
    let root = Reference { database, sequence, digest, length, height, summary: &bytes[ROOT_REF_FIXED_BYTES..] };
    #[cfg(verus_keep_ghost)]
    proof! {
        let address = bytes@.subrange(8, 32);
        assert(address == database@ + big_endian::bytes(sequence));
        assert(address.skip(16) =~= big_endian::bytes(sequence));
        assert(bytes@.subrange(8, 24) =~= database@);
        assert(bytes@.subrange(24, 32) =~= big_endian::bytes(sequence));
        assert(bytes@.subrange(32, 64) =~= digest@);
        assert(bytes@.subrange(64, 72) =~= big_endian::bytes(length));
        assert(bytes@ =~= root.wire());
    };
    Ok(root)
}
