//! Canonical sixteen-byte database-local erasure identity.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
use rtdb_value::big_endian;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn wire(position: u64, ordinal: u32) -> Seq<u8> {
        big_endian::bytes(position) + seq![
            (ordinal >> 24u32) as u8, (ordinal >> 16u32) as u8,
            (ordinal >> 8u32) as u8, ordinal as u8, 0u8, 0u8, 0u8, 0u8,
        ]
    }

    pub open spec fn operation(id: Seq<u8>) -> u32 {
        ((id[8] as u32) << 24u32) | ((id[9] as u32) << 16u32)
            | ((id[10] as u32) << 8u32) | id[11] as u32
    }

    pub open spec fn valid(id: Seq<u8>) -> bool {
        id.len() == 16 && big_endian::value(id) > 0 && id.skip(12) == seq![0u8, 0u8, 0u8, 0u8]
    }

    pub proof fn fields(position: u64, ordinal: u32)
        ensures
            wire(position, ordinal).len() == 16,
            big_endian::value(wire(position, ordinal)) == position,
            operation(wire(position, ordinal)) == ordinal,
            valid(wire(position, ordinal)) == (position > 0),
    {
        let id = wire(position, ordinal);
        big_endian::value_bytes(position);
        assert(id.skip(12) =~= seq![0u8, 0u8, 0u8, 0u8]);
        assert(((((ordinal >> 24u32) as u8 as u32) << 24u32)
            | (((ordinal >> 16u32) as u8 as u32) << 16u32)
            | (((ordinal >> 8u32) as u8 as u32) << 8u32)
            | (ordinal as u8 as u32)) == ordinal) by (bit_vector);
    }

    pub proof fn canonical(id: Seq<u8>)
        requires valid(id),
        ensures wire(big_endian::value(id), operation(id)) == id,
    {
        big_endian::bytes_value(id);
        let a = id[8];
        let b = id[9];
        let c = id[10];
        let d = id[11];
        let ordinal = operation(id);
        assert((ordinal >> 24u32) as u8 == a
            && (ordinal >> 16u32) as u8 == b
            && (ordinal >> 8u32) as u8 == c
            && ordinal as u8 == d
        ) by (bit_vector) requires ordinal == (((a as u32) << 24u32) | ((b as u32) << 16u32)
            | ((c as u32) << 8u32) | d as u32);
        assert(id == id.take(12) + id.skip(12));
        assert(wire(big_endian::value(id), ordinal) =~= id);
    }
}

/// Encode the batch position and operation ordinal without checking commitment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == wire(position.0, ordinal),
))]
pub fn erasure_id(position: Version, ordinal: u32) -> [u8; 16] {
    let p = big_endian::encode(position.0);
    let id = [
        p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7],
        (ordinal >> 24) as u8, (ordinal >> 16) as u8,
        (ordinal >> 8) as u8, ordinal as u8, 0, 0, 0, 0,
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(id@ =~= wire(position.0, ordinal)); }
    id
}

/// Decode exactly one positive position and ordinal with a zero reserved suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == valid(id@),
        out matches Some((position, ordinal)) ==> position.0 > 0
            && position.0 == big_endian::value(id@) && ordinal == operation(id@)
            && id@ == wire(position.0, ordinal),
))]
pub fn erasure_of(id: [u8; 16]) -> Option<(Version, u32)> {
    let (position, _) = big_endian::split(&id)?;
    if position == 0 || id[12] != 0 || id[13] != 0 || id[14] != 0 || id[15] != 0 { return None; }
    let ordinal = (id[8] as u32) << 24 | (id[9] as u32) << 16 | (id[10] as u32) << 8 | id[11] as u32;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(id@.skip(12) =~= seq![0u8, 0u8, 0u8, 0u8]);
        canonical(id@);
    }
    Some((Version(position), ordinal))
}

/// Read the fixed-width identifier before inspecting its fields.
/// The status endpoint distinguishes wrong width from an unknown operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (data@.len() == 16),
        out matches Some(id) ==> id@ == data@,
))]
pub fn erasure_bytes(data: &[u8]) -> Option<[u8; 16]> {
    if data.len() != 16 { return None; }
    let mut id = [0u8; 16];
    id.copy_from_slice(data);
    Some(id)
}

/// An operation can pay only an obligation of the batch that issued it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (valid(id@) && big_endian::value(id@) == position.0),
        out matches Some(ordinal) ==> position.0 > 0 && ordinal == operation(id@)
            && id@ == wire(position.0, ordinal),
))]
pub fn erasure_at(id: [u8; 16], position: Version) -> Option<u32> {
    let (issued, ordinal) = erasure_of(id)?;
    if issued.0 != position.0 { return None; }
    Some(ordinal)
}
