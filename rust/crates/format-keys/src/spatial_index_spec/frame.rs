//! The stored form of a spatial declaration: a one, the length of the encoding's name in one byte, and the name.
//! `verification/verus/spatial_declaration` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An unpartitioned index and the full sixteen-column partition are both legal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (columns <= 16)))]
// lean-link: spatial_declaration = RTDB.Recovery.StoredRecords.spatialWidth
pub(super) fn partition_width(columns: usize) -> bool {
    columns <= 16
}

/// The caller inserts each name once and reports whether it was new.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bytes > 0 && !reserved && fresh)))]
// lean-link: spatial_declaration = RTDB.Recovery.StoredRecords.spatialColumn
pub(super) fn partition_column(bytes: usize, reserved: bool, fresh: bool) -> bool {
    fresh && bytes != 0 && !reserved
}

/// Why bytes are no declaration.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misread {
    Shape,
    Length,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn laid(name: Seq<u8>) -> Seq<u8> { seq![1u8, name.len() as u8] + name }

}

/// The declaration of the encoding `name`, or nothing where one byte does not hold its length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> name@.len() <= 255,
    out matches Some(bytes) ==> bytes@ == laid(name@),
))]
pub(super) fn write(name: &[u8]) -> Option<Vec<u8>> {
    if name.len() > 255 { return None; }
    let mut out: Vec<u8> = Vec::with_capacity(2 + name.len());
    out.push(1);
    out.push(name.len() as u8);
    out.extend_from_slice(name);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= laid(name@)); }
    Some(out)
}

/// The name in the declaration that `bytes` are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(name) ==> name@.len() <= 255 && bytes@ == laid(name@),
    out is Err ==> forall|name: Seq<u8>| name.len() <= 255 ==> bytes@ != #[trigger] laid(name),
))]
pub(super) fn read(bytes: &[u8]) -> Result<&[u8], Misread> {
    if bytes.len() < 2 || bytes[0] != 1 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|name: Seq<u8>| name.len() <= 255 implies bytes@ != #[trigger] laid(name) by {
                assert(laid(name)[0] == 1 && laid(name).len() >= 2);
            }
        }
        return Err(Misread::Shape);
    }
    if bytes.len() - 2 != bytes[1] as usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|name: Seq<u8>| name.len() <= 255 implies bytes@ != #[trigger] laid(name) by {
                assert(laid(name)[1] == name.len() as u8 && laid(name).len() == 2 + name.len());
            }
        }
        return Err(Misread::Length);
    }
    let (_, name) = bytes.split_at(2);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= laid(name@)); }
    Ok(name)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Misread {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Shape => "Malformed spatial index specification"@,
        Self::Length => "Truncated spatial encoding specification"@,
    }))]
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Shape => "Malformed spatial index specification",
            Self::Length => "Truncated spatial encoding specification",
        }
    }
}
