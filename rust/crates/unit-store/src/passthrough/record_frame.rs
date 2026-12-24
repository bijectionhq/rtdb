//! The byte before a plaintext record that names its format.
//!
//! A register is replaced as a whole, so a node can meet a record of a later format than its own. It refuses the record by this
//! byte before it reads the body: the same body can mean something else in another format. The Verus area is `record_frame`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why bytes are no record of the format that was asked for.
#[derive(Clone, Copy)]
pub(super) enum Unread {
    Empty,
    Foreign(u8),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of the record `body` in `format`.
pub(super) open spec fn record(format: u8, body: Seq<u8>) -> Seq<u8> { seq![format] + body }

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == record(format, body@)))]
pub(super) fn write(format: u8, body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(body.len().saturating_add(1));
    bytes.push(format);
    bytes.extend_from_slice(body);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= record(format, body@)); }
    bytes
}

/// The body of a record of `format`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ok(body) => bytes@ == record(format, body@),
    Err(Unread::Empty) => bytes@.len() == 0,
    Err(Unread::Foreign(found)) => found != format && bytes@.len() > 0 && bytes@[0] == found,
}))]
pub(super) fn read(bytes: &[u8], format: u8) -> Result<&[u8], Unread> {
    if bytes.len() == 0 { return Err(Unread::Empty); }
    let found = bytes[0];
    if found != format { return Err(Unread::Foreign(found)); }
    let (_, body) = bytes.split_at(1);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= record(format, body@)); }
    Ok(body)
}
