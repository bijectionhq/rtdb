//! The opening of a frame: the leaf that commits to its record, and its public header.
//!
//! It is what remains when the salt and the plaintext of the record are erased. The leaf has 32 bytes and comes first, so the
//! rest is the header's. The Verus area is `header_image`.

#![allow(unexpected_cfgs)]

use rtdb_value::{error::Result, framing::Framing, record_field};

use super::header::FrameHeader;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::{layout::unwritten, local::no_local, wire::{refused, written}};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// An opening that can be held after the record's salt and plaintext are erased.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub struct FrameOpening {
    pub header: FrameHeader,
    pub record_leaf: [u8; 32],
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// `bytes` are the image of `opening`.
pub open spec fn opened(opening: FrameOpening, bytes: Seq<u8>) -> bool {
    &&& bytes.len() >= 32
    &&& opening.record_leaf@ == bytes.take(32)
    &&& written(opening.header, bytes.skip(32))
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    (out is None) == (bytes@.len() < 32),
    out matches Some((record_leaf, header)) ==> record_leaf@ == bytes@.take(32) && header@ == bytes@.skip(32),
))]
fn parted(bytes: &[u8]) -> Option<([u8; 32], &[u8])> {
    if bytes.len() < 32 { return None; }
    let (record_leaf, header) = bytes.split_at(32);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(record_leaf@ =~= bytes@.take(32));
        assert(header@ =~= bytes@.skip(32));
    }
    match record_field::fixed::<32>(record_leaf) {
        Some(record_leaf) => Some((record_leaf, header)),
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl FrameOpening {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out matches Ok(bytes) ==> opened(*self, bytes@)))]
    pub fn encode(&self) -> Result<Vec<u8>> {
        let header = match self.header.encode() {
            Ok(header) => header,
            Err(refusal) => return Err(refusal),
        };
        let mut bytes = Framing::new(&self.record_leaf);
        bytes.fixed(header.as_slice());
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(bytes@.take(32) =~= self.record_leaf@);
            assert(bytes@.skip(32) =~= header@);
        }
        Ok(bytes.into_bytes())
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out matches Ok(opening) ==> opened(opening, bytes@)
            && (!opening.header.readable() ==> unwritten(bytes@.skip(32)) && no_local(bytes@.skip(32))),
        out is Err ==> bytes@.len() < 32 || refused(bytes@.skip(32)),
    ))]
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let Some((record_leaf, header)) = parted(bytes) else { return Err(super::malformed()); };
        match FrameHeader::decode(header) {
            Ok(header) => Ok(Self { header, record_leaf }),
            Err(refusal) => Err(refusal),
        }
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out matches Ok(opening) ==> opening.header is Genesis && opened(opening, bytes@),
    ))]
    pub fn decode_genesis(bytes: &[u8]) -> Result<Self> {
        let Some((record_leaf, header)) = parted(bytes) else { return Err(super::malformed()); };
        match FrameHeader::decode_genesis(header) {
            Ok(header) => Ok(Self { header, record_leaf }),
            Err(refusal) => Err(refusal),
        }
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out matches Ok(opening) ==> !(opening.header is Genesis) && opened(opening, bytes@),
    ))]
    pub fn decode_continuing(bytes: &[u8]) -> Result<Self> {
        let Some((record_leaf, header)) = parted(bytes) else { return Err(super::malformed()); };
        match FrameHeader::decode_continuing(header) {
            Ok(header) => Ok(Self { header, record_leaf }),
            Err(refusal) => Err(refusal),
        }
    }
}
