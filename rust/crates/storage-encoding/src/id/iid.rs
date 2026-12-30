//! The internal id of a row: sixteen bytes that its key follows from.
//!
//! `verification/verus/row_identity` mounts this file.

#![allow(unexpected_cfgs)]

use super::placed;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Ids are ordered as their bytes (`crate::iid_order`).
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the bytes alone.")]
#[derive(Clone, Copy, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Iid(pub [u8; 16]);

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default row identifier.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Iid {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|i: int| 0 <= i < 16 ==> #[trigger] out.0@[i] == 0,
    ))]
    fn default() -> Self { Self([0; 16]) }
}

/// Why bytes or a row have no iid.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum IidFault {
    Length,
    PastTheEnd,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl IidFault {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Length => "An IID contains exactly 16 bytes"@,
        Self::PastTheEnd => "Trie row exceeds IID vector length"@,
    }))]
    pub(super) fn text(self) -> &'static str {
        match self {
            Self::Length => "An IID contains exactly 16 bytes",
            Self::PastTheEnd => "Trie row exceeds IID vector length",
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Iid {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.0))]
    pub fn as_bytes(&self) -> &[u8; 16] { &self.0 }

    /// The iid of a placed row: its place's four bytes, then the first twelve of `home`, its iid at `Home`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0@ == place@ + home.0@.subrange(0, 12)))]
    pub fn placed(place: [u8; 4], home: &Self) -> Self { Self(placed::at(place, &home.0)) }

    /// The iid with exactly these bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> bytes@.len() == 16,
        out matches Ok(iid) ==> iid.0@ == bytes@,
        out matches Err(fault) ==> fault is Length,
    ))]
    pub(super) fn exactly(bytes: &[u8]) -> Result<Self, IidFault> {
        if bytes.len() != 16 { return Err(IidFault::Length); }
        let held = [
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ];
        #[cfg(verus_keep_ghost)]
        proof! { assert(held@ =~= bytes@); }
        Ok(Self(held))
    }

    /// The iid of row `row`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> row < iids@.len(),
        out matches Ok(iid) ==> iid == iids@[row as int],
        out matches Err(fault) ==> fault is PastTheEnd,
    ))]
    pub(super) fn of_row(iids: &[Self], row: u32) -> Result<Self, IidFault> {
        let row = row as usize;
        if row < iids.len() { Ok(iids[row]) } else { Err(IidFault::PastTheEnd) }
    }
}
