//! The versioned prefix of a typed registry cell.
//! The payload is opaque here so that reading back a write preserves every byte supplied by the JSON codec.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: typed_registry = RTDB.Recovery.StoredRecords.registryKey
    pub(super) open spec fn registry_key_spec(schema: Seq<u8>, table: Seq<u8>) -> Seq<u8> {
        schema + (seq![46u8] + table)
    }

    // lean-link: typed_registry = RTDB.Recovery.StoredRecords.registryPayload
    pub(super) open spec fn payload_spec(front: Seq<u8>, bytes: Seq<u8>, body: Seq<u8>) -> bool {
        bytes == front + body
    }
}

/// The binary entity id of the definition row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == registry_key_spec(schema@, table@)))]
pub(super) fn registry_key(schema: &[u8], table: &[u8]) -> Vec<u8> {
    let mut key = Vec::new();
    key.extend_from_slice(schema);
    key.push(b'.');
    key.extend_from_slice(table);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= registry_key_spec(schema@, table@)); }
    key
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ENCODING: &[u8; 22] = &[
    b'r', b't', b'd', b'b', b'.', b't', b'y', b'p', b'e', b'd', b'.',
    b'd', b'e', b'f', b'i', b'n', b'i', b't', b'i', b'o', b'n', 1,
];

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Invalid { Missing, Format }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == ENCODING@))]
pub(super) fn begin() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(ENCODING.len());
    bytes.extend_from_slice(ENCODING);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(Invalid::Missing) <==> cell is None,
    cell matches Some(bytes) ==> (out is Ok <==>
        bytes@.len() >= ENCODING@.len() && bytes@.take(ENCODING@.len() as int) == ENCODING@),
    out matches Ok(rest) ==> cell is Some && payload_spec(ENCODING@, cell->0@, rest@),
))]
#[allow(clippy::indexing_slicing, reason = "The complete prefix has been checked.")]
pub(super) fn payload(cell: Option<&[u8]>) -> Result<&[u8], Invalid> {
    let bytes = match cell { Some(bytes) => bytes, None => return Err(Invalid::Missing) };
    if bytes.len() < ENCODING.len() || !bytes.starts_with(ENCODING) {
        return Err(Invalid::Format);
    }
    let rest = &bytes[ENCODING.len()..];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.take(ENCODING@.len() as int) =~= ENCODING@);
        assert(bytes@ =~= ENCODING@ + rest@);
    }
    Ok(rest)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_current_header_releases_the_suffix() {
        assert_eq!(payload(None), Err(Invalid::Missing));
        let mut bytes = begin();
        for end in 0..bytes.len() {
            assert_eq!(payload(Some(&bytes[..end])), Err(Invalid::Format));
        }
        assert_eq!(payload(Some(&bytes)), Ok(&[][..]));
        bytes.extend_from_slice(&[0, 1, 255]);
        assert_eq!(payload(Some(&bytes)), Ok(&[0, 1, 255][..]));
        for i in 0..ENCODING.len() {
            bytes[i] ^= 1;
            assert_eq!(payload(Some(&bytes)), Err(Invalid::Format));
            bytes[i] ^= 1;
        }
    }
}
