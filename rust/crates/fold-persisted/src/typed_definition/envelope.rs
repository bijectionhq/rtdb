//! The versioned prefix of a typed registry cell.
//! The payload is opaque here so that reading back a write preserves every byte supplied by the JSON codec.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: typed_registry = RTDB.Recovery.StoredRecords.registryKey
    pub(super) closed spec fn registry_key_spec(schema: Seq<u8>, table: Seq<u8>) -> Seq<u8> {
        schema + (seq![46u8] + table)
    }

    // lean-link: typed_registry = RTDB.Recovery.StoredRecords.registryPayload
    pub(super) open spec fn payload_spec(front: Seq<u8>, bytes: Seq<u8>, body: Seq<u8>) -> bool {
        bytes == front + body
    }

    /// The 64-bit FNV-1a hash.
    #[verifier::opaque]
    pub(super) closed spec fn fingerprint_of(bytes: Seq<u8>) -> u64
        decreases bytes.len(),
    {
        if bytes.len() == 0 { 0xcbf29ce484222325u64 }
        else { (fingerprint_of(bytes.drop_last()) ^ (bytes.last() as u64)).wrapping_mul(0x100000001b3u64) }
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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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

/// Where a definition is looked up among those decoded. Two bodies may share it, so a hit still compares the bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fingerprint_of(bytes@)))]
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
pub(super) fn fingerprint(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { reveal(fingerprint_of); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            hash == fingerprint_of(bytes@.take(at as int)),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(fingerprint_of);
            let next = bytes@.take(at + 1);
            assert(next.drop_last() =~= bytes@.take(at as int));
            assert(next.last() == bytes@[at as int]);
        }
        hash = (hash ^ (bytes[at] as u64)).wrapping_mul(0x100000001b3u64);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(at as int) =~= bytes@); }
    hash
}

/// Whether the decoded definitions start over before one more is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held >= capacity,
))]
pub(super) fn starts_over(held: usize, capacity: usize) -> bool {
    held >= capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> raw@ == body@))]
pub(super) fn same_definition(raw: &[u8], body: &[u8]) -> bool {
    if raw.len() != body.len() { return false; }
    let same = raw.starts_with(body);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(raw@.take(body@.len() as int) =~= raw@);
        if same { assert(raw@ =~= body@); }
    }
    same
}

/// A replacement frees its own slot, even in a full cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    existing is Some ==> out == existing,
    existing is None && held < capacity ==> out is None,
    existing is None && held >= capacity && held > 0 ==> out == Some((held - 1) as usize),
    existing is None && held == 0 ==> out is None,
))]
pub(super) fn displaced_slot(existing: Option<usize>, held: usize, capacity: usize) -> Option<usize> {
    match existing {
        Some(index) => Some(index),
        None => if held >= capacity && held > 0 { Some(held - 1) } else { None },
    }
}
