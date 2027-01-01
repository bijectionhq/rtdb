//! What a slot of a key bucket holds, by its bytes.
//!
//! A slot holds a wrapped generation behind one tag, or exactly the tombstone. Any other bytes are neither: they say neither
//! that the key is destroyed nor that there is none. `verification/verus/stored_key` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::format_tag::body;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
const LIVE: &[u8; 12] = b"rtdb/key/v1\0";
#[cfg_attr(verus_keep_ghost, verus_verify)]
const TOMBSTONE: &[u8; 22] = b"rtdb/key-destroyed/v1\0";

/// Each tag ends in its only NUL byte, which is what tells the two apart.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
const _: () = {
    rtdb_storage_encoding::format_tag::named(LIVE);
    rtdb_storage_encoding::format_tag::named(TOMBSTONE);
};

pub enum StoredKey<'a> {
    /// The wrapped generation.
    Live(&'a [u8]),
    Tombstone,
    Foreign,
}

#[cfg(verus_keep_ghost)]
verus! {

pub closed spec fn live_tag() -> Seq<u8> { LIVE@ }

pub closed spec fn tombstone_bytes() -> Seq<u8> { TOMBSTONE@ }

pub open spec fn opens(tag: Seq<u8>, bytes: Seq<u8>) -> bool {
    bytes.len() >= tag.len() && bytes.take(tag.len() as int) == tag
}

} // verus!

/// What `bytes` are. Only the exact tombstone says that the key is destroyed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Tombstone <==> bytes@ == tombstone_bytes(),
        out matches StoredKey::Live(wrapped) ==> bytes@ == live_tag() + wrapped@,
        out is Foreign <==> bytes@ != tombstone_bytes() && !opens(live_tag(), bytes@),
))]
pub fn read(bytes: &[u8]) -> StoredKey<'_> {
    match body(TOMBSTONE, bytes) {
        Some(rest) if rest.is_empty() => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@ =~= tombstone_bytes()); }
            return StoredKey::Tombstone;
        }
        _ => {}
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(tombstone_bytes().take(tombstone_bytes().len() as int) =~= tombstone_bytes());
    }
    match body(LIVE, bytes) {
        Some(wrapped) => StoredKey::Live(wrapped),
        None => StoredKey::Foreign,
    }
}

/// What a slot stores for a generation wrapped as `wrapped`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == live_tag() + wrapped@))]
pub fn live(wrapped: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(LIVE);
    bytes.extend_from_slice(wrapped);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= live_tag() + wrapped@); }
    bytes
}

/// What a slot stores in place of a destroyed generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == tombstone_bytes()))]
pub fn tombstone() -> &'static [u8] { TOMBSTONE }

/// Foreign bytes count as occupied and cannot confirm the exact copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held {
        None => absent,
        Some(StoredKey::Tombstone) => destroyed,
        Some(StoredKey::Live(_)) | Some(StoredKey::Foreign) => occupied,
    },
))]
pub(super) fn copy_state<S>(held: Option<StoredKey<'_>>, absent: S, destroyed: S, occupied: S) -> S {
    match held {
        None => absent,
        Some(StoredKey::Tombstone) => destroyed,
        Some(StoredKey::Live(_) | StoredKey::Foreign) => occupied,
    }
}
