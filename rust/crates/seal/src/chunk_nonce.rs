//! The AES-256-GCM nonces of one frame. A frame draws its keys for one salt, and each chunk under them takes the nonce of
//! its ordinal.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::big_endian;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum chunks per framed object: 2^24.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_FRAME_CHUNKS: u64 = 16_777_216;

/// The nonces a sealing may encrypt under, each handed out once, in ordinal order. It cannot be copied or rewound.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct ChunkNonces {
    next: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn nonce(ordinal: u64) -> Seq<u8> {
    seq![0u8, 0u8, 0u8, 0u8] + big_endian::bytes(ordinal)
}

impl ChunkNonces {
    pub closed spec fn drawn(self) -> u64 { self.next }
}
}

/// The nonce chunk `ordinal` was sealed under, for opening it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == nonce(ordinal)))]
pub fn chunk_nonce(ordinal: u64) -> [u8; 12] {
    let word = big_endian::encode(ordinal);
    let out = [0, 0, 0, 0, word[0], word[1], word[2], word[3], word[4], word[5], word[6], word[7]];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= nonce(ordinal)); }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ChunkNonces {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.drawn() == 0))]
    pub fn new() -> Self {
        Self { next: 0 }
    }

    /// The next chunk's nonce, or `None` once the frame has used every one it may.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(bytes) => old(self).drawn() < MAX_FRAME_CHUNKS && bytes@ == nonce(old(self).drawn())
                && final(self).drawn() == old(self).drawn() + 1,
            None => old(self).drawn() >= MAX_FRAME_CHUNKS && final(self).drawn() == old(self).drawn(),
        },
    ))]
    pub fn draw(&mut self) -> Option<[u8; 12]> {
        if self.next >= MAX_FRAME_CHUNKS {
            return None;
        }
        let ordinal = self.next;
        self.next = ordinal + 1;
        Some(chunk_nonce(ordinal))
    }
}
