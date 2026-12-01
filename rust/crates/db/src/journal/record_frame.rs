#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const COMPRESSED_RECORD_HEADER: &'static [u8; 6] = b"RTDBZ\x01";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_DECODED_RECORD_BYTES: usize = 64 * 1024 * 1024;

pub enum Frame<'a> {
    Plain(&'a [u8]),
    Compressed { bytes: &'a [u8], length: usize },
    Invalid,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn expanded_length(bytes: Seq<u8>) -> u32 {
        ((bytes[6] as u32) << 24u32) | ((bytes[7] as u32) << 16u32)
            | ((bytes[8] as u32) << 8u32) | (bytes[9] as u32)
    }

    pub open spec fn classifies(bytes: Seq<u8>, frame: Frame) -> bool {
        if bytes.len() < 6 || bytes.take(6) != COMPRESSED_RECORD_HEADER@ {
            frame matches Frame::Plain(record) && record@ == bytes
        } else if bytes.len() < 10 || expanded_length(bytes) == 0
            || expanded_length(bytes) > MAX_DECODED_RECORD_BYTES
        {
            frame is Invalid
        } else {
            frame matches Frame::Compressed { bytes: compressed, length }
                && length == expanded_length(bytes) && compressed@ == bytes.skip(10)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures classifies(bytes@, out)))]
pub(super) fn split(bytes: &[u8]) -> Frame<'_> {
    if !bytes.starts_with(COMPRESSED_RECORD_HEADER) {
        return Frame::Plain(bytes);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.take(6) =~= COMPRESSED_RECORD_HEADER@);
    };
    if bytes.len() < 10 {
        return Frame::Invalid;
    }
    let length = (((bytes[6] as u32) << 24u32) | ((bytes[7] as u32) << 16u32)
        | ((bytes[8] as u32) << 8u32) | (bytes[9] as u32)) as usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(length == expanded_length(bytes@)); };
    if length == 0 || length > MAX_DECODED_RECORD_BYTES {
        return Frame::Invalid;
    }
    Frame::Compressed { bytes: &bytes[10..], length }
}
