//! Shared little-endian framing and fixed-width packing for 128-row series pages.
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

pub(crate) fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_schema_vocab::errors::INVALID_EVENT_DATA, message.to_string())
}

pub(crate) fn damaged(message: impl rtdb_value::error::Wording) -> Anomaly { crate::errors::CORRUPT_SERIES_BLOCK.says(message) }

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bit_lanes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod code_frame;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod float_frame;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_codes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod stream;
#[cfg(verus_keep_ghost)]
pub(crate) use code_frame::{all_narrow, one_reading_of_codes, packs};
#[cfg(verus_keep_ghost)]
pub(crate) use page_codes::{a_page_has_one_reading, coded, gap, wrapped};
pub(crate) use code_frame::{Misread as Unpacked, pack, unpack};
pub(crate) use page_codes::{ROWS, above, apart_of, code_rows, exceptions_of, raised, rows_of, run_end, width_of};
use stream::{CHECK, read_envelope};
pub(crate) use stream::begin;

/// Closes a stream with the first bytes of its digest.
pub(crate) fn seal(mut bytes: Vec<u8>) -> Vec<u8> {
    let digest = Sha256::digest(&bytes);
    bytes.extend(digest.iter().take(CHECK));
    bytes
}

/// How many values a stream has, and its body.
pub(crate) fn open<'a>(bytes: &'a [u8], magic: &[u8; 4]) -> Result<(usize, &'a [u8])> {
    let Some(stream) = read_envelope(bytes, magic).filter(|stream| Sha256::digest(stream.signed).starts_with(stream.check)) else {
        return Err(damaged("Invalid series stream envelope or checksum"));
    };
    let count = stream::native_count(stream.count).ok_or_else(|| damaged("Series count exceeds address space"))?;
    Ok((count, stream.body))
}

pub(crate) fn unpacked(why: Unpacked) -> Anomaly {
    damaged(match why {
        Unpacked::Shape => "Invalid series bit width or page length",
        Unpacked::Truncated => "Truncated series page",
        Unpacked::Padding => "Nonzero series padding",
    })
}
