//! Shared little-endian framing and fixed-width packing for 128-row series pages.
use crate::timeseries::damaged;
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod bit_lanes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod code_frame;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) mod float_frame;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod page_codes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) mod stream;
use code_frame::{Misread, Packed, unpack};
pub(crate) use code_frame::pack;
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
    let count = usize::try_from(stream.count).map_err(|_| damaged("Series count exceeds address space"))?;
    Ok((count, stream.body))
}

fn truncated() -> Anomaly { damaged("Truncated series page") }

/// The bytes of the next `count` codes at `width`.
pub(crate) fn packed<'a>(input: &mut &'a [u8], count: usize, width: u8) -> Result<Packed<'a>> {
    match unpack(input, count, width) {
        Ok(packed) => Ok(packed),
        Err(Misread::Shape) => Err(damaged("Invalid series bit width or page length")),
        Err(Misread::Truncated) => Err(truncated()),
        Err(Misread::Padding) => Err(damaged("Nonzero series padding")),
    }
}
