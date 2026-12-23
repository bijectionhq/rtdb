//! Shared little-endian framing and fixed-width packing for 128-row series pages.
use crate::{field, timeseries::damaged};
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
use code_frame::{Misread, Packed, unpack};
pub(crate) use code_frame::pack;
pub(crate) use page_codes::{ROWS, above, apart_of, code_rows, exceptions_of, raised, rows_of, run_end, width_of};

/// The bytes of the digest that close a stream.
const CHECK: usize = 8;

pub(crate) fn seal(mut bytes: Vec<u8>) -> Vec<u8> {
    let digest = Sha256::digest(&bytes);
    bytes.extend(digest.iter().take(CHECK));
    bytes
}

pub(crate) fn open<'a>(bytes: &'a [u8], magic: &[u8; 4]) -> Result<(usize, &'a [u8])> {
    let Some((mut input, _, _)) = bytes
        .split_last_chunk::<CHECK>()
        .and_then(|(body, check)| Some((body.strip_prefix(magic)?, body, check)))
        .filter(|(_, body, check)| Sha256::digest(body).starts_with(*check))
    else {
        return Err(damaged("Invalid series stream signature or checksum"));
    };
    let count = usize::try_from(u64::from_le_bytes(read(&mut input)?))
        .map_err(|_| damaged("Series count exceeds address space"))?;
    if count > isize::MAX as usize / 8 {
        return Err(damaged("Series extent overflow"));
    }
    Ok((count, input))
}

pub(crate) fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    field::take(input, n).ok_or_else(truncated)
}

pub(crate) fn read<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    field::array(input).ok_or_else(truncated)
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
