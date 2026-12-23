//! Shared little-endian framing and fixed-width packing for 128-row series pages.
use crate::{field, timeseries::damaged};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod bit_lanes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod page_codes;
use bit_lanes::{Carry, eight};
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

pub(crate) fn pack(out: &mut Vec<u8>, values: impl IntoIterator<Item = u64>, width: u8) {
    let mut carry = Carry::new();
    for value in values { carry.push(out, value, u32::from(width)); }
    carry.finish(out);
}

pub(crate) struct Packed<'a> {
    data: &'a [u8],
    width: usize,
}

impl<'a> Packed<'a> {
    pub(crate) fn parse(input: &mut &'a [u8], n: usize, width: u8) -> Result<Self> {
        if width > 64 || n > ROWS {
            return Err(damaged("Invalid series bit width or page length"));
        }
        let width = width as usize;
        let bits = n * width;
        let data = take(input, bits.div_ceil(8))?;
        if bits % 8 != 0 && data.last().is_some_and(|last| last >> (bits % 8) != 0) {
            return Err(damaged("Nonzero series padding"));
        }
        Ok(Self { data, width })
    }

    /// Eight codes occupy exactly width bytes. Each lane can be extracted independently. Lanes past the last code of the
    /// page read zero.
    pub(crate) fn unpack(&self, out: &mut [u64]) {
        if self.width == 0 {
            out.fill(0);
            return;
        }
        for (group, codes) in self.data.chunks(self.width).zip(out.chunks_mut(8)) {
            for (to, code) in codes.iter_mut().zip(eight(group, self.width)) { *to = code; }
        }
    }
}
