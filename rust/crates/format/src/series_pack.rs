//! Shared little-endian framing and fixed-width packing for 128-row series pages.
use crate::{field, timeseries::invalid};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

pub(crate) const ROWS: usize = 128;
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
        return Err(invalid("Invalid series stream signature or checksum"));
    };
    let count = usize::try_from(u64::from_le_bytes(read(&mut input)?))
        .map_err(|_| invalid("Series count exceeds address space"))?;
    if count > isize::MAX as usize / 8 {
        return Err(invalid("Series extent overflow"));
    }
    Ok((count, input))
}

pub(crate) fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    field::take(input, n).ok_or_else(truncated)
}

pub(crate) fn read<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    field::array(input).ok_or_else(truncated)
}

fn truncated() -> Anomaly { invalid("Truncated series page") }

pub(crate) fn pack(out: &mut Vec<u8>, values: impl IntoIterator<Item = u64>, width: u8) {
    let mut bits = 0u128;
    let mut used = 0;
    for v in values {
        bits |= u128::from(v) << used;
        used += width;
        while used >= 8 {
            out.push(bits as u8);
            bits >>= 8;
            used -= 8;
        }
    }
    if used != 0 {
        out.push(bits as u8);
    }
}

pub(crate) struct Packed<'a> {
    data: &'a [u8],
    width: usize,
}

impl<'a> Packed<'a> {
    pub(crate) fn parse(input: &mut &'a [u8], n: usize, width: u8) -> Result<Self> {
        if width > 64 || n > ROWS {
            return Err(invalid("Invalid series bit width or page length"));
        }
        let width = width as usize;
        let bits = n * width;
        let data = take(input, bits.div_ceil(8))?;
        if bits % 8 != 0 && data.last().is_some_and(|last| last >> (bits % 8) != 0) {
            return Err(invalid("Nonzero series padding"));
        }
        Ok(Self { data, width })
    }

    /// Eight codes occupy exactly width bytes. Each lane can be extracted independently. Lanes past the last code of the
    /// page read zero.
    #[allow(clippy::indexing_slicing, reason = "`parse` admits a width of 64 at most, so a lane starts by byte 56 and its 16 bytes lie inside the 80.")]
    pub(crate) fn unpack(&self, out: &mut [u64]) {
        if self.width == 0 {
            out.fill(0);
            return;
        }
        let mask = (1u128 << self.width) - 1;
        for (src, dst) in self.data.chunks(self.width).zip(out.chunks_mut(8)) {
            let mut padded = [0u8; 80];
            for (to, from) in padded.iter_mut().zip(src) {
                *to = *from;
            }
            for (lane, value) in dst.iter_mut().enumerate() {
                let bit = lane * self.width;
                let start = bit / 8;
                let word = u128::from_le_bytes(std::array::from_fn(|at| padded[start + at]));
                *value = ((word >> (bit % 8)) & mask) as u64;
            }
        }
    }
}
