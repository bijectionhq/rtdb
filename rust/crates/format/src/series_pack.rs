//! Shared little-endian framing and fixed-width packing for 128-row series pages.
use crate::timeseries::invalid;
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

pub(crate) const ROWS: usize = 128;

pub(crate) fn seal(mut bytes: Vec<u8>) -> Vec<u8> {
    let digest = Sha256::digest(&bytes);
    bytes.extend_from_slice(&digest[..8]);
    bytes
}

pub(crate) fn open<'a>(bytes: &'a [u8], magic: &[u8; 4]) -> Result<(usize, &'a [u8])> {
    let (body, check) = bytes.split_at(bytes.len().saturating_sub(8));
    if !body.starts_with(magic) || &Sha256::digest(body)[..8] != check {
        return Err(invalid("Invalid series stream signature or checksum"));
    }
    let mut input = &body[4..];
    let count = usize::try_from(u64::from_le_bytes(read(&mut input)?))
        .map_err(|_| invalid("Series count exceeds address space"))?;
    if count > isize::MAX as usize / 8 {
        return Err(invalid("Series extent overflow"));
    }
    Ok((count, input))
}

pub(crate) fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (head, tail) = input
        .split_at_checked(n)
        .ok_or_else(|| invalid("Truncated series page"))?;
    *input = tail;
    Ok(head)
}

pub(crate) fn read<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    take(input, N)?
        .try_into()
        .map_err(|_| invalid("Invalid series field"))
}

pub(crate) fn pack(out: &mut Vec<u8>, values: &[u64], width: u8) {
    let mut bits = 0u128;
    let mut used = 0;
    for &v in values {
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
        if bits % 8 != 0 && data[bits / 8] >> (bits % 8) != 0 {
            return Err(invalid("Nonzero series padding"));
        }
        Ok(Self { data, width })
    }

    /// Eight codes occupy exactly width bytes. Each lane can be extracted independently.
    pub(crate) fn unpack(&self, out: &mut [u64]) {
        if self.width == 0 {
            out.fill(0);
            return;
        }
        let mask = (1u128 << self.width) - 1;
        for (src, dst) in self.data.chunks(self.width).zip(out.chunks_mut(8)) {
            let mut padded = [0u8; 80];
            padded[..src.len()].copy_from_slice(src);
            for (lane, value) in dst.iter_mut().enumerate() {
                let bit = lane * self.width;
                let start = bit / 8;
                let word = u128::from_le_bytes(padded[start..start + 16].try_into().unwrap());
                *value = ((word >> (bit % 8)) & mask) as u64;
            }
        }
    }
}
