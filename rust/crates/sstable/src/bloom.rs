//! Each key selects one 512-bit region, then eight bits within that region.

use sha2::{Digest, Sha256};

use crate::{Result, SstError};

const REGION_BYTES: usize = 64;
const REGION_BITS: usize = REGION_BYTES * 8;
const KEYS_PER_REGION: usize = 32;

// Keep eight bytes per entry until the final number of regions is known.
#[derive(Clone, Copy)]
pub(crate) struct BloomHash {
    selector: u32,
    probes: u32,
}

impl BloomHash {
    pub(crate) fn new(key: &[u8]) -> Self {
        let digest = Sha256::digest(key);
        let mut words = [0; 2];
        for (word, bytes) in words.iter_mut().zip(digest.as_chunks::<4>().0) {
            *word = u32::from_le_bytes(*bytes);
        }
        let [selector, probes] = words;
        Self { selector, probes }
    }

    fn positions(self, regions: usize) -> impl Iterator<Item = (usize, u8)> {
        let base = (self.selector as usize % regions) * REGION_BYTES;
        let first = self.probes as usize % REGION_BITS;
        // An odd stride visits distinct bits modulo the power-of-two region size.
        let stride = ((self.probes >> 16) as usize % REGION_BITS) | 1;
        (0..8).map(move |i| {
            let bit = (first + i * stride) % REGION_BITS;
            (base + bit / 8, 1u8 << (bit % 8))
        })
    }
}

pub(crate) fn build(hashes: &[BloomHash]) -> Result<Vec<u8>> {
    let regions = hashes.len().div_ceil(KEYS_PER_REGION).max(1);
    let mut bits = vec![0; regions * REGION_BYTES];
    for hash in hashes {
        for (offset, mask) in hash.positions(regions) {
            *bits.get_mut(offset).ok_or(SstError::InvalidFilter)? |= mask;
        }
    }
    Ok(bits)
}

pub(crate) struct Bloom<'a> {
    bits: &'a [u8],
}

impl<'a> Bloom<'a> {
    pub(crate) fn open(bits: &'a [u8], entries: u64) -> Result<Self> {
        let expected = entries.div_ceil(KEYS_PER_REGION as u64).max(1);
        if !bits.len().is_multiple_of(REGION_BYTES)
            || (bits.len() / REGION_BYTES) as u64 != expected
        {
            return Err(SstError::InvalidFilter);
        }
        Ok(Self { bits })
    }

    pub(crate) fn may_contain(&self, key: &[u8]) -> bool {
        BloomHash::new(key)
            .positions(self.bits.len() / REGION_BYTES)
            .all(|(offset, mask)| self.bits.get(offset).is_some_and(|&byte| byte & mask != 0))
    }
}
