//! Each key selects one 512-bit region, then eight bits within that region.

use sha2::{Digest, Sha256};

use crate::{Result, SstError};

mod bloom_step;
use bloom_step as step;

const PROBES: usize = 8;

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
        let base = step::region_base(self.selector, regions);
        // An odd stride visits distinct bits modulo the power-of-two region size.
        let stride = step::stride(self.probes);
        std::iter::successors(Some(step::first_bit(self.probes)), move |&bit| {
            Some(step::next_bit(bit, stride))
        })
        .take(PROBES)
        .map(move |bit| (step::byte_of(base, bit), step::mask_of(bit)))
    }
}

pub(crate) fn build(hashes: &[BloomHash]) -> Result<Vec<u8>> {
    let size = step::filter_bytes(step::regions_for(hashes.len() as u64))
        .ok_or(SstError::InvalidFilter)?;
    let regions = step::regions_in(size);
    let mut bits = vec![0; size];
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
        if !step::is_filter(bits.len(), step::regions_for(entries)) {
            return Err(SstError::InvalidFilter);
        }
        Ok(Self { bits })
    }

    pub(crate) fn may_contain(&self, key: &[u8]) -> bool {
        BloomHash::new(key)
            .positions(step::regions_in(self.bits.len()))
            .all(|(offset, mask)| self.bits.get(offset).is_some_and(|&byte| step::holds(byte, mask)))
    }
}
