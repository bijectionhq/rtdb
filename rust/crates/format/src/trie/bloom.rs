use rtdb_value::{error::{Anomaly, Result}, id::Iid};

use super::filter_step::{admits_entry, mark_entry};
use crate::{field, packed_bits::PackedBits};

const BITS_PER_ENTRY: u32 = 10;
const MAX_BITS: u32 = 1 << 24;

/// The two halves of an IID, little-endian.
fn halves(iid: &Iid) -> (u64, u64) {
    let (low, high) = iid.0.split_at(8);
    let half = |bytes: &[u8]| u64::from_le_bytes(std::array::from_fn(|i| bytes[i]));
    (half(low), half(high))
}

/// An IID membership filter over one page. It never denies an IID that was inserted (`filter_step`). It has at least one bit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bloom {
    marks: PackedBits,
}

impl Bloom {
    /// A filter sized for `entries` IIDs at about one percent false positives.
    pub fn with_capacity(entries: usize) -> Self {
        let bits = u32::try_from(entries).unwrap_or(u32::MAX).saturating_mul(BITS_PER_ENTRY).clamp(64, MAX_BITS);
        Self { marks: PackedBits::new(bits as usize) }
    }

    /// At most `MAX_BITS`.
    pub fn bits(&self) -> u32 { self.marks.len() as u32 }

    pub fn insert(&mut self, iid: &Iid) {
        let (low, high) = halves(iid);
        mark_entry(&mut self.marks, low, high);
    }

    pub fn may_contain(&self, iid: &Iid) -> bool {
        let (low, high) = halves(iid);
        admits_entry(&self.marks, low, high)
    }

    /// The bit count, then each word, all little-endian.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(4 + 8 * self.marks.words().len());
        bytes.extend_from_slice(&self.bits().to_le_bytes());
        for word in self.marks.words() { bytes.extend_from_slice(&word.to_le_bytes()); }
        bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let mut words = bytes;
        let bits = field::u32_le(&mut words).ok_or_else(|| invalid("IID filter is missing its bit count"))?;
        if !(1..=MAX_BITS).contains(&bits) { return Err(invalid("IID filter bit count is out of range")); }
        let (words, rest) = words.as_chunks::<8>();
        if !rest.is_empty() || words.len() != bits.div_ceil(64) as usize {
            return Err(invalid("IID filter length does not match its bit count"));
        }
        let words = words.iter().map(|word| u64::from_le_bytes(*word)).collect();
        let marks = PackedBits::exact(words, bits as usize)
            .ok_or_else(|| invalid("IID filter sets bits past its bit count"))?;
        Ok(Self { marks })
    }
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_IID_FILTER, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iid(seed: u64) -> Iid {
        let scattered = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&scattered.to_le_bytes());
        bytes[8..].copy_from_slice(&seed.to_le_bytes());
        Iid(bytes)
    }

    #[test]
    fn every_inserted_iid_is_found_and_survives_a_round_trip() {
        let mut filter = Bloom::with_capacity(500);
        for seed in 0..500 { filter.insert(&iid(seed)); }
        let decoded = Bloom::from_bytes(&filter.to_bytes()).unwrap();
        assert_eq!(decoded, filter);
        assert!((0..500).all(|seed| decoded.may_contain(&iid(seed))));
        let false_positives = (500..10_500).filter(|&seed| decoded.may_contain(&iid(seed))).count();
        assert!(false_positives < 300, "{false_positives}");
    }

    #[test]
    fn iids_sharing_a_locality_prefix_still_spread_across_the_filter() {
        let mut filter = Bloom::with_capacity(410);
        assert_eq!(filter.bits(), 4100);
        for seed in 0..=255 {
            let mut bytes = [7; 16];
            bytes[15] = seed;
            filter.insert(&Iid(bytes));
        }
        let marked = filter.marks.words().iter().map(|word| word.count_ones()).sum::<u32>();
        assert!(marked > 900, "{marked}");
    }

    #[test]
    fn an_iid_marks_the_places_that_stored_filters_hold() {
        let mut filter = Bloom::with_capacity(1);
        let iid = Iid(std::array::from_fn(|i| i as u8));
        filter.insert(&iid);
        assert_eq!(filter.to_bytes(), [&64u32.to_le_bytes()[..], &0x0000924800000000u64.to_le_bytes()].concat());
    }

    #[test]
    fn a_malformed_encoding_is_refused() {
        let bytes = Bloom::with_capacity(1).to_bytes();
        assert!(Bloom::from_bytes(&bytes[..bytes.len() - 1]).is_err());
        assert!(Bloom::from_bytes(&[0, 0, 0, 0]).is_err());
        let mut overrun = 65u32.to_le_bytes().to_vec();
        overrun.extend_from_slice(&[0; 8]);
        overrun.extend_from_slice(&u64::MAX.to_le_bytes());
        assert!(Bloom::from_bytes(&overrun).is_err());
    }
}
