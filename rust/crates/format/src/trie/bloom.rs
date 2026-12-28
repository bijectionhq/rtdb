use rtdb_storage_encoding::id::Iid;
use rtdb_value::error::Result;

use super::{filter_frame::{Misread, bits_for, read_filter, stated_bits, write_filter}, filter_step::{admits_iid, mark_iid}};
use rtdb_value::packed_bits::PackedBits;

/// An IID membership filter over one page. It never denies an IID that was inserted (`filter_step`). It has at least one bit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bloom {
    marks: PackedBits,
}

impl Bloom {
    /// A filter sized for `entries` IIDs at about one percent false positives.
    pub fn with_capacity(entries: usize) -> Self {
        Self { marks: PackedBits::new(bits_for(entries) as usize) }
    }

    /// At most `MAX_BITS`.
    pub fn bits(&self) -> u32 { stated_bits(&self.marks) }

    pub fn insert(&mut self, iid: &Iid) {
        mark_iid(&mut self.marks, &iid.0);
    }

    pub fn may_contain(&self, iid: &Iid) -> bool {
        admits_iid(&self.marks, &iid.0)
    }

    pub fn to_bytes(&self) -> Vec<u8> { write_filter(&self.marks) }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let marks = read_filter(bytes).map_err(|why| crate::errors::INVALID_IID_FILTER.says(reason(why)))?;
        Ok(Self { marks })
    }
}

fn reason(why: Misread) -> &'static str {
    match why {
        Misread::Count => "IID filter is missing its bit count",
        Misread::Size => "IID filter bit count is out of range",
        Misread::Length => "IID filter length does not match its bit count",
        Misread::Spare => "IID filter sets bits past its bit count",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trie::filter_frame::MAX_BITS;

    fn iid(seed: u64) -> Iid {
        let scattered = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&scattered.to_le_bytes());
        bytes[8..].copy_from_slice(&seed.to_le_bytes());
        Iid(bytes)
    }

    #[test]
    fn reported_size_is_the_stored_header_at_both_capacity_limits() {
        for entries in [0, usize::MAX] {
            let filter = Bloom::with_capacity(entries);
            let bytes = filter.to_bytes();
            assert!(bytes.starts_with(&filter.bits().to_le_bytes()));
            assert_eq!(Bloom::from_bytes(&bytes).unwrap().bits(), bits_for(entries));
        }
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
        assert!(Bloom::from_bytes(&bytes[..3]).is_err());
        assert!(Bloom::from_bytes(&bytes[..bytes.len() - 1]).is_err());
        assert!(Bloom::from_bytes(&[&bytes[..], &[0]].concat()).is_err());
        assert!(Bloom::from_bytes(&[&bytes[..], &[0; 8]].concat()).is_err());
        assert!(Bloom::from_bytes(&[0, 0, 0, 0]).is_err());
        assert!(Bloom::from_bytes(&(MAX_BITS + 1).to_le_bytes()).is_err());
        let mut overrun = 65u32.to_le_bytes().to_vec();
        overrun.extend_from_slice(&[0; 8]);
        overrun.extend_from_slice(&u64::MAX.to_le_bytes());
        assert!(Bloom::from_bytes(&overrun).is_err());
    }
}
