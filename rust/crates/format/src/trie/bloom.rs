use rtdb_value::{error::{Anomaly, Result}, id::Iid};

/// Bit positions each IID sets in a page's filter.
pub const K: usize = 5;
const BITS_PER_ENTRY: u32 = 10;
const MAX_BITS: u32 = 1 << 24;

/// The bit positions of `iid` in a filter of `bits` bits; insert and probe both call this, so a filter
/// cannot report a false negative for an IID it was built from.
pub fn value_positions(iid: &Iid, bits: u32) -> [u32; K] {
    let bits = u64::from(bits.max(1));
    let low = u64::from_le_bytes(std::array::from_fn(|i| iid.0[i]));
    let high = u64::from_le_bytes(std::array::from_fn(|i| iid.0[8 + i]));
    // A locality prefix leaves the leading bytes of an IID far from uniform, so both halves are mixed.
    let first = mix(low ^ mix(high));
    let step = mix(first ^ high) | 1;
    std::array::from_fn(|i| (first.wrapping_add((i as u64).wrapping_mul(step)) % bits) as u32)
}

fn mix(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

/// An IID membership filter over one page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bloom {
    bits: u32,
    words: Box<[u64]>,
}

impl Bloom {
    /// A filter sized for `entries` IIDs at about one percent false positives.
    pub fn with_capacity(entries: usize) -> Self {
        let bits = u32::try_from(entries).unwrap_or(u32::MAX).saturating_mul(BITS_PER_ENTRY).clamp(64, MAX_BITS);
        Self { bits, words: vec![0; bits.div_ceil(64) as usize].into_boxed_slice() }
    }

    pub fn bits(&self) -> u32 { self.bits }

    pub fn insert(&mut self, iid: &Iid) {
        for position in value_positions(iid, self.bits) {
            self.words[(position / 64) as usize] |= 1 << (position % 64);
        }
    }

    pub fn may_contain(&self, iid: &Iid) -> bool {
        value_positions(iid, self.bits).iter().all(|&position| self.words[(position / 64) as usize] & (1 << (position % 64)) != 0)
    }

    /// The bit count, then each word, all little-endian.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(4 + 8 * self.words.len());
        bytes.extend_from_slice(&self.bits.to_le_bytes());
        for word in &self.words { bytes.extend_from_slice(&word.to_le_bytes()); }
        bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (bits, words) = bytes.split_first_chunk::<4>().ok_or_else(|| invalid("IID filter is missing its bit count"))?;
        let bits = u32::from_le_bytes(*bits);
        if !(1..=MAX_BITS).contains(&bits) { return Err(invalid("IID filter bit count is out of range")); }
        let (words, rest) = words.as_chunks::<8>();
        if !rest.is_empty() || words.len() != bits.div_ceil(64) as usize {
            return Err(invalid("IID filter length does not match its bit count"));
        }
        let words: Box<[u64]> = words.iter().map(|word| u64::from_le_bytes(*word)).collect();
        let spare = bits % 64;
        if spare != 0 && words.last().is_some_and(|last| last >> spare != 0) {
            return Err(invalid("IID filter sets bits past its bit count"));
        }
        Ok(Self { bits, words })
    }
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_IID_FILTER, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iid(seed: u64) -> Iid {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&mix(seed).to_le_bytes());
        bytes[8..].copy_from_slice(&mix(!seed).to_le_bytes());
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
        let prefixed = |seed: u8| { let mut bytes = [7; 16]; bytes[15] = seed; Iid(bytes) };
        let positions = (0..=255).flat_map(|seed| value_positions(&prefixed(seed), 4096)).collect::<std::collections::BTreeSet<_>>();
        assert!(positions.len() > 900, "{}", positions.len());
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
