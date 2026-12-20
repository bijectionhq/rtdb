//! Compact, erasure-safe per-section place/label bitset and valid-time zone maps for index pruning.
//!
//! Uses the same domain-separated salted 64-bit label hashing (`rtdb/zone-map-label/v1\0`) as
//! `rtdb-format`'s `PageZoneMap` so one reader clearance mask prunes both data pages and index sections.

use rtdb_value::index_key::split_ordered_place;
use sha2::{Digest, Sha256};

use crate::section::{SignedEntry, ValidSlice};

/// Maps a place/label identifier to its salted bit in a 64-bit bloom/bitset.
pub fn section_label_bit(zone_map_salt: &[u8; 32], label: &[u8]) -> u64 {
    let mut hash = Sha256::new_with_prefix(b"rtdb/zone-map-label/v1\0");
    hash.update(zone_map_salt);
    hash.update((label.len() as u64).to_be_bytes());
    hash.update(label);
    let digest = hash.finalize();
    1u64 << (digest[0] & 63)
}

/// Computes the 64-bit union mask of an iterator of place/label byte slices.
pub fn section_label_mask<I, B>(zone_map_salt: &[u8; 32], labels: I) -> u64
where
    I: IntoIterator<Item = B>,
    B: AsRef<[u8]>,
{
    labels
        .into_iter()
        .fold(0u64, |acc, label| acc | section_label_bit(zone_map_salt, label.as_ref()))
}

/// Compact per-[`Section`](crate::section::Section) summary enabling O(1) skipping of unreadable or out-of-window index sections.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SectionZoneMap {
    pub place_bloom_or_bitset: u64,
    pub min_valid_from: i64,
    pub max_valid_to: i64,
    pub is_empty: bool,
    pub has_unplaced_entry: bool,
}

impl SectionZoneMap {
    pub const fn empty() -> Self {
        Self {
            place_bloom_or_bitset: 0,
            min_valid_from: i64::MAX,
            max_valid_to: i64::MIN,
            is_empty: true,
            has_unplaced_entry: false,
        }
    }

    /// Summarizes every one of `entries`, which are in key order, under `zone_map_salt`.
    pub fn from_entries(entries: &[SignedEntry], zone_map_salt: &[u8; 32]) -> Self {
        if entries.is_empty() {
            return Self::empty();
        }
        let mut place_bits = 0u64;
        let mut min_valid_from = i64::MAX;
        let mut max_valid_to = i64::MIN;
        let mut has_unplaced_entry = false;
        // Entries are sorted by key (which begins with a prefix-free encoded place).
        // Avoid re-decoding and re-hashing the same place on consecutive entries.
        let mut last_place_prefix: Option<&[u8]> = None;

        for entry in entries {
            if !last_place_prefix.is_some_and(|prefix| entry.key.starts_with(prefix)) {
                match split_ordered_place(&entry.key) {
                    Some((place, rest)) if !place.is_empty() => {
                        place_bits |= section_label_bit(zone_map_salt, &place);
                        last_place_prefix = Some(&entry.key[..entry.key.len() - rest.len()]);
                    }
                    _ => {
                        has_unplaced_entry = true;
                        last_place_prefix = None;
                    }
                }
            }
            if min_valid_from != i64::MIN || max_valid_to != i64::MAX {
                match entry.temporal_bounds() {
                    Some((slice, _)) => {
                        min_valid_from = min_valid_from.min(slice.from);
                        max_valid_to = max_valid_to.max(slice.to);
                    }
                    None => {
                        min_valid_from = i64::MIN;
                        max_valid_to = i64::MAX;
                    }
                }
            }
        }

        Self {
            place_bloom_or_bitset: place_bits,
            min_valid_from,
            max_valid_to,
            is_empty: false,
            has_unplaced_entry,
        }
    }

    /// Returns `true` iff this section may contain entries matching `clearance_mask` and `valid_window`.
    ///
    /// Guarantees zero false negatives.
    pub fn may_match(&self, clearance_mask: Option<u64>, valid_window: Option<ValidSlice>) -> bool {
        if self.is_empty {
            return false;
        }
        if rtdb_effects::buggify!("index.zone_map.bypass_prune", 120_000) {
            return true;
        }
        if let Some(window) = valid_window {
            if window.from >= window.to || self.min_valid_from >= window.to || window.from >= self.max_valid_to {
                return false;
            }
        }
        if let Some(mask) = clearance_mask {
            if !self.has_unplaced_entry && (self.place_bloom_or_bitset & mask) == 0 {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::index_key::ordered_place;

    use crate::{
        projection::VersionId,
        section::{Section, Sign, Summary},
    };

    use super::*;

    fn temporal_entry(place: &[u8], valid: ValidSlice, id: u8) -> SignedEntry {
        let version = VersionId { iid: [id; 16], system_from: 10, version: 1, ordinal: 0 };
        let mut key = ordered_place(place);
        key.extend_from_slice(&ordered_place(&[id]));
        version.encode(&mut key);
        valid.append(&mut key);
        SignedEntry {
            key,
            version,
            at: 1,
            time: 10,
            sign: Sign::Plus,
            payload: i64::MAX.to_be_bytes().to_vec(),
            summary: Summary { rows: 1, length: 0, sums: Vec::new() },
        }
    }

    #[test]
    fn section_zone_map_prunes_unreadable_places_and_out_of_window_slices() {
        let salt = [0x55; 32];
        let s_alpha = Section::new(vec![
            temporal_entry(b"alpha", ValidSlice { from: 100, to: 200 }, 1),
            temporal_entry(b"alpha", ValidSlice { from: 150, to: 300 }, 2),
        ]);
        let s_beta = Section::new(vec![
            temporal_entry(b"beta", ValidSlice { from: 500, to: 700 }, 3),
        ]);

        let zm_alpha = s_alpha.zone_map(&salt);
        let zm_beta = s_beta.zone_map(&salt);

        let alpha_mask = Some(section_label_bit(&salt, b"alpha"));
        let window_early = Some(ValidSlice { from: 120, to: 160 });
        let window_late = Some(ValidSlice { from: 600, to: 650 });

        assert!(zm_alpha.may_match(alpha_mask, window_early));
        assert!(!zm_alpha.may_match(alpha_mask, window_late));
        assert!(!zm_alpha.may_match(Some(0), window_early));

        assert!(!zm_beta.may_match(None, window_early));
        assert!(zm_beta.may_match(None, window_late));
        assert!(!zm_beta.may_match(Some(0), window_late));
    }
}
