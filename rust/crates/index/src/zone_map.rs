//! Compact, erasure-safe per-section place/label bitset and valid-time zone maps for index pruning.
//!
//! Uses the same domain-separated salted 64-bit label hashing (`rtdb/zone-map-label/v1\0`) as
//! `rtdb-format`'s `PageZoneMap` so one reader clearance mask prunes both data pages and index sections.

#[path = "zone_map_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zone_map_step;
use zone_map_step as step;

use rtdb_value::index_key::split_ordered_place;
use sha2::{Digest, Sha256};

use crate::section::{SignedEntry, ValidSlice};

/// Maps a place/label identifier to its salted bit in a 64-bit bloom/bitset.
pub fn section_label_bit(zone_map_salt: &[u8; 32], label: &[u8]) -> u64 {
    let mut hash = Sha256::new_with_prefix(b"rtdb/zone-map-label/v1\0");
    hash.update(zone_map_salt);
    hash.update(step::label_length(label.len()).to_be_bytes());
    hash.update(label);
    let [first, ..] = <[u8; 32]>::from(hash.finalize());
    step::label_bit(step::label_slot(first))
}

/// Computes the 64-bit union mask of an iterator of place/label byte slices.
pub fn section_label_mask<I, B>(zone_map_salt: &[u8; 32], labels: I) -> u64
where
    I: IntoIterator<Item = B>,
    B: AsRef<[u8]>,
{
    labels
        .into_iter()
        .fold(0u64, |acc, label| step::include_label(acc, section_label_bit(zone_map_salt, label.as_ref())))
}

pub use crate::zone_rules::SectionZoneMap;

impl SectionZoneMap {
    /// Summarizes every one of `entries`, which are in key order, under `zone_map_salt`.
    pub fn from_entries(entries: &[SignedEntry], zone_map_salt: &[u8; 32]) -> Self {
        // Entries are sorted by key (which begins with a prefix-free encoded place).
        // Avoid re-decoding and re-hashing the same place on consecutive entries.
        let mut last_place: Option<(&[u8], u64)> = None;
        entries.iter().fold(Self::empty(), |map, entry| {
            let same_place = last_place.is_some_and(|(prefix, _)| entry.key.starts_with(prefix));
            last_place = step::reuse(last_place, same_place).or_else(|| {
                let (place, rest) = split_ordered_place(&entry.key).filter(|(place, _)| step::placed(place.len()))?;
                Some((entry.key.strip_suffix(rest)?, section_label_bit(zone_map_salt, &place)))
            });
            let slice = entry.temporal_bounds().map(|(slice, _)| step::interval(slice.from, slice.to));
            map.with(last_place.map(|(_, bit)| bit), slice)
        })
    }

    /// Returns `true` iff this section may contain entries matching `clearance_mask` and `valid_window`.
    ///
    /// Guarantees zero false negatives.
    pub fn may_match(&self, clearance_mask: Option<u64>, valid_window: Option<ValidSlice>) -> bool {
        if step::bypass_allowed(self.is_empty) && rtdb_effects::buggify!("index.zone_map.bypass_prune", 120_000) {
            return true;
        }
        self.may_count(clearance_mask, valid_window.map(|window| step::interval(window.from, window.to)))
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
    fn repeated_labels_keep_the_same_single_bit() {
        let salt = [0x93; 32];
        let label = b"warehouse";
        let bit = section_label_bit(&salt, label);
        assert_eq!(bit.count_ones(), 1);
        assert_eq!(section_label_mask(&salt, [label, label]), bit);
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
