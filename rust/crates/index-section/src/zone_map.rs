//! Compact, erasure-safe per-section place/label bitset and valid-time zone maps for index pruning.
//!
//! A section marks its places by `rtdb_storage_encoding::zone_label`, as the zone map of a data page does, so one reader scope mask
//! prunes both.

#[path = "zone_map_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zone_map_step;
pub(crate) use zone_map_step::interval;
use zone_map_step as step;

use rtdb_storage_encoding::{index_key::{consumed, split_ordered_component_cow}, zone_label::label_bit};

pub use crate::zone_rules::SectionZoneMap;

impl SectionZoneMap {
    pub(crate) fn from_keys<'a>(
        entries: impl Iterator<Item = (&'a [u8], Option<(i64, i64)>)>,
        zone_map_salt: &[u8; 32],
    ) -> Self {
        // Entries are sorted by key (which begins with a prefix-free encoded place).
        // Even an empty place has a complete encoded prefix, but it never contributes a bit.
        let mut last_place: Option<(&[u8], Option<u64>)> = None;
        entries.fold(Self::empty(), |map, (key, slice)| {
            let same_place = last_place.is_some_and(|(prefix, _)| key.starts_with(prefix));
            last_place = step::reuse(last_place, same_place).or_else(|| {
                let (place, rest) = split_ordered_component_cow(key)?;
                let bit = step::placed(place.len()).then(|| label_bit(zone_map_salt, &place));
                Some((consumed(key, rest)?, bit))
            });
            map.with(last_place.and_then(|(_, bit)| bit), slice)
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::index_key::ordered_component;

    use crate::{
        version::VersionId,
        section::{Section, Sign, SignedEntry, Summary, ValidSlice},
    };

    use super::*;

    fn temporal_entry(place: &[u8], valid: ValidSlice, id: u8) -> SignedEntry {
        let version = VersionId { iid: [id; 16], system_from: 10, version: 1, ordinal: 0 };
        let mut key = ordered_component(place);
        key.extend_from_slice(&ordered_component(&[id]));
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
    fn encoded_prefixes_reuse_the_decoded_mark_and_keep_unknown_places_conservative() {
        let salt = [0x73; 32];
        let mut keys = Vec::new();
        let mut expected = SectionZoneMap::empty();
        for place in [b"".as_slice(), b"a", b"a\0", b"a\0b", b"ab", b"b"] {
            for end in [0, 3, 65537] {
                let mut key = ordered_component(place);
                key.resize(key.len() + end, 0xff);
                let bounds = Some((-(end as i64), end as i64 + 1));
                keys.push((key, bounds));
                expected = expected.with((!place.is_empty()).then(|| label_bit(&salt, place)), bounds);
            }
        }
        let fold = |entries: &[(Vec<u8>, Option<(i64, i64)>)]| {
            SectionZoneMap::from_keys(entries.iter().map(|(key, bounds)| (key.as_slice(), *bounds)), &salt)
        };
        assert_eq!(fold(&keys), expected);
        for bad in [b"broken".as_slice(), b"x\0", b"y\0\x02", b"z\0\xff"] {
            let map = fold(&[(bad.to_vec(), None)]);
            assert_eq!(map, SectionZoneMap::empty().with(None, None));
            assert!(map.may_match(Some(0), Some(ValidSlice { from: -1, to: 0 })));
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

        let alpha_mask = Some(label_bit(&salt, b"alpha"));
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
