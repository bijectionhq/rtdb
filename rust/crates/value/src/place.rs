//! A typed row's storage key: its place and its id. A row's identity is both, so the same id at two places names two
//! rows, and places group into families by their bytes up to the member separator.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

/// The digest of a sliced family's placement group, authority namespace and family name.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct FamilyId(pub crate::hash::Digest);

impl FamilyId {
    pub fn derive(group: &str, namespace: &[u8; 32], family: &[u8]) -> Self {
        let mut digest = Sha256::new_with_prefix(b"rtdb/tenancy-family/v1\0");
        digest.update((group.len() as u64).to_be_bytes());
        digest.update(group.as_bytes());
        digest.update(namespace);
        digest.update((family.len() as u64).to_be_bytes());
        digest.update(family);
        Self(digest.finalize().into())
    }
}

/// A tenancy register's logical identity at its physical cell prefix.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct FamilyKey {
    pub prefix: [u8; 4],
    pub family: FamilyId,
}

/// The family a place belongs to: its bytes up to the member separator, a zero byte.
pub fn family_of(place: &[u8]) -> &[u8] {
    place.iter().position(|byte| *byte == 0).map_or(place, |end| &place[..end])
}

/// The first eight lowercase hex digits of the member of a sliced place name.
pub fn member_coordinate(place: &[u8]) -> Option<u32> {
    let member = place.get(family_of(place).len() + 1..)?;
    let mut coordinate = 0;
    for digit in member.get(..8)? {
        let digit = match digit {
            b'0'..=b'9' => digit - b'0',
            b'a'..=b'f' => digit - b'a' + 10,
            _ => return None,
        };
        coordinate = (coordinate << 4) | u32::from(digit);
    }
    Some(coordinate)
}

/// The storage key of the row `id` at `place`: a row's identity is its place and its id, so the same id at two places
/// names two rows. The key is the place's length (two bytes, big-endian), the place, then the id.
pub fn row_key(place: &[u8], id: &[u8]) -> Vec<u8> {
    let length = u16::try_from(place.len()).unwrap_or(u16::MAX);
    let mut key = Vec::with_capacity(2 + place.len() + id.len());
    key.extend_from_slice(&length.to_be_bytes());
    key.extend_from_slice(place);
    key.extend_from_slice(id);
    key
}

/// The place and id a storage key names.
pub fn split_key(key: &[u8]) -> Option<(&[u8], &[u8])> {
    let length = usize::from(u16::from_be_bytes(key.get(..2)?.try_into().ok()?));
    let place = key.get(2..2 + length)?;
    Some((place, &key[2 + length..]))
}

/// The storage-key range of every row of `place`: the keys that carry its length and bytes as prefix, `[start, end)` with the
/// end the prefix's successor, unbounded where the prefix is all `0xff`. `None` where no storage key can hold a place that long.
pub fn place_key_range(place: &[u8]) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    u16::try_from(place.len()).ok()?;
    let start = row_key(place, &[]);
    let mut end = start.clone();
    while end.last() == Some(&u8::MAX) { end.pop(); }
    let end = match end.last_mut() {
        Some(last) => {
            *last += 1;
            Some(end)
        }
        None => None,
    };
    Some((start, end))
}

/// The places `ranges` select (SHARD-v2 R58): `Some` only where every range is exactly one place's key range
/// ([`place_key_range`]), which is what a feed over explicit places reads; any other range selects keys, not places, so the
/// feed is bounded by every owner. `None` for no ranges.
pub fn places_of_ranges(ranges: &[(Vec<u8>, Option<Vec<u8>>)]) -> Option<BTreeSet<Vec<u8>>> {
    if ranges.is_empty() { return None; }
    let mut places = BTreeSet::new();
    for (start, end) in ranges {
        let (place, id) = split_key(start)?;
        if !id.is_empty() || place_key_range(place)?.1 != *end { return None; }
        places.insert(place.to_vec());
    }
    Some(places)
}

/// The most explicit places one selector names.
pub const MAX_SELECTOR_PLACES: usize = 64;

/// The places of one table a census group or a fork filter entry selects: a set of explicit places, or one place
/// family, which matches every place whose bytes up to the member separator ([`family_of`]) are the family.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Selector {
    Places(BTreeSet<Vec<u8>>),
    Family(Vec<u8>),
}

impl Selector {
    /// Refuses an empty or oversized place set, a place or family no storage key can hold, and a family holding the
    /// member separator, which no place's family can equal.
    pub fn check(&self) -> Result<(), &'static str> {
        let keyable = |bytes: &[u8]| bytes.len() <= usize::from(u16::MAX);
        match self {
            Self::Places(places) if places.is_empty() || places.len() > MAX_SELECTOR_PLACES => {
                Err("A selector names between one and 64 places")
            }
            Self::Places(places) if !places.iter().all(|place| keyable(place)) => Err("A selected place is too long"),
            Self::Family(family) if !keyable(family) => Err("A selected family is too long"),
            Self::Family(family) if family.contains(&0) => Err("A family holds no member separator"),
            _ => Ok(()),
        }
    }

    /// Whether `place` is one of the selected places or a member of the selected family.
    pub fn admits(&self, place: &[u8]) -> bool {
        match self {
            Self::Places(places) => places.contains(place),
            Self::Family(family) => family_of(place) == family.as_slice(),
        }
    }

    /// Whether some place is admitted by both selectors.
    pub fn overlaps(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Places(left), Self::Places(right)) => !left.is_disjoint(right),
            (Self::Places(places), Self::Family(family)) | (Self::Family(family), Self::Places(places)) => {
                places.iter().any(|place| family_of(place) == family.as_slice())
            }
            (Self::Family(left), Self::Family(right)) => left == right,
        }
    }

    /// The selector's canonical digest input: a tag byte (0 for places, 1 for a family), then for places their count
    /// and each in ascending order, each byte string preceded by its length, all lengths and counts big-endian u64.
    pub fn digest_bytes(&self) -> Vec<u8> {
        fn field(bytes: &mut Vec<u8>, value: &[u8]) {
            bytes.extend_from_slice(&(value.len() as u64).to_be_bytes());
            bytes.extend_from_slice(value);
        }
        let mut bytes = Vec::new();
        match self {
            Self::Places(places) => {
                bytes.push(0);
                bytes.extend_from_slice(&(places.len() as u64).to_be_bytes());
                for place in places {
                    field(&mut bytes, place);
                }
            }
            Self::Family(family) => {
                bytes.push(1);
                field(&mut bytes, family);
            }
        }
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_of_whole_places_select_those_places_and_any_other_range_selects_none() {
        let range = |place: &[u8]| place_key_range(place).unwrap();
        assert_eq!(places_of_ranges(&[range(b"a"), range(b"b")]), Some(BTreeSet::from([b"a".to_vec(), b"b".to_vec()])));
        assert_eq!(places_of_ranges(&[]), None, "no range names no place");
        assert_eq!(places_of_ranges(&[(row_key(b"a", b"x"), None)]), None, "a range that starts inside a place is a key range");
        assert_eq!(places_of_ranges(&[(row_key(b"a", &[]), None)]), None, "a place's range ends at its prefix's successor");
        assert_eq!(places_of_ranges(&[range(b"a"), (Vec::new(), None)]), None, "one key range among places selects keys");
    }

    fn places(places: &[&[u8]]) -> Selector { Selector::Places(places.iter().map(|place| place.to_vec()).collect()) }

    #[test]
    fn a_family_matches_place_bytes_up_to_the_member_separator() {
        let family = Selector::Family(b"acct".to_vec());
        assert!(family.admits(b"acct"));
        assert!(family.admits(b"acct\0eu"));
        assert!(!family.admits(b"accts"));
        assert!(!family.admits(b"acc"));
        assert!(places(&[b"acct\0eu"]).admits(b"acct\0eu"));
        assert!(!places(&[b"acct\0eu"]).admits(b"acct"));
    }

    #[test]
    fn selectors_overlap_exactly_when_some_place_is_admitted_by_both() {
        let family = Selector::Family(b"acct".to_vec());
        assert!(family.overlaps(&places(&[b"acct\0eu"])));
        assert!(places(&[b"acct"]).overlaps(&family));
        assert!(!family.overlaps(&places(&[b"accts", b"other"])));
        assert!(!family.overlaps(&Selector::Family(b"acct\0".to_vec())));
        assert!(places(&[b"a", b"b"]).overlaps(&places(&[b"b"])));
        assert!(!places(&[b"a"]).overlaps(&places(&[b"b"])));
    }

    #[test]
    fn a_selector_refuses_empty_oversized_and_separator_bearing_forms() {
        assert!(Selector::Places(BTreeSet::new()).check().is_err());
        assert!(Selector::Places((0..=64u8).map(|place| vec![place]).collect()).check().is_err());
        assert!(Selector::Family(b"a\0b".to_vec()).check().is_err());
        assert!(Selector::Family(Vec::new()).check().is_ok());
        assert!(places(&[b""]).check().is_ok());
    }

    #[test]
    fn a_sliced_member_coordinate_is_ordered_and_requires_eight_lowercase_hex_digits() {
        assert_eq!(member_coordinate(b"family\0"), None);
        assert_eq!(member_coordinate(b"family"), None);
        assert_eq!(member_coordinate(b"family\0ffffffFf"), None);
        assert_eq!(member_coordinate(b"family\0fffffff"), None);
        assert_eq!(member_coordinate(b"family\0+0000001"), None);
        assert_eq!(member_coordinate(b"family\x0000000000"), Some(0));
        assert_eq!(member_coordinate(b"family\x007fffffff"), Some(0x7fff_ffff));
        assert_eq!(member_coordinate(b"family\x0080000000~left"), Some(0x8000_0000));
        assert_eq!(member_coordinate(b"family\0ffffffff~right"), Some(u32::MAX));
    }

    #[test]
    fn a_row_key_splits_back_into_its_place_and_id() {
        let key = row_key(b"acct\0eu", b"id");
        assert_eq!(split_key(&key), Some((b"acct\0eu".as_slice(), b"id".as_slice())));
        assert_eq!(split_key(&[0, 9, 1]), None);
    }
}
