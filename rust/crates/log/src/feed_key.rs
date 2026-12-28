use std::cmp::Ordering;

use rtdb_scalar::key_bounds::KeyBounds;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection;

pub use rtdb_domain::birth::FeedKey;
pub use selection::MAX_FEED_KEY;

const _: () = assert!(MAX_FEED_KEY == rtdb_domain::birth::MAX_FEED_KEY);

pub const MAX_FEED_INTERVALS: usize = 16;

pub fn at_birth(provided: &[u8], database: Uuid) -> Vec<u8> {
    rtdb_domain::birth::feed_key(provided, database.as_bytes()).to_vec()
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FeedInterval {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl Ord for FeedInterval {
    fn cmp(&self, other: &Self) -> Ordering {
        self.bounds().order(other.bounds())
    }
}

impl PartialOrd for FeedInterval {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl FeedInterval {
    /// The interval as the verified [`KeyBounds`] read it.
    fn bounds(&self) -> KeyBounds<'_> { KeyBounds { low: &self.start, high: self.end.as_deref() } }

    pub fn valid(&self) -> bool {
        selection::valid(self.bounds())
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.bounds().contains(key)
    }

    pub fn covers(&self, requested: &Self) -> bool {
        self.bounds().covers(requested.bounds())
    }

    pub fn intersects(&self, other: &Self) -> bool {
        self.bounds().meets(other.bounds())
    }

    pub fn intersect(&self, other: &Self) -> Option<Self> {
        let shared = self.bounds().shared(other.bounds())?;
        let (start, end) = selection::own(shared);
        Some(Self { start, end })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_birth_key_defaults_only_once_and_intervals_bound_both_endpoints() {
        let db = Uuid::from_bytes([7; 16]);
        let default = at_birth(&[], db);
        assert_eq!(default, vec![7; 16]);
        assert_eq!(at_birth(&default, Uuid::nil()), default);
        assert_eq!(at_birth(&[0], db), vec![0]);
        let mut interval = FeedInterval { start: vec![1; MAX_FEED_KEY], end: Some(vec![2; MAX_FEED_KEY]) };
        assert!(interval.valid());
        interval.end = Some(vec![2; MAX_FEED_KEY + 1]);
        assert!(!interval.valid());
        interval.end = None;
        assert!(interval.valid());
        interval.start.push(0);
        assert!(!interval.valid());
        assert!(!FeedInterval { start: vec![], end: Some(vec![]) }.valid());
    }

    #[test]
    fn a_feed_overlap_owns_the_tighter_bound_in_either_order() {
        let open = FeedInterval { start: vec![0, 3], end: None };
        let wider = FeedInterval { start: vec![0], end: None };
        let finite = FeedInterval { start: vec![0, 1], end: Some(vec![0, 5]) };
        let expected = FeedInterval { start: vec![0, 3], end: Some(vec![0, 5]) };
        assert_eq!(open.intersect(&wider), Some(open.clone()));
        assert_eq!(open.intersect(&finite), Some(expected.clone()));
        assert_eq!(finite.intersect(&open), Some(expected.clone()));
        assert!(expected.contains(&[0, 3]));
        assert!(!expected.contains(&[0, 5]));
        assert_eq!(expected.intersect(&FeedInterval { start: vec![0, 5], end: None }), None);
    }

    #[test]
    fn feed_intervals_intersect_and_are_ordered() {
        let left = FeedInterval { start: b"a".to_vec(), end: Some(b"am".to_vec()) };
        let right = FeedInterval { start: b"am".to_vec(), end: Some(b"b".to_vec()) };
        assert!(!left.intersects(&right));
        assert!(left.contains(b"al") && !left.contains(b"am"));
        assert!(right.contains(b"am") && right.contains(b"az"));

        let wide = FeedInterval { start: b"a".to_vec(), end: Some(b"c".to_vec()) };
        assert_eq!(wide.intersect(&right), Some(right.clone()));
        assert!(left < right);
        assert!(FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) }
            < FeedInterval { start: b"a".to_vec(), end: None });

        let empty_only = FeedInterval { start: Vec::new(), end: Some(vec![0]) };
        assert!(empty_only.valid());
    }
}
