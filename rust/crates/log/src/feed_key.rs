use std::cmp::Ordering;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_FEED_KEY: usize = 64;
pub const MAX_FEED_INTERVALS: usize = 16;

pub fn at_birth(provided: &[u8], database: Uuid) -> Vec<u8> {
    if provided.is_empty() { database.as_bytes().to_vec() } else { provided.to_vec() }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FeedInterval {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl Ord for FeedInterval {
    fn cmp(&self, other: &Self) -> Ordering {
        self.start.cmp(&other.start).then_with(|| match (&self.end, &other.end) {
            (Some(left), Some(right)) => left.cmp(right),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        })
    }
}

impl PartialOrd for FeedInterval {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl FeedInterval {
    pub fn root(shard: u8) -> Self {
        match shard {
            0 => Self { start: Vec::new(), end: Some(vec![1]) },
            u8::MAX => Self { start: vec![u8::MAX], end: None },
            byte => Self { start: vec![byte], end: Some(vec![byte + 1]) },
        }
    }

    pub fn valid(&self) -> bool {
        self.start.len() <= MAX_FEED_KEY
            && self.end.as_ref().is_none_or(|end| end.len() <= MAX_FEED_KEY && *end > self.start)
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && self.end.as_ref().is_none_or(|end| key < end.as_slice())
    }

    pub fn covers(&self, requested: &Self) -> bool {
        self.start <= requested.start && match (&self.end, &requested.end) {
            (None, _) => true,
            (Some(end), Some(requested_end)) => end >= requested_end,
            (Some(_), None) => false,
        }
    }

    pub fn intersects(&self, other: &Self) -> bool {
        self.end.as_ref().is_none_or(|end| other.start < *end)
            && other.end.as_ref().is_none_or(|end| self.start < *end)
    }

    pub fn intersect(&self, other: &Self) -> Option<Self> {
        let start = std::cmp::max(&self.start, &other.start).clone();
        let end = match (&self.end, &other.end) {
            (Some(left), Some(right)) => Some(std::cmp::min(left, right).clone()),
            (Some(bound), None) | (None, Some(bound)) => Some(bound.clone()),
            (None, None) => None,
        };
        end.as_ref().is_none_or(|end| start < *end).then_some(Self { start, end })
    }

    pub fn split(&self, mid: &[u8]) -> Option<[Self; 2]> {
        if !self.valid() || mid.len() > MAX_FEED_KEY || mid <= self.start.as_slice()
            || self.end.as_deref().is_some_and(|end| mid >= end)
        {
            return None;
        }
        Some([
            Self { start: self.start.clone(), end: Some(mid.to_vec()) },
            Self { start: mid.to_vec(), end: self.end.clone() },
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feed_interval_roots_split_and_intersect_cleanly() {
        assert!(FeedInterval::root(0).contains(b""));
        assert!(FeedInterval::root(0).contains(b"\x00z"));
        assert!(!FeedInterval::root(0).contains(b"\x01"));
        assert!(FeedInterval::root(255).contains(&[0xff, 0xff]));

        let root_a = FeedInterval::root(b'a');
        assert!(root_a.split(b"a").is_none());
        assert!(root_a.split(b"b").is_none());
        let [left, right] = root_a.split(b"am").unwrap();
        assert!(!left.intersects(&right));
        assert!(left.contains(b"a"));
        assert!(left.contains(b"al"));
        assert!(!left.contains(b"am"));
        assert!(right.contains(b"am"));
        assert!(right.contains(b"az"));

        let wide = FeedInterval { start: b"a".to_vec(), end: Some(b"c".to_vec()) };
        assert_eq!(wide.intersect(&right), Some(right.clone()));
        assert!(left < right);
        assert!(FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) }
            < FeedInterval { start: b"a".to_vec(), end: None });

        let empty_only = FeedInterval { start: Vec::new(), end: Some(vec![0]) };
        assert!(empty_only.valid());
    }
}
