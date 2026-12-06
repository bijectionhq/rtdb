use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_FEED_KEY: usize = 64;
pub const MAX_FEED_INTERVALS: usize = 16;
pub const MAX_ROW_SELECTIONS: usize = 64;
pub const MAX_ROW_PREFIX: usize = 4096;

/// Half-open upper bound `[prefix, end)` for unsigned lexicographic byte keys starting with `prefix`.
/// Returns `None` when `prefix` is empty or consists solely of `0xff` bytes.
pub fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let index = prefix.iter().rposition(|&byte| byte < u8::MAX)?;
    let mut end = prefix[..=index].to_vec();
    end[index] += 1;
    Some(end)
}

pub fn at_birth(provided: &[u8], database: Uuid) -> Vec<u8> {
    if provided.is_empty() { database.as_bytes().to_vec() } else { provided.to_vec() }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FeedInterval {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl FeedInterval {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_upper_bound_covers_exact_lexicographic_prefix() {
        assert_eq!(prefix_upper_bound(b""), None);
        assert_eq!(prefix_upper_bound(&[0xff, 0xff]), None);
        assert_eq!(prefix_upper_bound(b"abc"), Some(b"abd".to_vec()));
        assert_eq!(prefix_upper_bound(&[b'a', 0xff]), Some(b"b".to_vec()));
        assert_eq!(prefix_upper_bound(&[0x00]), Some(vec![0x01]));
    }
}
