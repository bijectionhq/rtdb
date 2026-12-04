use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_FEED_KEY: usize = 64;
pub const MAX_FEED_INTERVALS: usize = 16;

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
