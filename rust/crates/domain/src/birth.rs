//! Passive birth identity and lifecycle windows shared by callers and the cell.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Retry horizon from the issue stamp of a lifecycle key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LIFECYCLE_RETRY_MILLIS: u64 = 24 * 60 * 60 * 1_000;

/// Maximum byte length of a database feed key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_FEED_KEY: usize = 64;

/// A validated, non-empty database feed key within [`MAX_FEED_KEY`] bytes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FeedKey(Vec<u8>);

#[cfg(verus_keep_ghost)]
verus! {
impl FeedKey {
    pub closed spec fn bytes(&self) -> Seq<u8> { self.0@ }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FeedKey {
    /// Returns `None` when `bytes` is empty or exceeds [`MAX_FEED_KEY`].
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> 0 < bytes@.len() <= MAX_FEED_KEY,
        out matches Some(key) ==> key.bytes() == bytes@,
    ))]
    pub fn new(bytes: Vec<u8>) -> Option<Self> {
        if bytes.is_empty() || bytes.len() > MAX_FEED_KEY {
            return None;
        }
        Some(Self(bytes))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.bytes()))]
    pub fn as_bytes(&self) -> &[u8] { self.0.as_slice() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.bytes()))]
    pub fn into_bytes(self) -> Vec<u8> { self.0 }
}

impl AsRef<[u8]> for FeedKey {
    fn as_ref(&self) -> &[u8] { self.as_bytes() }
}

/// Only an omitted key selects the database's own bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if provided@.len() == 0 { database@ } else { provided@ },
    out@.len() > 0,
    out@.len() <= 64 <==> provided@.len() <= 64,
))]
pub fn feed_key<'a>(provided: &'a [u8], database: &'a [u8; 16]) -> &'a [u8] {
    if provided.is_empty() { database.as_slice() } else { provided }
}
