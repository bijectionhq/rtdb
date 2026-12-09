//! The index sections a pinned cut reads (SHARD-v2 ix-interface 2, round 27 item 3).
//!
//! A secondary-index read at a cut `v` sees exactly the rows visible at `v`: the head section the writer derived at
//! apply, and the section written beside each segment (file) visible at `v`. There is one read path for them,
//! [`rtdb_fold_persisted::index::sections_at`], the one an ordinary read reaches through `OrderedRanges::index_entries`;
//! a [`SectionSource`] hands a pinned shard's state to it with the storage the files are read through. The owned
//! [`IndexSections`] it returns holds the sections and the erase mask, so a statistics phase and a scoring phase read
//! them through [`IndexSections::read`] from the one pinned snapshot. The pin ([`super::ReadPin`]) keeps every segment
//! the sections name from being compacted away or retired while the cut lives.
//!
//! A segment visible at the cut that has no section of the index is refused `rtdb.index/section-missing` by
//! `sections_at`: an empty set would silently drop that segment's rows from counts and BM25 statistics. There is no
//! empty fallback.

use std::sync::Arc;

use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::index::sections_at;
pub use rtdb_fold_persisted::index::{IndexSections, SectionKey};
use rtdb_format::index_key::KeyRange;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::Version, error::Result};

/// Where the sections of an index are read from: the storage the files of a pinned shard's segments are read through.
#[derive(Clone)]
pub struct SectionSource {
    storage: Arc<BufferPool>,
}

impl SectionSource {
    pub fn new(storage: Arc<BufferPool>) -> Self { Self { storage } }

    /// The sections of `key` within `range` that `head` reads at `cut`: its head sections and the section beside each
    /// live file of the table. Refused `rtdb.index/section-missing` for a visible file with none.
    pub async fn sections(&self, head: &HeadState, key: &SectionKey, range: &KeyRange, cut: Version) -> Result<IndexSections> {
        sections_at(head.snapshot(), &self.storage, key, range, cut.0).await
    }
}
