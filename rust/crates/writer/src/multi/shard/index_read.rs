//! The index sections a pinned cut reads (SHARD-v2 ix-interface 2, round 27 item 3).
//!
//! A secondary-index read at a cut `v` sees exactly the rows visible at `v`: the head section the writer derived at
//! apply, and the section written beside each segment (file) visible at `v`. There is one read path for them,
//! [`rtdb_fold_persisted::index::repaired_sections_at`], the one an ordinary read reaches through
//! `OrderedRanges::index_sections`; a [`SectionSource`] hands a pinned shard's state to it with the storage the files are
//! read through, the memory a repair is charged to and the typed store's derivation from the definitions at the pinned cut (not the head's). The owned
//! [`IndexSections`] it returns holds the sections and the erase mask, so a statistics phase and a scoring phase read
//! them through [`IndexSections::read`] from the one pinned snapshot. The pin ([`super::ReadPin`]) keeps every segment
//! the sections name from being compacted away or retired while the cut lives.
//!
//! A segment visible at the cut whose section of the index is missing or damaged has it derived again from its own rows
//! and their histories, in memory, exactly as the unsharded read does: nothing is enqueued, each shard being its own
//! database whose maintenance backfills and repairs the stored section (`JobKind::Sections`). Where the derivation
//! cannot (the key names no index the head's definitions maintain) the read is refused `rtdb.index/section-missing`:
//! an empty set would silently drop that segment's rows from counts and BM25 statistics. There is no empty fallback.
//! `IndexBuilding` is a write-side refusal (a define staging an index that is still backfilled) and is decided by the
//! shard's writer like any typed submission; a read of a staged generation is repaired like any other.

use std::sync::Arc;

use rtdb_fold_persisted::head::HeadState;
use rtdb_format::derived::IndexDeclaration;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::index::{Maintained, Repair, repaired_sections_at};
use rtdb_value::coord::{Cut as Basis, TimedCut};
use rtdb_typed::index::section::SectionKey;
pub use rtdb_fold_persisted::index::IndexSections;
use rtdb_value::index_key::KeyRange;
use rtdb_tx::typed::derive::TypedProjections;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::Version, error::Result};

/// Where the sections of an index are read from: the storage the files of a pinned shard's segments are read through,
/// and the memory the rows a repair reads are charged to.
#[derive(Clone)]
pub struct SectionSource {
    storage: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
}

impl SectionSource {
    pub fn new(storage: Arc<BufferPool>, memory: Arc<MemoryBudget>) -> Self { Self { storage, memory } }

    /// The storage the files of a pinned shard's segments are read through.
    pub fn storage(&self) -> &Arc<BufferPool> { &self.storage }

    /// The system time of `cut` as `head` records it: the head's own when it stands at the cut, else the batch time recorded
    /// at the version. Never a later head's time (SHARD-v2 ix-cut, R36).
    pub async fn cut_time(&self, head: &HeadState, cut: Version) -> Result<rtdb_value::timestamp::Timestamp> {
        let current = head.cut();
        if current.basis.position() == cut.0 { return Ok(current.system_time); }
        Ok(rtdb_fold_persisted::persisted::recorded_time(head, &self.storage, cut.0).await?.unwrap_or(rtdb_value::timestamp::Timestamp::MIN))
    }

    /// The definitions of `head` as they stood at `cut` (SHARD-v2 ix-cut): the typed registry, each table's generation
    /// and the committed routers read at the cut and its system time, not at the head's own cut. A definition a later
    /// version changed never reaches the derivation.
    pub async fn maintained_at(&self, head: &HeadState, cut: Version) -> Result<Maintained> {
        let at = TimedCut { basis: Basis::new(head.cut().basis.database_id(), cut.0), system_time: self.cut_time(head, cut).await? };
        TypedProjections.maintained_at(head, &self.storage, at).await
    }

    /// The SQL side-index declarations of `head` as they stood at `cut`, resolved by the one path the typed definitions
    /// are ([`Self::maintained_at`]): the SQL capture reads each pinned owner's section views with these, never with a
    /// declaration a later version changed or dropped.
    pub async fn declarations_at(&self, head: &HeadState, cut: Version) -> Result<Vec<IndexDeclaration>> {
        Ok(self.maintained_at(head, cut).await?.declarations)
    }

    /// The sections of `key` within `range` that `head` reads at `cut`: its head sections and the section beside each
    /// live file of the table, each missing or damaged one derived again from the definitions at `cut`. Refused
    /// `rtdb.index/section-missing` where those definitions maintain no such index.
    pub async fn sections(&self, head: &HeadState, key: &SectionKey, range: &KeyRange, cut: Version) -> Result<IndexSections> {
        let maintained = self.maintained_at(head, cut).await?;
        let repair = Repair { memory: &self.memory, derivation: maintained.derivation.as_ref() };
        repaired_sections_at(head.snapshot(), &self.storage, key, range, cut.0, repair).await
    }
}
