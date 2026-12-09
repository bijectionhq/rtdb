//! The index sections a pinned cut reads (SHARD-v2 ix-interface 2, round 27 item 3).
//!
//! A secondary-index read at a cut `v` sees exactly the rows visible at `v`: the head section the writer derived at
//! apply, and the section written beside each segment (file) visible at `v`. [`IndexSections`] holds those, owned, with
//! the erase mask, so a statistics phase and a scoring phase read them through [`IndexSections::read`] from the one
//! pinned snapshot. The pin ([`super::ReadPin`]) keeps every segment the sections name from being compacted away or
//! retired while the cut lives.
//!
//! Where the sections come from is a [`SectionSource`], the seam section writing beside flushed segments (PAGE_FORMAT 26,
//! lane ix-model-2) fills. A segment visible at the cut that has no section is refused
//! `rtdb.index/section-missing`: an empty set would silently drop that segment's rows from counts and BM25 statistics.
//! There is no empty fallback.

use std::collections::BTreeSet;

use rtdb_fold_core::index::section::{EraseMask, IndexRead, Section};
use rtdb_fold_persisted::head::HeadState;
use rtdb_format::trie::metadata::FileMeta;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

/// Where the sections of an index come from.
pub trait SectionSource: Send + Sync {
    /// The section of the unflushed rows `head` holds at `cut` (the head section the writer derives at apply), `None`
    /// while the source holds none for them.
    fn head_section(&self, head: &HeadState, cut: Version) -> Option<Section>;

    /// The section written beside `segment`, `None` while the segment has none.
    fn segment_section(&self, segment: &FileMeta) -> Option<Section>;

    /// The versions a logical erase removed, as the head knows them.
    fn erase_mask(&self, head: &HeadState) -> EraseMask;
}

/// The source before section writing beside segments exists: it holds no section, so a cut that names any segment or any
/// unflushed row refuses. ix-model-2 replaces it with the reader of PAGE_FORMAT 26's sections.
#[derive(Clone, Copy, Debug, Default)]
pub struct SectionsNotWritten;

impl SectionSource for SectionsNotWritten {
    fn head_section(&self, _: &HeadState, _: Version) -> Option<Section> { None }
    fn segment_section(&self, _: &FileMeta) -> Option<Section> { None }
    fn erase_mask(&self, _: &HeadState) -> EraseMask { EraseMask::default() }
}

/// The sections an index read at one cut reads, owned: the head section and the section of each segment visible at the
/// cut, with the erase mask.
#[derive(Clone, Debug)]
pub struct IndexSections {
    sections: Vec<Section>,
    mask: EraseMask,
    cut: u64,
}

impl IndexSections {
    /// The read of these sections at the cut they were gathered at ([`IndexRead::scan`], [`IndexRead::summary`]).
    pub fn read(&self) -> IndexRead<'_> { IndexRead { sections: &self.sections, cut: self.cut, mask: &self.mask } }

    /// The cut the sections were gathered at.
    pub fn cut(&self) -> Version { Version(self.cut) }
}

fn section_missing(what: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_core::errors::SECTION_MISSING, format!("{what} visible at the cut has no index section"))
}

/// Gathers the sections `head` reads an index at `cut` from: the head section where it holds unflushed rows, and the
/// section of every segment visible at `cut` (one whose first row is at or below it), each from `source`. Refused
/// `rtdb.index/section-missing` for any that has none.
pub async fn index_sections(head: &HeadState, cut: Version, source: &dyn SectionSource) -> Result<IndexSections> {
    let mut sections = Vec::new();
    if !head.live().last_writes().is_empty() {
        sections.push(source.head_section(head, cut).ok_or_else(|| section_missing("The head section's rows are"))?);
    }
    let tables: BTreeSet<_> = head.catalog().table_catalog().entries().map(|entry| entry.table.clone()).collect();
    for table in tables {
        let tries = head.catalog().tries(&table).await?;
        for (segment, first) in tries.files().iter().zip(tries.firsts()) {
            if first.0 > cut.0 {
                continue;
            }
            sections.push(source.segment_section(segment).ok_or_else(|| section_missing("A segment is"))?);
        }
    }
    Ok(IndexSections { sections, mask: source.erase_mask(head), cut: cut.0 })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_sections_read_as_an_exact_empty_set_only_when_nothing_is_visible() {
        let sections = IndexSections { sections: Vec::new(), mask: EraseMask::default(), cut: 3 };
        assert_eq!(sections.cut(), Version(3));
        assert!(sections.read().scan(&(Vec::new(), Vec::new())).is_empty());
    }

    #[test]
    fn a_missing_section_refuses_with_the_declared_code() {
        let error = section_missing("A segment is");
        assert_eq!(error.code, rtdb_fold_core::errors::SECTION_MISSING.name);
    }
}
