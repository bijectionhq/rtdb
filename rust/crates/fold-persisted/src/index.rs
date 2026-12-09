//! The physical index (wave 46 I1, round-27 E1; `dev/architecture/index.md`).
//!
//! A committed write carries the signed entries it derives ([`IndexDelta`], keyed by [`SectionKey`]) on its
//! [`crate::live::StagedWrite`]. Applying it adds them to the head section of the live segment its rows go to, so the
//! head sections hold exactly the entries of the unflushed rows. A flush cut freezes a segment's head sections with its
//! rows and writes each beside the file it publishes for the table; a merge writes its inputs' sections, netted, beside
//! its output. Nothing derived is logged: every replica derives the same entries from the same log.
//!
//! A read at a cut ([`sections_at`]) takes every live segment's head section and the section of every live file of the
//! table, under the lineage's erase ledgers. Coverage is exact: a live file that holds a row written at or after the
//! index's generation and has no section for it refuses `rtdb.index/section-missing`, never an empty set.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_core::index::{projection::VersionId, section::{EraseMask, IndexRead, Section, Sign, SignedEntry}};
use rtdb_format::index_key::KeyRange;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};

use crate::catalog::{CatalogTrie, PublishedObject};
use crate::snapshot::Snapshot;

/// Which head section and which segment sections hold an index's entries: the table, the projection's identity
/// ([`rtdb_fold_core::index::projection::Projection::identity`]) and the generation of the table the entries were
/// derived under, so a table dropped and defined anew starts with no entry.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SectionKey {
    pub table: TableRef,
    pub identity: [u8; 32],
    pub generation: u64,
}

/// The signed entries one write derives, by section: a key with no entry is still present for every index of every
/// typed table the write writes, so the segment its rows go to holds a section for each.
pub type IndexDelta = BTreeMap<SectionKey, Vec<SignedEntry>>;

type EntryOrder = (Vec<u8>, VersionId, u64, Sign);

/// One live segment's head section of one index: its entries in key order, shared between the heads that hold it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HeadSection {
    entries: imbl::OrdMap<EntryOrder, SignedEntry>,
}

impl HeadSection {
    /// This section with `delta`, one commit's entries, added.
    pub fn applied(&self, delta: &[SignedEntry]) -> Self {
        let mut entries = self.entries.clone();
        for entry in delta {
            entries.insert((entry.key.clone(), entry.version, entry.at, entry.sign), entry.clone());
        }
        Self { entries }
    }

    /// Every entry, as a section.
    pub fn section(&self) -> Section { Section::new(self.entries.values().cloned().collect()) }

    /// The entries whose keys lie in `range`, as a section.
    pub fn within(&self, (lo, hi): &KeyRange) -> Section {
        let start = (lo.clone(), VersionId { iid: [0; 16], system_from: i64::MIN, ordinal: 0 }, 0, Sign::Minus);
        Section::new(self.entries.range(start..)
            .take_while(|((key, ..), _)| hi.is_empty() || key.as_slice() < hi.as_slice())
            .map(|(_, entry)| entry.clone())
            .collect())
    }

    /// This section without the entries of the versions `erased` hides in `table`, as a flush writes none of them.
    pub fn masking(&self, table: &TableRef, erased: &LineageErasures) -> Self {
        Self { entries: self.entries.iter().filter(|(_, entry)| !hidden(erased, table, &entry.version))
            .map(|(order, entry)| (order.clone(), entry.clone())).collect() }
    }

    pub fn len(&self) -> usize { self.entries.len() }

    pub fn is_empty(&self) -> bool { self.entries.is_empty() }
}

/// Whether the lineage's erase ledgers hide `version` of `table`: erased with its entity, or erased exactly.
pub fn hidden(erased: &LineageErasures, table: &TableRef, version: &VersionId) -> bool {
    erased.slot(table, Iid(version.iid), Timestamp(version.system_from), version.ordinal).is_some()
}

/// The sections a read of one index at one cut reads, owned, with the erase mask over them: a statistics phase and a
/// scoring phase read the same ones.
#[derive(Clone, Debug)]
pub struct IndexSections {
    sections: Vec<Section>,
    mask: EraseMask,
    cut: u64,
}

impl IndexSections {
    pub fn new(sections: Vec<Section>, mask: EraseMask, cut: u64) -> Self { Self { sections, mask, cut } }

    /// The read of these sections at their cut.
    pub fn read(&self) -> IndexRead<'_> { IndexRead { sections: &self.sections, cut: self.cut, mask: &self.mask } }

    pub fn cut(&self) -> u64 { self.cut }
}

/// The refusal of a read that finds a live file holding rows of an index's generation with no section of it.
pub fn section_missing(table: &TableRef) -> Anomaly {
    Anomaly::from_code(rtdb_fold_core::errors::SECTION_MISSING, format!("A file of {table} visible at the cut has no index section"))
}

/// The sections of `key` a read at log position `cut` reads within `range`: each live segment's head section of
/// `snapshot`, and the section of each live file of the table `snapshot` holds resident, read through `storage`. A file
/// whose rows all predate the index's generation holds none of its entries and is passed over; any other with no section
/// of `key` refuses `rtdb.index/section-missing`. Every entry the lineage's erase ledgers hide is masked.
pub async fn sections_at(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, key: &SectionKey, range: &KeyRange, cut: u64,
) -> Result<IndexSections> {
    let mut sections: Vec<Section> = snapshot.live().head_sections(key).map(|head| head.within(range)).collect();
    for trie in snapshot.trie_entries(&key.table) {
        let Some(section) = file_section(storage, trie, key).await? else { continue };
        sections.push(section.within(range));
    }
    let erased = snapshot.lineage_erasures();
    let mut mask = EraseMask::default();
    for section in &sections {
        mask.extend(section.entries().iter().map(|entry| entry.version).filter(|version| hidden(erased, &key.table, version)));
    }
    Ok(IndexSections::new(sections, mask, cut))
}

/// The section object of `key` written beside `trie`; `None` for a file whose rows all predate the key's generation, which
/// holds none of its entries. Any other file without one refuses `rtdb.index/section-missing`.
pub fn section_object<'a>(trie: &'a CatalogTrie, key: &SectionKey) -> Result<Option<&'a PublishedObject>> {
    let sections = trie.index_sections();
    if sections.last_written.is_none_or(|last| last < key.generation) {
        return Ok(None);
    }
    sections.section(key).map(Some).ok_or_else(|| section_missing(&key.table))
}

/// The section `bytes` hold, read as `object` of `table`'s index: refused `rtdb.index/corrupt-section` where they do not
/// match the digest the descriptor records. Entries written above `cap`, a fork ancestor's cap, are left out as the
/// ancestor's events above it are.
pub fn open_section(bytes: &[u8], object: &PublishedObject, table: &TableRef, cap: Option<Timestamp>) -> Result<Section> {
    if let Some(expected) = &object.expected
        && (expected.length.is_some_and(|length| length != bytes.len() as u64) || <[u8; 32]>::from(Sha256::digest(bytes)) != expected.sha256)
    {
        return Err(Anomaly::from_code(rtdb_fold_core::errors::CORRUPT_SECTION, format!("An index section of {table} does not match its digest")));
    }
    let section = Section::decode(bytes)?;
    Ok(match cap {
        Some(cap) => section.retaining(|entry| entry.time <= cap.0),
        None => section,
    })
}

/// The section of `key` written beside `trie` ([`section_object`], [`open_section`]), read through `storage`.
pub async fn file_section(storage: &Arc<BufferPool>, trie: &CatalogTrie, key: &SectionKey) -> Result<Option<Section>> {
    let Some(object) = section_object(trie, key)? else { return Ok(None) };
    let lease = storage.get(&object.key).await?;
    open_section(lease.as_slice(), object, &key.table, trie.fork_cap).map(Some)
}

#[cfg(test)]
mod tests {
    use rtdb_fold_core::index::section::Summary;
    use rtdb_format::index_key::prefix_range;

    use super::*;

    fn entry(key: &[u8], iid: u8, at: u64, sign: Sign) -> SignedEntry {
        SignedEntry {
            key: key.to_vec(), version: VersionId { iid: [iid; 16], system_from: i64::from(iid), ordinal: 0 }, at,
            time: i64::try_from(at).unwrap_or(i64::MAX), sign,
            payload: Vec::new(), summary: Summary { rows: 1, length: 0, sums: Vec::new() },
        }
    }

    #[test]
    fn a_head_section_keeps_entries_in_key_order_and_cuts_to_a_range() {
        let head = HeadSection::default()
            .applied(&[entry(b"b1", 1, 3, Sign::Plus), entry(b"a1", 2, 3, Sign::Plus)])
            .applied(&[entry(b"b1", 1, 4, Sign::Minus), entry(b"b2", 3, 4, Sign::Plus)]);
        assert_eq!(head.len(), 4);
        let keys = |section: Section| section.entries().iter().map(|entry| entry.key.clone()).collect::<Vec<_>>();
        assert_eq!(keys(head.section()), [b"a1".to_vec(), b"b1".to_vec(), b"b1".to_vec(), b"b2".to_vec()]);
        assert_eq!(keys(head.within(&prefix_range(b"b".to_vec()))), [b"b1".to_vec(), b"b1".to_vec(), b"b2".to_vec()]);
        assert!(head.within(&prefix_range(b"c".to_vec())).is_empty());
        let mask = EraseMask::default();
        let sections = [head.section()];
        let read = IndexRead { sections: &sections, cut: 4, mask: &mask };
        assert_eq!(read.scan(&prefix_range(b"b".to_vec())).len(), 1, "the retracted version nets out at its retraction");
        assert_eq!(IndexRead { sections: &sections, cut: 3, mask: &mask }.scan(&prefix_range(b"b".to_vec())).len(), 1);
    }
}
