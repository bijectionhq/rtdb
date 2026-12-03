//! An erase's footprint (IDEAL §6.2 step 2): the pages an erased entity's versions reached in one database's
//! publications, as the union over every page kind of that kind's locator.
//!
//! A data file's pages are not aligned to its unit's frames, and its descriptor commits to every object's length and
//! digest, so a file a version reached is replaced whole: each locator answers for a whole file, and a reached file is
//! rewritten and every object of it punctured. Catalog pages and roots are value-free and are never reached.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::log::proto::publication;
use rtdb_types::{Iid, Result, TableRef, Timestamp};

use crate::catalog::BoundedCatalog;

/// Above this share of an object's pages, an erase rewrites the whole object and punctures it whole.
pub const DENSE_SHARE: f64 = 0.3;

/// The subjects of one erase: per table, the `iid`s it erased, and its admission time `t_e`, at or below which every
/// version of them is erased.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ErasedSubjects {
    pub t_e: Timestamp,
    pub tables: BTreeMap<TableRef, BTreeSet<Iid>>,
}

/// The kinds of page a database's publications hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PageKind {
    /// A data file's event pages and its footer.
    Data,
    /// A data file's metadata object: its statistics, blooms and full `iid`s.
    Metadata,
    /// A derived file over a trie: search, accelerator and write-history artefacts.
    Artefact,
    /// A search run a file carries over blocks beyond its own rows: a merged run's tokens come from every block it lists.
    SearchRun,
    /// A catalog page: positions, times, counts and `iid` prefixes only.
    CatalogPage,
    /// A root object: positions and a catalog top-page reference.
    Root,
}

/// Where an erase reaches one object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reach {
    Untouched,
    /// The frames named, when they are at most [`DENSE_SHARE`] of the object's pages.
    Pages(BTreeSet<u32>),
    Whole,
}

impl Reach {
    /// `pages` of an object of `total` pages, whole once they are dense.
    pub fn of(pages: BTreeSet<u32>, total: u32) -> Self {
        if pages.is_empty() {
            Self::Untouched
        } else if total == 0 || pages.len() as f64 > DENSE_SHARE * f64::from(total) {
            Self::Whole
        } else {
            Self::Pages(pages)
        }
    }

    pub fn touched(&self) -> bool { !matches!(self, Self::Untouched) }
}

/// A page kind's locator: from the subjects of an erase to where their versions reached a file of `table`.
pub trait Locator {
    fn kind(&self) -> PageKind;
    fn reach(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Reach>;
}

/// Whether some version in `file` may be one of the erased subjects at or below `t_e`: the file's summary records an
/// `iid` prefix range that holds a subject, and a system time at or below `t_e`. A file without a summary may hold any.
fn may_hold(table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<bool> {
    let Some(subjects) = erased.tables.get(table).filter(|subjects| !subjects.is_empty()) else { return Ok(false) };
    let Some(summary) = &file.summary else { return Ok(true) };
    let earliest = summary.metadata.as_ref().and_then(|metadata| metadata.temporal_metadata.as_ref())
        .map(|temporal| Timestamp(temporal.min_system_from()));
    if earliest.is_some_and(|earliest| earliest > erased.t_e) {
        return Ok(false);
    }
    Ok(match summary.iid_prefixes()? {
        Some(range) => subjects.iter().any(|iid| range.may_hold(*iid)),
        None => true,
    })
}

/// The event pages and footer of a data file. Its rows are ordered by `iid` but its pages are not frame-aligned, so a
/// held subject reaches the whole object.
pub struct DataLocator;

impl Locator for DataLocator {
    fn kind(&self) -> PageKind { PageKind::Data }
    fn reach(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Reach> {
        Ok(if file.data.is_some() && may_hold(table, file, erased)? { Reach::Whole } else { Reach::Untouched })
    }
}

/// The metadata object, whose statistics, blooms and `iid` list cover every row of its data file.
pub struct MetadataLocator;

impl Locator for MetadataLocator {
    fn kind(&self) -> PageKind { PageKind::Metadata }
    fn reach(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Reach> {
        Ok(if file.metadata.is_some() && may_hold(table, file, erased)? { Reach::Whole } else { Reach::Untouched })
    }
}

/// Derived files, built from every row of their trie: text terms, accelerator keys and write history.
pub struct ArtefactLocator;

impl Locator for ArtefactLocator {
    fn kind(&self) -> PageKind { PageKind::Artefact }
    fn reach(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Reach> {
        Ok(if !file.artefacts.is_empty() && may_hold(table, file, erased)? { Reach::Whole } else { Reach::Untouched })
    }
}

/// A search run held on a file but built over blocks other than the file's own: the file's summary bounds none of
/// those blocks' rows, so any subject of the run's table may be among them, and the run is reached whole.
/// A run over only its writer's own block is the [`ArtefactLocator`]'s.
pub struct SearchRunLocator;

impl Locator for SearchRunLocator {
    fn kind(&self) -> PageKind { PageKind::SearchRun }
    fn reach(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Reach> {
        if erased.tables.get(table).is_none_or(BTreeSet::is_empty) { return Ok(Reach::Untouched) }
        let own = file.trie_key.as_deref().and_then(|key| key.parse::<rtdb_format::keys::TrieKey>().ok())
            .filter(|key| key.level() == 0).map(|key| key.through().0 as i64);
        for record in file.artefacts.iter().filter_map(|artefact| artefact.metadata.as_ref()) {
            if record.kind() != rtdb_format::search_manifest::RECORD_KIND { continue }
            let change = rtdb_format::log::proto::SearchRunChange::from_artefact(record)?;
            if change.run.is_some_and(|run| run.blocks.iter().any(|block| Some(*block) != own)) {
                return Ok(Reach::Whole);
            }
        }
        Ok(Reach::Untouched)
    }
}

/// Catalog pages hold no value, so no version reaches one.
pub struct CatalogPageLocator;

impl Locator for CatalogPageLocator {
    fn kind(&self) -> PageKind { PageKind::CatalogPage }
    fn reach(&self, _: &TableRef, _: &publication::File, _: &ErasedSubjects) -> Result<Reach> { Ok(Reach::Untouched) }
}

/// Root objects hold no value, so no version reaches one.
pub struct RootLocator;

impl Locator for RootLocator {
    fn kind(&self) -> PageKind { PageKind::Root }
    fn reach(&self, _: &TableRef, _: &publication::File, _: &ErasedSubjects) -> Result<Reach> { Ok(Reach::Untouched) }
}

/// Every page kind's locator; the footprint is the union of their answers.
pub fn locators() -> [&'static (dyn Locator + Sync); 6] {
    [&DataLocator, &MetadataLocator, &ArtefactLocator, &SearchRunLocator, &CatalogPageLocator, &RootLocator]
}

/// One file an erase reached, as the database reads it: the descriptor its successors lead to.
#[derive(Clone, Debug)]
pub struct TouchedFile {
    pub table: TableRef,
    pub descriptor: Arc<publication::File>,
    pub reach: BTreeMap<PageKind, Reach>,
}

/// The footprint of `erased` in the publications `catalog`, one database's root, reaches: each live file of an erased
/// table that some locator reaches, as [`BoundedCatalog::tries`] serves it.
pub async fn footprint(catalog: &BoundedCatalog, erased: &ErasedSubjects) -> Result<Vec<TouchedFile>> {
    let mut touched = Vec::new();
    for table in erased.tables.keys() {
        let tries = catalog.tries(table).await?;
        for descriptor in tries.descriptors() {
            let mut reach = BTreeMap::new();
            for locator in locators() {
                let reached = locator.reach(table, descriptor, erased)?;
                if reached.touched() { reach.insert(locator.kind(), reached); }
            }
            if !reach.is_empty() {
                touched.push(TouchedFile { table: table.clone(), descriptor: Arc::clone(descriptor), reach });
            }
        }
    }
    Ok(touched)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_footprint_over_a_third_of_an_objects_pages_is_the_whole_object() {
        assert_eq!(Reach::of(BTreeSet::new(), 10), Reach::Untouched);
        assert_eq!(Reach::of([1, 2, 3].into(), 10), Reach::Pages([1, 2, 3].into()));
        assert_eq!(Reach::of([1, 2, 3, 4].into(), 10), Reach::Whole);
    }

    #[test]
    fn a_file_whose_versions_all_follow_the_erase_is_untouched_and_catalog_pages_never_are() {
        let table = TableRef::new("public", "docs");
        let subject = Iid([7; 16]);
        let erased = ErasedSubjects { t_e: Timestamp(100), tables: [(table.clone(), [subject].into())].into() };
        let file = |min_system_from: i64| publication::File {
            data: Some(publication::PhysicalObject::default()),
            summary: Some(publication::Summary {
                metadata: Some(rtdb_format::log::proto::TrieMetadata {
                    temporal_metadata: Some(rtdb_format::log::proto::TemporalMetadata {
                        min_system_from: Some(min_system_from), ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }.with_iid_prefixes(Some(rtdb_format::IidPrefixRange::covering(subject, subject)))),
            ..Default::default()
        };
        assert_eq!(DataLocator.reach(&table, &file(100), &erased).unwrap(), Reach::Whole, "a version at t_e is erased");
        assert_eq!(DataLocator.reach(&table, &file(101), &erased).unwrap(), Reach::Untouched, "a later version is new data");
        assert_eq!(CatalogPageLocator.reach(&table, &file(100), &erased).unwrap(), Reach::Untouched);
    }

    #[test]
    fn a_search_run_over_blocks_beyond_its_writers_own_reaches_the_writer_whole() {
        let table = TableRef::new("public", "docs");
        let erased = ErasedSubjects { t_e: Timestamp(100), tables: [(table.clone(), [Iid([7; 16])].into())].into() };
        let db_writer = |through: i64, blocks: Vec<i64>| {
            let run = rtdb_format::log::proto::SearchRun {
                definition_ordinal: Some(16_390), encoding: Some("body".into()), definition_version: Some(1), blocks,
                digest: Some(vec![1; 32]), locator: Some(vec![1]), file_size: Some(8), source_rows: Some(1), ..Default::default()
            };
            let record = rtdb_format::log::proto::SearchRunChange { run: Some(run), ..Default::default() }.to_artefact().unwrap();
            publication::File {
                trie_key: Some(rtdb_format::keys::TrieKey::l0(rtdb_types::kernel::Pos(through as u64)).unwrap().to_string()),
                artefacts: vec![publication::DerivedFile { object: None, metadata: Some(record) }],
                ..Default::default()
            }
        };
        assert_eq!(SearchRunLocator.reach(&table, &db_writer(4, vec![4]), &erased).unwrap(), Reach::Untouched,
            "a run over its writer's own block is bounded by the writer's summary");
        assert_eq!(SearchRunLocator.reach(&table, &db_writer(4, vec![2, 3, 4]), &erased).unwrap(), Reach::Whole);
        let other = TableRef::new("public", "other");
        assert_eq!(SearchRunLocator.reach(&other, &db_writer(4, vec![2, 3, 4]), &erased).unwrap(), Reach::Untouched,
            "a table the erase names no subject of is untouched");
    }
}
