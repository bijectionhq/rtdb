//! An erase's footprint (IDEAL §6.2 step 2): the pages an erased entity's versions reached in one database's
//! publications, as the union over every page kind of that kind's locator.
//!
//! A unit's pages are its own ([`rtdb_format::page_layout`]), each a leaf of its keyring, so a locator answers in pages:
//! a data file's event pages are routed by its page index, and an object built over every row of its file (its
//! statistics, write history and other derived files) or over a whole table (its sketch page) is reached whole.
//! Catalog pages and roots are value-free and are never reached.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::{keys::published_object_key, log::proto::publication};
use rtdb_storage::ObjectKey;
use rtdb_types::{Iid, Result, TableRef, Timestamp, kernel::{DatabaseId, ObjectName, Pos}};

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

impl ErasedSubjects {
    /// The subjects of `table`, where the erase names any.
    pub fn of(&self, table: &TableRef) -> Option<&BTreeSet<Iid>> {
        self.tables.get(table).filter(|subjects| !subjects.is_empty())
    }
}

/// The kinds of page a database's publications hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PageKind {
    /// A data file's event pages.
    Data,
    /// A data file's metadata object: its statistics, blooms and full `iid`s.
    Statistics,
    /// A derived file recording each entity's write history.
    WriteHistory,
    /// Any other derived file over a trie: accelerator and search artefacts.
    Artefact,
    /// A search run a file carries over blocks beyond its own rows: a merged run's tokens come from every block it lists.
    SearchRun,
    /// A table's sketch page, which a root names and whose column sketches cover the table's rows.
    Sketch,
    /// A catalog page: positions, times, counts and `iid` prefixes only.
    CatalogPage,
    /// A root object: positions and a catalog top-page reference.
    Root,
}

/// Where an erase reaches one object, in its pages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reach {
    Untouched,
    /// The pages an erased version reached, at most [`DENSE_SHARE`] of the object's: those pages carry the successor
    /// and are punctured, and the object's other pages still open.
    Sparse(BTreeSet<u32>),
    /// Every page: the object is replaced and punctured whole. `reached` names the pages an erased version reached
    /// where a locator could say, and is empty where it reached the object as a whole.
    Whole { reached: BTreeSet<u32> },
}

impl Reach {
    /// `pages` of an object of `total` pages: sparse, or whole once they are dense.
    pub fn of(pages: BTreeSet<u32>, total: u32) -> Self {
        if pages.is_empty() {
            Self::Untouched
        } else if total == 0 || pages.len() as f64 > DENSE_SHARE * f64::from(total) {
            Self::Whole { reached: pages }
        } else {
            Self::Sparse(pages)
        }
    }

    /// The object as a whole, with no page named.
    pub fn whole() -> Self { Self::Whole { reached: BTreeSet::new() } }

    pub fn touched(&self) -> bool { !matches!(self, Self::Untouched) }

    /// The pages a successor is recorded on: the pages reached where sparse, and the object's first where it is
    /// replaced whole, which a reader resolves before it opens any page of the object.
    pub fn successor_pages(&self) -> BTreeSet<u32> {
        match self {
            Self::Untouched => BTreeSet::new(),
            Self::Sparse(pages) if !pages.is_empty() => pages.clone(),
            Self::Sparse(_) | Self::Whole { .. } => [0].into(),
        }
    }

    /// The union of two locators' reach into one object: whole once either is.
    fn union(self, other: Self) -> Self {
        match (self, other) {
            (Self::Untouched, reach) | (reach, Self::Untouched) => reach,
            (Self::Sparse(mut left), Self::Sparse(right)) => {
                left.extend(right);
                Self::Sparse(left)
            }
            (Self::Sparse(mut left) | Self::Whole { reached: mut left }, Self::Sparse(right) | Self::Whole { reached: right }) => {
                left.extend(right);
                Self::Whole { reached: left }
            }
        }
    }
}

/// One object an erase reached, and where.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectReach {
    pub kind: PageKind,
    pub object: ObjectKey,
    pub reach: Reach,
}

/// Where a locator looks for an erase's versions.
pub enum Site<'a> {
    /// One live file of `table`, as a database's root publishes it.
    File { table: &'a TableRef, file: &'a publication::File },
    /// The table-level pages a root names for `table`, read for the erase at `position` of `issuer`'s log.
    Catalog { table: &'a TableRef, catalog: &'a BoundedCatalog, issuer: DatabaseId, position: Pos },
}

/// The page index a [`DataLocator`] routes subjects through, which its caller reads from storage.
#[async_trait::async_trait]
pub trait PageIndex: Send + Sync {
    /// The unit pages of `file`'s data object that hold a version of a subject of `table` at or below `t_e`, as its
    /// page index routes them; `None` where it has no page index to route through.
    async fn data_pages(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Option<BTreeSet<u32>>>;
}

/// A page kind's locator: from the subjects of an erase to the pages their versions reached at one site.
#[async_trait::async_trait]
pub trait Locator: Send + Sync {
    fn kind(&self) -> PageKind;
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, index: &dyn PageIndex) -> Result<Vec<ObjectReach>>;
}

/// Whether some version in `file` may be one of the erased subjects at or below `t_e`: the file's summary records an
/// `iid` prefix range that holds a subject, and a system time at or below `t_e`. A file without a summary may hold any.
pub fn may_hold(table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<bool> {
    let Some(subjects) = erased.of(table) else { return Ok(false) };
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

fn object_key(object: &publication::PhysicalObject) -> Result<Option<ObjectKey>> {
    let Some(name) = object.name.clone() else { return Ok(None) };
    let name: ObjectName = name.try_into()?;
    Ok(Some(ObjectKey::new(published_object_key(name)?)?))
}

/// The event pages of a data file, routed to by its page index: the pages holding a subject's version at or below
/// `t_e`, sparse or whole by [`DENSE_SHARE`]. A file without a page index, or an unsealed one, is reached whole.
pub struct DataLocator;

#[async_trait::async_trait]
impl Locator for DataLocator {
    fn kind(&self) -> PageKind { PageKind::Data }
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, index: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
        let Site::File { table, file } = site else { return Ok(Vec::new()) };
        let Some(data) = &file.data else { return Ok(Vec::new()) };
        if !may_hold(table, file, erased)? { return Ok(Vec::new()) }
        let Some(object) = object_key(data)? else { return Ok(Vec::new()) };
        let total = data.sealed.as_ref().map(publication::SealedUnder::page_count);
        let reach = match (total, index.data_pages(table, file, erased).await?) {
            (Some(total), Some(pages)) => Reach::of(pages, total),
            _ => Reach::whole(),
        };
        Ok(if reach.touched() { vec![ObjectReach { kind: self.kind(), object, reach }] } else { Vec::new() })
    }
}

/// A file's metadata object, whose statistics, blooms and `iid` list cover every row of its data file.
pub struct StatisticsLocator;

#[async_trait::async_trait]
impl Locator for StatisticsLocator {
    fn kind(&self) -> PageKind { PageKind::Statistics }
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, _: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
        let Site::File { table, file } = site else { return Ok(Vec::new()) };
        let Some(metadata) = &file.metadata else { return Ok(Vec::new()) };
        if !may_hold(table, file, erased)? { return Ok(Vec::new()) }
        Ok(object_key(metadata)?.map(|object| ObjectReach { kind: self.kind(), object, reach: Reach::whole() }).into_iter().collect())
    }
}

fn is_search_run(artefact: &publication::DerivedFile) -> bool {
    artefact.metadata.as_ref().is_some_and(|record| record.kind() == rtdb_format::search_manifest::RECORD_KIND)
}

fn is_write_history(artefact: &publication::DerivedFile) -> bool {
    artefact.metadata.as_ref().is_some_and(|record| record.kind() == rtdb_format::entity_history::KIND)
}

/// Each derived object of `file` that `select` picks, reached whole where the file may hold a subject.
fn derived(kind: PageKind, site: &Site<'_>, erased: &ErasedSubjects, select: fn(&publication::DerivedFile) -> bool) -> Result<Vec<ObjectReach>> {
    let Site::File { table, file } = site else { return Ok(Vec::new()) };
    if !may_hold(table, file, erased)? { return Ok(Vec::new()) }
    let mut reached = Vec::new();
    for artefact in file.artefacts.iter().filter(|artefact| select(artefact)) {
        if let Some(object) = artefact.object.as_ref().map(object_key).transpose()?.flatten() {
            reached.push(ObjectReach { kind, object, reach: Reach::whole() });
        }
    }
    Ok(reached)
}

/// A file's write-history objects, which record every entity's versions.
pub struct WriteHistoryLocator;

#[async_trait::async_trait]
impl Locator for WriteHistoryLocator {
    fn kind(&self) -> PageKind { PageKind::WriteHistory }
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, _: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
        derived(self.kind(), site, erased, is_write_history)
    }
}

/// A file's other derived objects, built from every row of their trie: text terms and accelerator keys.
pub struct ArtefactLocator;

#[async_trait::async_trait]
impl Locator for ArtefactLocator {
    fn kind(&self) -> PageKind { PageKind::Artefact }
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, _: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
        derived(self.kind(), site, erased, |artefact| !is_write_history(artefact))
    }
}

/// A search run held on a file but built over blocks other than the file's own: the file's summary bounds none of
/// those blocks' rows, so any subject of the run's table may be among them, and the run is reached whole.
/// A run over only its writer's own block is reached with the file, by the [`ArtefactLocator`].
pub struct SearchRunLocator;

#[async_trait::async_trait]
impl Locator for SearchRunLocator {
    fn kind(&self) -> PageKind { PageKind::SearchRun }
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, _: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
        let Site::File { table, file } = site else { return Ok(Vec::new()) };
        if erased.of(table).is_none() { return Ok(Vec::new()) }
        let own = file.trie_key.as_deref().and_then(|key| key.parse::<rtdb_format::keys::TrieKey>().ok())
            .filter(|key| key.level() == 0).map(|key| key.through().0 as i64);
        let mut reached = Vec::new();
        for artefact in file.artefacts.iter().filter(|artefact| is_search_run(artefact)) {
            let Some(record) = &artefact.metadata else { continue };
            let change = rtdb_format::log::proto::SearchRunChange::from_artefact(record)?;
            let Some(run) = change.run.filter(|run| run.blocks.iter().any(|block| Some(*block) != own)) else { continue };
            let object = match run.object {
                Some(_) => Some(ObjectKey::new(run.object_key()?)?),
                None => artefact.object.as_ref().map(object_key).transpose()?.flatten(),
            };
            reached.extend(object.map(|object| ObjectReach { kind: self.kind(), object, reach: Reach::whole() }));
        }
        Ok(reached)
    }
}

/// A table's sketch page, whose column sketches register every row's values: reached whole where the root names one
/// that may still hold an erased value. The issuer's own root drops it once it folds the erase, and any other
/// database's root once it folds the `SketchesDropped` its writer appends for it.
pub struct SketchLocator;

#[async_trait::async_trait]
impl Locator for SketchLocator {
    fn kind(&self) -> PageKind { PageKind::Sketch }
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, _: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
        let Site::Catalog { table, catalog, issuer, position } = site else { return Ok(Vec::new()) };
        if erased.of(table).is_none() { return Ok(Vec::new()) }
        let Some(oid) = catalog.table_catalog().entry(table).map(|entry| entry.oid) else { return Ok(Vec::new()) };
        let undropped = if catalog.database_id() != *issuer {
            catalog.undropped_oids(std::slice::from_ref(*table), erased.t_e).contains(&oid)
        } else {
            catalog.at() < *position
        };
        if !undropped { return Ok(Vec::new()) }
        Ok(catalog.sketch_page_key(oid)?.map(|object| ObjectReach { kind: self.kind(), object, reach: Reach::whole() })
            .into_iter().collect())
    }
}

/// Catalog pages hold no value, so no version reaches one.
pub struct CatalogPageLocator;

#[async_trait::async_trait]
impl Locator for CatalogPageLocator {
    fn kind(&self) -> PageKind { PageKind::CatalogPage }
    async fn reach(&self, _: &Site<'_>, _: &ErasedSubjects, _: &dyn PageIndex) -> Result<Vec<ObjectReach>> { Ok(Vec::new()) }
}

/// Root objects hold no value, so no version reaches one.
pub struct RootLocator;

#[async_trait::async_trait]
impl Locator for RootLocator {
    fn kind(&self) -> PageKind { PageKind::Root }
    async fn reach(&self, _: &Site<'_>, _: &ErasedSubjects, _: &dyn PageIndex) -> Result<Vec<ObjectReach>> { Ok(Vec::new()) }
}

/// Every page kind's locator; the footprint is the union of their answers.
pub fn locators() -> [&'static dyn Locator; 8] {
    [&DataLocator, &StatisticsLocator, &WriteHistoryLocator, &ArtefactLocator, &SearchRunLocator, &SketchLocator,
        &CatalogPageLocator, &RootLocator]
}

/// The footprint of `erased` at `site`: each object some locator reaches, with the union of their reach into it,
/// reported once under the first kind that reached it.
pub async fn footprint(site: &Site<'_>, erased: &ErasedSubjects, index: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
    let mut reached: Vec<ObjectReach> = Vec::new();
    for locator in locators() {
        for found in locator.reach(site, erased, index).await? {
            match reached.iter_mut().find(|known| known.object == found.object) {
                Some(known) => known.reach = std::mem::replace(&mut known.reach, Reach::Untouched).union(found.reach),
                None => reached.push(found),
            }
        }
    }
    Ok(reached)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A page index routing every subject to the pages it names.
    struct Routed(Option<BTreeSet<u32>>);

    #[async_trait::async_trait]
    impl PageIndex for Routed {
        async fn data_pages(&self, _: &TableRef, _: &publication::File, _: &ErasedSubjects) -> Result<Option<BTreeSet<u32>>> {
            Ok(self.0.clone())
        }
    }

    fn sealed(pages: u32, sequence: u64) -> publication::PhysicalObject {
        publication::PhysicalObject {
            name: Some(ObjectName { database_id: DatabaseId([1; 32]), seq: sequence }.into()),
            sealed: Some(publication::SealedUnder {
                lineage: Some(vec![2; 16]), keyring: Some(vec![3; 16]), object: Some(0), pages: Some(pages),
            }),
            ..Default::default()
        }
    }

    fn subjects() -> (TableRef, ErasedSubjects) {
        let table = TableRef::new("public", "docs");
        let erased = ErasedSubjects { t_e: Timestamp(100), tables: [(table.clone(), [Iid([7; 16])].into())].into() };
        (table, erased)
    }

    fn file(min_system_from: i64) -> publication::File {
        publication::File {
            data: Some(sealed(10, 1)),
            metadata: Some(sealed(1, 2)),
            summary: Some(publication::Summary {
                metadata: Some(rtdb_format::log::proto::TrieMetadata {
                    temporal_metadata: Some(rtdb_format::log::proto::TemporalMetadata {
                        min_system_from: Some(min_system_from), ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }.with_iid_prefixes(Some(rtdb_format::IidPrefixRange::covering(Iid([7; 16]), Iid([7; 16]))))),
            ..Default::default()
        }
    }

    #[test]
    fn a_footprint_over_a_third_of_an_objects_pages_is_the_whole_object() {
        assert_eq!(Reach::of(BTreeSet::new(), 10), Reach::Untouched);
        assert_eq!(Reach::of([1, 2, 3].into(), 10), Reach::Sparse([1, 2, 3].into()));
        assert_eq!(Reach::of([1, 2, 3, 4].into(), 10), Reach::Whole { reached: [1, 2, 3, 4].into() });
        assert_eq!(Reach::Sparse([1].into()).successor_pages(), [1].into(), "a successor is recorded on the reached page");
        assert_eq!(Reach::whole().successor_pages(), [0].into());
        assert_eq!(Reach::Whole { reached: [3, 4].into() }.successor_pages(), [0].into(), "a whole object's successor is on its first page alone");
    }

    #[tokio::test]
    async fn erasing_one_entity_reaches_only_the_data_pages_its_versions_are_on() {
        let (table, erased) = subjects();
        let file = file(50);
        let site = Site::File { table: &table, file: &file };
        let reached = footprint(&site, &erased, &Routed(Some([4].into()))).await.unwrap();
        let data = reached.iter().find(|object| object.kind == PageKind::Data).expect("the data object is reached");
        assert_eq!(data.reach, Reach::Sparse([4].into()), "one page of ten is a sparse footprint");
        let statistics = reached.iter().find(|object| object.kind == PageKind::Statistics).expect("the statistics are reached");
        assert_eq!(statistics.reach, Reach::whole(), "statistics cover every row");

        let dense = footprint(&site, &erased, &Routed(Some([1, 2, 3, 4].into()))).await.unwrap();
        assert!(matches!(dense[0].reach, Reach::Whole { .. }), "four pages of ten replace the whole object");
        let unindexed = footprint(&site, &erased, &Routed(None)).await.unwrap();
        assert_eq!(unindexed[0].reach, Reach::whole(), "a file with no page index is reached whole");
    }

    #[tokio::test]
    async fn a_file_whose_versions_all_follow_the_erase_is_untouched_and_catalog_pages_never_are() {
        let (table, erased) = subjects();
        let index = Routed(Some([0].into()));
        let (at_t_e, later) = (file(100), file(101));
        let reached = DataLocator.reach(&Site::File { table: &table, file: &at_t_e }, &erased, &index).await.unwrap();
        assert!(!reached.is_empty(), "a version at t_e is erased");
        let reached = DataLocator.reach(&Site::File { table: &table, file: &later }, &erased, &index).await.unwrap();
        assert!(reached.is_empty(), "a later version is new data");
        let site = Site::File { table: &table, file: &at_t_e };
        assert!(CatalogPageLocator.reach(&site, &erased, &index).await.unwrap().is_empty());
        assert!(RootLocator.reach(&site, &erased, &index).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_write_history_object_is_found_through_its_locator_and_reached_whole() {
        let (table, erased) = subjects();
        let mut history = file(50);
        let record = rtdb_format::log::proto::ArtefactRecord { kind: Some(rtdb_format::entity_history::KIND.into()), ..Default::default() };
        history.artefacts.push(publication::DerivedFile { object: Some(sealed(4, 9)), metadata: Some(record) });
        let site = Site::File { table: &table, file: &history };
        let reached = WriteHistoryLocator.reach(&site, &erased, &Routed(None)).await.unwrap();
        assert_eq!(reached.len(), 1);
        assert_eq!(reached[0].reach, Reach::whole());
        assert!(ArtefactLocator.reach(&site, &erased, &Routed(None)).await.unwrap().is_empty(), "write history is its own locator's");
    }

    #[tokio::test]
    async fn a_search_run_over_blocks_beyond_its_writers_own_reaches_the_run_whole() {
        let (table, erased) = subjects();
        let db_writer = |through: i64, blocks: Vec<i64>| {
            let run = rtdb_format::log::proto::SearchRun {
                definition_ordinal: Some(16_390), encoding: Some("body".into()), definition_version: Some(1), blocks,
                digest: Some(vec![1; 32]), locator: Some(vec![1]), file_size: Some(8), source_rows: Some(1), ..Default::default()
            };
            let record = rtdb_format::log::proto::SearchRunChange { run: Some(run), ..Default::default() }.to_artefact().unwrap();
            publication::File {
                trie_key: Some(rtdb_format::keys::TrieKey::l0(Pos(through as u64)).unwrap().to_string()),
                artefacts: vec![publication::DerivedFile { object: Some(sealed(1, 5)), metadata: Some(record) }],
                ..Default::default()
            }
        };
        let index = Routed(None);
        let own = db_writer(4, vec![4]);
        assert!(SearchRunLocator.reach(&Site::File { table: &table, file: &own }, &erased, &index).await.unwrap().is_empty(),
            "a run over its writer's own block is bounded by the writer's summary");
        let merged = db_writer(4, vec![2, 3, 4]);
        let reached = SearchRunLocator.reach(&Site::File { table: &table, file: &merged }, &erased, &index).await.unwrap();
        assert_eq!(reached.iter().map(|object| &object.reach).collect::<Vec<_>>(), [&Reach::whole()]);
        let other = TableRef::new("public", "other");
        assert!(SearchRunLocator.reach(&Site::File { table: &other, file: &merged }, &erased, &index).await.unwrap().is_empty(),
            "a table the erase names no subject of is untouched");
    }
}
