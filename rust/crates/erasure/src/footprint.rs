//! An erase's footprint (IDEAL §6.2 step 2): the pages an erased entity's versions reached in one database's
//! publications, as the union over every page kind of that kind's locator.
//!
//! A unit's pages are its own ([`rtdb_format::ipc::pages`]), each a leaf of its keyring, so a locator answers in pages:
//! a data file's event pages are routed by its page index, and an object built over every row of its file (its
//! statistics, write history and other derived files) or over a whole table (its sketch page) is reached whole.
//! Catalog pages and roots are value-free and are never reached.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_catalog::proto::publication;
use rtdb_storage_encoding::object::published_object_key;
use rtdb_catalog::derived::entity_history::DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR;
use rtdb_unit_contract::key::ObjectKey;
use {
    rtdb_storage_encoding::coord::Version,
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::id::TableRef,
    rtdb_storage_encoding::object::ObjectName,
    rtdb_storage_encoding::coord::SpaceId,
};

use rtdb_fold_persisted::sketch::SketchCatalog;
use rtdb_fold_core::erasure::ErasedSubjects;

#[path = "footprint_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod footprint_step;
use footprint_step::{Extent, Union};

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
    /// A table's sketch page, which a root names and whose column sketches cover the table's rows.
    Sketch,
    /// A catalog page: positions, times, counts and `iid` prefixes only.
    CatalogPage,
    /// A root object: positions and a catalog top-page reference.
    Root,
}

/// Where an erase reaches one object, in its pages: the data pages it patches and punctures.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reach {
    Untouched,
    /// The pages an erased version reached, as the object's page index routes them.
    Pages(Arc<BTreeSet<u32>>),
    /// The object as a whole, with no page named.
    Whole,
}

impl Reach {
    /// `pages` of an object, untouched where there are none.
    pub fn pages(pages: Arc<BTreeSet<u32>>) -> Self {
        if footprint_step::is_touched(footprint_step::of_pages(pages.len())) { Self::Pages(pages) } else { Self::Untouched }
    }

    /// The pages that a data file's index routes an erase to, or the whole object where it has no pages to name.
    fn routed(sealed: bool, pages: Option<Arc<BTreeSet<u32>>>) -> Self {
        if !footprint_step::names_pages(sealed, pages.is_some()) { return Self::Whole; }
        Self::pages(pages.unwrap_or_default())
    }

    pub fn touched(&self) -> bool { footprint_step::is_touched(self.extent()) }

    fn extent(&self) -> Extent {
        match self {
            Self::Untouched => Extent::Untouched,
            Self::Pages(_) => Extent::Pages,
            Self::Whole => Extent::Whole,
        }
    }

    fn into_pages(self) -> Arc<BTreeSet<u32>> {
        match self { Self::Pages(pages) => pages, Self::Untouched | Self::Whole => Arc::default() }
    }

    /// The union of two locators' reach into one object: whole once either is.
    fn union(self, other: Self) -> Self {
        match footprint_step::union(self.extent(), other.extent()) {
            Union::Left => self,
            Union::Right => other,
            Union::Both => {
                let mut pages = self.into_pages();
                let more = other.into_pages();
                if !Arc::ptr_eq(&pages, &more) {
                    Arc::make_mut(&mut pages).extend(more.iter().copied());
                }
                Self::Pages(pages)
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
    Catalog { table: &'a TableRef, catalog: &'a dyn SketchCatalog, issuer: SpaceId, position: Version },
}

/// The page index a [`DataLocator`] routes subjects through, which its caller reads from storage.
#[async_trait::async_trait]
pub trait PageIndex: Send + Sync {
    /// The unit pages of `file`'s data object that hold a version of a subject of `table` at or below `t_e`, as its
    /// page index routes them; `None` where it has no page index to route through.
    async fn data_pages(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Option<Arc<BTreeSet<u32>>>>;
}

/// A page kind's locator: from the subjects of an erase to the pages their versions reached at one site.
#[async_trait::async_trait]
pub trait Locator: Send + Sync {
    fn kind(&self) -> PageKind;
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, index: &dyn PageIndex) -> Result<Vec<ObjectReach>>;
}

/// Whether the union of whole and exact subjects has a key, without building the routing map.
pub(crate) fn names_table(table: &TableRef, erased: &ErasedSubjects) -> bool {
    footprint_step::names_table(erased.of(table).is_some(), erased.versions_of(table).is_some())
}

/// Whether some version in `file` may be one of the erased subjects at or below `t_e`: the file's summary records an
/// `iid` prefix range that holds a subject, and a system time at or below `t_e`. A file without a summary may hold any.
pub fn may_hold(table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<bool> {
    if let Some(known) = footprint_step::without_summary(names_table(table, erased), file.summary.is_some()) { return Ok(known) }
    let first = oldest_version(file);
    if !crate::overlooked::reaches_back(first, erased.t_e.0, None)
        && !crate::overlooked::reaches_back(first, erased.t_e.0, last_named(table, erased))
    {
        return Ok(false);
    }
    may_end(table, file, erased)
}

/// The system time of the oldest version in `file`, where its summary tells it.
fn oldest_version(file: &publication::File) -> Option<i64> {
    file.summary.as_ref()?.metadata.as_ref()?.temporal_metadata.as_ref()?.min_system_from
}

/// The time of the newest version of `table` that the erase names by itself.
fn last_named(table: &TableRef, erased: &ErasedSubjects) -> Option<i64> {
    // EraseMark orders time before version and ordinal.
    erased.versions_of(table).into_iter().flat_map(|versions| versions.values().filter_map(BTreeSet::last))
        .fold(None, |held, mark| Some(footprint_step::newest(held, mark.time.0)))
}

/// Whether some event in `file` may be of an erased subject, at any time. An index entry follows the event that ends its
/// version, so a file whose own versions all come after the erase can still store the key of an erased one: a child ends
/// a version it inherited before it applies the erase of its ancestor.
pub fn may_end(table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<bool> {
    if !names_table(table, erased) { return Ok(false); }
    let Some(summary) = &file.summary else { return Ok(true) };
    let in_range = summary.iid_prefixes()?.map(|range| {
        let (low, high) = range.bounds();
        erased.of(table).is_some_and(|whole| whole.range(low..=high).next().is_some())
            || erased.versions_of(table).is_some_and(|exact| exact.range(low..=high).next().is_some())
    });
    Ok(footprint_step::may_be_in(in_range))
}

/// The key of an object that an erase reaches. One without a name refuses, or a reader would take it for untouched.
fn object_key(object: &publication::PhysicalObject) -> Result<ObjectKey> {
    let name: ObjectName = object.name.clone()
        .ok_or_else(|| Anomaly::from_code(crate::errors::ERASURE_PATCH, "An erase reaches an object without a name"))?.try_into()?;
    Ok(ObjectKey::new(published_object_key(name)?)?)
}

/// The event pages of a data file, routed to by its page index: the pages holding a subject's version at or below
/// `t_e`. A file without a page index, or an unsealed one, is reached whole.
pub struct DataLocator;

#[async_trait::async_trait]
impl Locator for DataLocator {
    fn kind(&self) -> PageKind { PageKind::Data }
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, index: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
        let Site::File { table, file } = site else { return Ok(Vec::new()) };
        let Some(data) = &file.data else { return Ok(Vec::new()) };
        if !may_hold(table, file, erased)? { return Ok(Vec::new()) }
        let object = object_key(data)?;
        let reach = Reach::routed(data.sealed.is_some(), index.data_pages(table, file, erased).await?);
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
        Ok(vec![ObjectReach { kind: self.kind(), object: object_key(metadata)?, reach: Reach::Whole }])
    }
}

fn is_write_history(artefact: &publication::DerivedFile) -> bool {
    artefact.metadata.as_ref().is_some_and(|record| {
        footprint_step::same_kind(record.kind().as_bytes(), ENTITY_HISTORY_DESCRIPTOR.id.as_str().as_bytes())
    })
}

/// Reaches the supplied objects whole where the file passes `gate`.
fn derived<'a, Objects: Iterator<Item = &'a publication::PhysicalObject>>(
    reached: &mut Vec<ObjectReach>, kind: PageKind, site: &Site<'a>, erased: &ErasedSubjects,
    gate: fn(&TableRef, &publication::File, &ErasedSubjects) -> Result<bool>,
    objects: impl FnOnce(&'a publication::File) -> Objects,
) -> Result<()> {
    let Site::File { table, file } = site else { return Ok(()) };
    if !gate(table, file, erased)? { return Ok(()) }
    let objects = objects(file);
    reached.reserve(objects.size_hint().0);
    for physical in objects {
        reached.push(ObjectReach { kind, object: object_key(physical)?, reach: Reach::Whole });
    }
    Ok(())
}

/// A file's write-history objects, which record every entity's versions.
pub struct WriteHistoryLocator;

#[async_trait::async_trait]
impl Locator for WriteHistoryLocator {
    fn kind(&self) -> PageKind { PageKind::WriteHistory }
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, _: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
        let mut reached = Vec::new();
        derived(&mut reached, self.kind(), site, erased, may_hold, |file| {
            file.artefacts.iter().filter(|artefact| is_write_history(artefact)).filter_map(|artefact| artefact.object.as_ref())
        })?;
        Ok(reached)
    }
}

/// Exact unit-set and backfill objects beside a published trie.
pub struct ArtefactLocator;

#[async_trait::async_trait]
impl Locator for ArtefactLocator {
    fn kind(&self) -> PageKind { PageKind::Artefact }
    async fn reach(&self, site: &Site<'_>, erased: &ErasedSubjects, _: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
        let mut reached = Vec::new();
        derived(&mut reached, self.kind(), site, erased, may_hold, |file| file.unit_set.iter())?;
        derived(&mut reached, self.kind(), site, erased, may_end, |file| {
            file.index_backfills.iter().flat_map(publication::IndexBackfill::objects)
        })?;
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
        if !names_table(table, erased) { return Ok(Vec::new()) }
        Ok(catalog.reached_sketch(table, *issuer, *position, erased.t_e)?
            .map(|object| ObjectReach { kind: self.kind(), object, reach: Reach::Whole })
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
pub fn locators() -> [&'static dyn Locator; 7] {
    [&DataLocator, &StatisticsLocator, &WriteHistoryLocator, &ArtefactLocator, &SketchLocator,
        &CatalogPageLocator, &RootLocator]
}

/// The footprint of `erased` at `site`: each object some locator reaches, with the union of their reach into it,
/// reported once under the first kind that reached it.
pub async fn footprint(site: &Site<'_>, erased: &ErasedSubjects, index: &dyn PageIndex) -> Result<Vec<ObjectReach>> {
    let mut reached: Vec<ObjectReach> = Vec::new();
    for locator in locators() {
        let found = locator.reach(site, erased, index).await?;
        if reached.is_empty() { reached = found; } else { reached.extend(found); }
    }
    merge_reach(&mut reached);
    Ok(reached)
}

/// Group references by key without copying keys or moving page sets.
/// A stable sort leaves the first locator at the front of each group, in its original output slot.
fn merge_reach(reached: &mut Vec<ObjectReach>) {
    if reached.is_sorted_by(|a, b| a.object < b.object) { return; }
    let count = reached.len();
    let mut by_key: Vec<_> = reached.iter_mut().collect();
    by_key.sort_by(|a, b| a.object.cmp(&b.object));
    by_key.dedup_by(|later, first| {
        if later.object != first.object { return false; }
        let prior = std::mem::replace(&mut first.reach, Reach::Untouched);
        first.reach = prior.union(std::mem::replace(&mut later.reach, Reach::Untouched));
        true
    });
    if by_key.len() < count { reached.retain(|found| found.reach.touched()); }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::timestamp::Timestamp;
    use super::*;

    /// A page index routing every subject to the pages it names.
    struct Routed(Option<Arc<BTreeSet<u32>>>);

    #[async_trait::async_trait]
    impl PageIndex for Routed {
        async fn data_pages(&self, _: &TableRef, _: &publication::File, _: &ErasedSubjects) -> Result<Option<Arc<BTreeSet<u32>>>> {
            Ok(self.0.clone())
        }
    }

    fn sealed(pages: u32, sequence: u64) -> publication::PhysicalObject {
        publication::PhysicalObject {
            name: Some(rtdb_storage_encoding::object::PhysicalObjectName {
                database_id: uuid::uuid!("00000000-0000-4000-8000-000000000001"),
                sequence,
            }.history_name().into()),
            sealed: Some(publication::SealedUnder {
                lineage: Some(vec![2; 16]), keyring: Some(vec![3; 16]), object: Some(0), pages: Some(pages), overlay: None,
            }),
            ..Default::default()
        }
    }

    fn subjects() -> (TableRef, ErasedSubjects) {
        let table = TableRef::new("public", "docs");
        let erased = ErasedSubjects { t_e: Timestamp(100), version: 0, tables: [(table.clone(), [(Iid([7; 16]), 0)].into())].into(), versions: Default::default() };
        (table, erased)
    }

    fn file(min_system_from: i64) -> publication::File {
        publication::File {
            data: Some(sealed(10, 1)),
            metadata: Some(sealed(1, 2)),
            summary: Some(publication::Summary {
                metadata: Some(rtdb_format::trie::proto::TrieMetadata {
                    temporal_metadata: Some(rtdb_format::trie::proto::TemporalMetadata {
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
    fn a_reach_is_whole_once_any_locator_reaches_the_object_whole() {
        assert_eq!(Reach::pages(Arc::default()), Reach::Untouched);
        assert_eq!(Reach::pages(Arc::new([1].into())).union(Reach::Whole), Reach::Whole);
    }

    #[test]
    fn union_shares_identical_routes_and_keeps_each_cached_answer_immutable() {
        let cached = Arc::new(BTreeSet::from([1, 3]));
        let reach = Reach::pages(Arc::clone(&cached));
        let same = reach.clone().union(reach.clone());
        assert!(matches!(same, Reach::Pages(pages) if Arc::ptr_eq(&pages, &cached)));
        let combined = reach.union(Reach::pages(Arc::new([3, 5].into())));
        assert_eq!(combined, Reach::Pages(Arc::new([1, 3, 5].into())));
        assert_eq!(*cached, BTreeSet::from([1, 3]));
    }

    #[tokio::test]
    async fn repeated_backfills_keep_the_first_locator_and_order_when_a_page_reaches_the_whole_object() {
        let (table, erased) = subjects();
        let mut descriptor = file(50);
        descriptor.unit_set = Some(sealed(1, 8));
        descriptor.index_backfills.push(publication::IndexBackfill {
            identity: Some(vec![5; 32]), generation: Some(1),
            outcome: Some(publication::index_backfill::Outcome::Runs(publication::IndexRuns {
                objects: [5, 1, 3, 5, 2, 8, 1].map(|seq| sealed(10, seq)).into(),
            })),
            planned: None,
        });
        let site = Site::File { table: &table, file: &descriptor };
        let reached = footprint(&site, &erased, &Routed(Some(Arc::new([4].into())))).await.unwrap();
        let expected = [1, 2, 8, 5, 3].map(|seq| object_key(&sealed(1, seq)).unwrap());
        assert_eq!(reached.iter().map(|one| &one.object).collect::<Vec<_>>(), expected.each_ref());
        assert_eq!(reached[0].kind, PageKind::Data);
        assert_eq!(reached[1].kind, PageKind::Statistics);
        assert!(reached.iter().all(|one| one.reach == Reach::Whole));
    }

    #[test]
    fn adjacent_and_separated_routes_union_pages_in_the_first_slot() {
        let mut reached: Vec<_> = [2, 2, 1, 2, 1].into_iter().zip(0..).map(|(seq, page)| ObjectReach {
            kind: PageKind::Data, object: object_key(&sealed(10, seq)).unwrap(), reach: Reach::pages(Arc::new([page].into())),
        }).collect();
        merge_reach(&mut reached);
        assert_eq!(reached.len(), 2);
        assert_eq!(reached[0].reach, Reach::Pages(Arc::new([0, 1, 3].into())));
        assert_eq!(reached[1].reach, Reach::Pages(Arc::new([2, 4].into())));
    }

    #[tokio::test]
    async fn erasing_one_entity_reaches_only_the_data_pages_its_versions_are_on() {
        let (table, erased) = subjects();
        let file = file(50);
        let site = Site::File { table: &table, file: &file };
        let pages = Arc::new(BTreeSet::from([4]));
        let reached = footprint(&site, &erased, &Routed(Some(Arc::clone(&pages)))).await.unwrap();
        let data = reached.iter().find(|object| object.kind == PageKind::Data).expect("the data object is reached");
        assert!(matches!(&data.reach, Reach::Pages(held) if Arc::ptr_eq(held, &pages)));
        let statistics = reached.iter().find(|object| object.kind == PageKind::Statistics).expect("the statistics are reached");
        assert_eq!(statistics.reach, Reach::Whole, "statistics cover every row");

        let unindexed = footprint(&site, &erased, &Routed(None)).await.unwrap();
        assert_eq!(unindexed[0].reach, Reach::Whole, "a file with no page index is reached whole");
    }

    #[tokio::test]
    async fn a_file_whose_versions_all_follow_the_erase_is_untouched_and_catalog_pages_never_are() {
        let (table, erased) = subjects();
        let index = Routed(Some(Arc::new([0].into())));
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
    async fn an_object_without_a_name_refuses_only_where_the_erase_reaches_its_file() {
        let (table, erased) = subjects();
        let mut nameless = file(50);
        nameless.metadata.as_mut().unwrap().name = None;
        let refused = footprint(&Site::File { table: &table, file: &nameless }, &erased, &Routed(None)).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::ERASURE_PATCH);
        let elsewhere = TableRef::new("public", "other");
        assert!(footprint(&Site::File { table: &elsewhere, file: &nameless }, &erased, &Routed(None)).await.unwrap().is_empty());
    }

    #[test]
    fn both_subject_maps_seek_inclusive_prefix_bounds_and_respect_the_latest_named_time() {
        use rtdb_fold_core::erasure::EraseMark;
        let (table, mut erased) = subjects();
        let range = rtdb_format::IidPrefixRange::covering(Iid([4; 16]), Iid([6; 16]));
        let (low, high) = range.bounds();
        let mark = |time, version| EraseMark { time: Timestamp(time), version, ordinal: 0 };
        let mut candidate = file(130);
        candidate.summary = candidate.summary.map(|summary| summary.with_iid_prefixes(Some(range)));
        erased.versions.insert(table.clone(), [
            (low, BTreeSet::from([mark(80, 9), mark(130, 1)])),
            (high, BTreeSet::from([mark(110, 8)])),
        ].into());
        assert_eq!(last_named(&table, &erased), Some(130));
        assert!(may_hold(&table, &candidate, &erased).unwrap());
        erased.versions.get_mut(&table).unwrap().remove(&low);
        assert!(may_end(&table, &candidate, &erased).unwrap());
        assert!(!may_hold(&table, &candidate, &erased).unwrap());
        erased.versions.clear();
        assert!(!may_end(&table, &candidate, &erased).unwrap());
        for iid in [Iid([3; 16]), low, high, Iid([7; 16])] {
            erased.tables.insert(table.clone(), [(iid, 0)].into());
            assert_eq!(may_end(&table, &candidate, &erased).unwrap(), range.may_hold(iid));
        }
    }

    #[test]
    fn either_whole_or_exact_subjects_name_the_table() {
        let (table, mut erased) = subjects();
        assert!(names_table(&table, &erased));
        erased.versions.insert(table.clone(), [(Iid([8; 16]), BTreeSet::new())].into());
        assert!(names_table(&table, &erased));
        erased.tables.clear();
        assert!(names_table(&table, &erased));
        erased.versions.clear();
        assert!(!names_table(&table, &erased));
    }

    #[test]
    fn empty_subjects_and_later_files_skip_an_invalid_summary_only_when_irrelevant() {
        let (table, mut erased) = subjects();
        let mut candidate = file(101);
        candidate.summary.as_mut().unwrap().last_iid = None;
        assert!(!may_hold(&table, &candidate, &erased).unwrap());
        assert!(may_end(&table, &candidate, &erased).is_err());
        erased.tables.get_mut(&table).unwrap().clear();
        erased.versions.insert(table.clone(), Default::default());
        assert!(!names_table(&table, &erased));
        assert!(!may_end(&table, &candidate, &erased).unwrap());
        erased.versions.get_mut(&table).unwrap().insert(Iid([7; 16]), BTreeSet::new());
        assert_eq!(names_table(&table, &erased), erased.reach(&table).is_some());
        assert!(may_end(&table, &candidate, &erased).is_err());
        candidate.summary = None;
        assert!(may_hold(&table, &candidate, &erased).unwrap());
    }

    #[test]
    fn a_file_that_does_not_tell_its_oldest_version_may_hold_an_erased_one() {
        let (table, erased) = subjects();
        let mut untold = file(101);
        assert!(!may_hold(&table, &untold, &erased).unwrap());
        untold.summary.as_mut().unwrap().metadata.as_mut().unwrap().temporal_metadata.as_mut().unwrap().min_system_from = None;
        assert!(may_hold(&table, &untold, &erased).unwrap());
    }

    #[tokio::test]
    async fn a_write_history_object_is_found_through_its_locator_and_reached_whole() {
        let (table, erased) = subjects();
        let mut history = file(50);
        let record = rtdb_format::trie::proto::ArtefactRecord { kind: Some(ENTITY_HISTORY_DESCRIPTOR.id.to_string()), scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32), ..Default::default() };
        history.artefacts.push(publication::DerivedFile { object: Some(sealed(4, 9)), metadata: Some(record), planned: None });
        let site = Site::File { table: &table, file: &history };
        let reached = WriteHistoryLocator.reach(&site, &erased, &Routed(None)).await.unwrap();
        assert_eq!(reached.len(), 1);
        assert_eq!(reached[0].reach, Reach::Whole);
        assert!(ArtefactLocator.reach(&site, &erased, &Routed(None)).await.unwrap().is_empty(), "write history is its own locator's");
    }

    #[tokio::test]
    async fn an_ordered_section_on_a_later_trie_is_reached_since_it_can_retract_an_erased_version() {
        let (table, erased) = subjects();
        let mut later = file(101);
        later.index_backfills.push(publication::IndexBackfill {
            identity: Some(vec![1; 32]), generation: Some(1),
            outcome: Some(publication::index_backfill::Outcome::Runs(publication::IndexRuns { objects: vec![sealed(4, 9)] })),
            planned: None,
        });
        let reached = footprint(&Site::File { table: &table, file: &later }, &erased, &Routed(None)).await.unwrap();
        assert_eq!(reached.iter().map(|object| object.kind).collect::<Vec<_>>(), [PageKind::Artefact], "the rows themselves are later data");

        let elsewhere = Some(rtdb_format::IidPrefixRange::covering(Iid([9; 16]), Iid([9; 16])));
        later.summary = later.summary.take().map(|summary| summary.with_iid_prefixes(elsewhere));
        let reached = footprint(&Site::File { table: &table, file: &later }, &erased, &Routed(None)).await.unwrap();
        assert!(reached.is_empty(), "no event of the file ends a version of the subject");
    }
}
