//! The versions that an erase takes from one view of a table and that its ledger entry does not name, held against the
//! index sections of the whole view.
//!
//! The retraction of a version lies beside the event that ended it, so often in another file than the version. A version
//! that an entry names is looked for in every section by that name. One that only its unit names is known to the file that
//! holds it alone, so the files of a view are read first and their sections after them.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_catalog::proto::publication;
use rtdb_fold_core::erasure::EraseMark;
use rtdb_fold_persisted::{catalog::CatalogFile, persisted::HeldVersions};
use rtdb_index::section::SignedEntry;
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::{id::Iid, object::ObjectName};
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use super::{line_step, plan::{SourceCut, SourceCuts}, unseen::{Shown, additional_view, hidden, may_hide, newest_cap, oldest_generation, search_needed}};

/// The object of each index section beside `file`: those written with it, and those that a backfill built later. A failed
/// backfill's marker is not a section.
pub(super) fn section_objects(file: &publication::File) -> impl Iterator<Item = &publication::PhysicalObject> {
    use publication::index_backfill::Outcome;

    file.sections.iter().filter_map(|held| held.object.as_ref())
        .chain(file.index_backfills.iter().flat_map(|backfill| match &backfill.outcome {
            Some(Outcome::Runs(runs)) => runs.objects.as_slice(),
            Some(Outcome::Failure(_)) | None => &[],
        }))
}

/// A file with just one distinct view needs no separate allocation.
/// Preserve first-seen order for the digest of the audit reading.
enum RootViews {
    One(Shown),
    Several(Vec<Shown>),
}

impl RootViews {
    fn as_slice(&self) -> &[Shown] {
        match self {
            Self::One(view) => std::slice::from_ref(view),
            Self::Several(views) => views,
        }
    }

    fn push(&mut self, view: Shown) {
        match self {
            Self::One(first) => *self = Self::Several(vec![*first, view]),
            Self::Several(views) => views.push(view),
        }
    }
}

/// What the retained roots show of one file, and the bounds of the versions that its sections can name.
/// Every entry of a section is of its generation or a later one.
struct Roots {
    shown: RootViews,
    oldest: u64,
    newest: u64,
}

/// One table under review.
/// Only views after the first distinct one per file need a membership index, discarded at the end of the table.
#[derive(Default)]
pub(super) struct UnseenFiles {
    files: BTreeMap<ObjectName, Roots>,
    additional: BTreeSet<(ObjectName, u64, u64, i64)>,
}

impl UnseenFiles {
    /// Adds what one retained root shows of `file`.
    pub(super) fn add(&mut self, file: &CatalogFile, shown: Shown) {
        let generations = file.descriptor.sections.iter().map(|held| held.generation)
            .chain(file.descriptor.index_backfills.iter().map(|backfill| backfill.generation));
        self.record(file.meta.object.name, file.capped_at.0, generations, shown);
    }

    fn record(&mut self, name: ObjectName, cap: u64, generations: impl Iterator<Item = Option<u64>>, shown: Shown) {
        let roots = self.files.entry(name)
            .or_insert_with(|| Roots { shown: RootViews::One(shown), oldest: u64::MAX, newest: 0 });
        roots.oldest = generations.fold(roots.oldest, oldest_generation);
        roots.newest = newest_cap(roots.newest, cap);
        if roots.shown.as_slice().first().is_none_or(|first| additional_view(*first, shown))
            && self.additional.insert((name, shown.from, shown.to, shown.until))
        {
            roots.shown.push(shown);
        }
    }
}

/// Passive: the files whose sections can name a version that no retained root shows, each with what every root shows of it.
#[derive(Default)]
pub(super) struct Unseen(BTreeMap<TableRef, BTreeMap<ObjectName, Roots>>);

impl Unseen {
    /// Leaves out each file whose sections name only versions that some root shows. Every root was added before.
    pub(super) fn settled(&mut self, table: TableRef, review: UnseenFiles) {
        let mut files = review.files;
        files.retain(|_, roots| may_hide(roots.shown.as_slice(), roots.oldest, roots.newest));
        if !files.is_empty() { self.0.insert(table, files); }
    }

    pub(super) fn tables(&self) -> impl Iterator<Item = &TableRef> { self.0.keys() }

    /// What the roots show of the file, or nothing where its sections need no search.
    pub(super) fn of(&self, table: &TableRef, file: ObjectName) -> &[Shown] {
        self.0.get(table).and_then(|files| files.get(&file)).map_or(&[], |roots| roots.shown.as_slice())
    }
}

/// Passive: versions of the files of one view, each with the version line that it counts on.
pub(super) struct ViewVersions<'a> {
    lines: &'a SourceCuts,
    files: Vec<(SourceCut, Arc<HeldVersions>)>,
}

impl<'a> ViewVersions<'a> {
    pub(super) fn over(lines: &'a SourceCuts) -> Self { Self { lines, files: Vec::new() } }

    /// Adds what was found in a file of the line `source`.
    pub(super) fn add(&mut self, source: SourceCut, versions: Arc<HeldVersions>) {
        if !versions.versions.is_empty() { self.files.push((source, versions)); }
    }

    /// Hold the file maps in place until the last section of this view has been read.
    pub(super) fn indexed(&mut self, memory: &Arc<MemoryBudget>) -> Result<IndexedVersions<'_>> {
        self.files.sort_unstable_by_key(|(source, _)| *source);
        let mut files = Vec::new();
        for group in self.files.chunk_by(|a, b| a.0 == b.0) {
            let Some((source, _)) = group.first() else { continue };
            let versions = VersionsOnLine::of(group.iter().map(|(_, held)| &held.versions), memory)?;
            files.push((*source, HeldLine { versions }));
        }
        Ok(IndexedVersions { lines: self.lines, files })
    }
}

type VersionRows = BTreeMap<Iid, BTreeSet<EraseMark>>;

struct VersionSpan<'a> {
    first: &'a Iid,
    last: &'a Iid,
    rows: &'a VersionRows,
}

/// Disjoint spans use the existing file trees.
/// Only overlapping spans need an index of individual marks, borrowed from the funded trees.
enum VersionRun<'a> {
    File(&'a VersionRows),
    Joined { marks: Vec<(&'a Iid, &'a EraseMark)>, _charge: Arc<MemoryReservation> },
}

impl<'a> VersionRun<'a> {
    fn of(group: &[VersionSpan<'a>], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if let [file] = group { return Ok(Self::File(file.rows)); }
        let count = group.iter().flat_map(|file| file.rows.values())
            .fold(0usize, |n, marks| n.saturating_add(marks.len()));
        let charge = memory.reserve(count.saturating_mul(size_of::<(&Iid, &EraseMark)>()))?;
        let mut marks = Vec::with_capacity(count);
        for file in group {
            for (iid, versions) in file.rows {
                marks.extend(versions.iter().map(|mark| (iid, mark)));
            }
        }
        marks.sort_unstable();
        marks.dedup();
        Ok(Self::Joined { marks, _charge: charge })
    }

    fn get(&self, iid: &Iid) -> Option<MarksOnLine<'_>> {
        match self {
            Self::File(rows) => rows.get(iid).map(MarksOnLine::File),
            Self::Joined { marks, .. } => {
                let (_, tail) = marks.split_at(marks.partition_point(|(key, _)| *key < iid));
                let ((first, _), rest) = tail.split_first()?;
                if *first != iid { return None; }
                let count = if rest.first().is_some_and(|(key, _)| *key == iid) {
                    1 + rest.partition_point(|(key, _)| *key == iid)
                } else { 1 };
                Some(MarksOnLine::Joined(tail.split_at(count).0))
            }
        }
    }
}

enum MarksOnLine<'a> {
    File(&'a BTreeSet<EraseMark>),
    Joined(&'a [(&'a Iid, &'a EraseMark)]),
}

impl MarksOnLine<'_> {
    fn contains(&self, mark: &EraseMark) -> bool {
        match self {
            Self::File(marks) => marks.contains(mark),
            Self::Joined(marks) => marks.binary_search_by(|(_, held)| (*held).cmp(mark)).is_ok(),
        }
    }
}

/// Each run is keyed by its inclusive last IID.
struct VersionsOnLine<'a>(Vec<(&'a Iid, VersionRun<'a>)>);

impl<'a> VersionsOnLine<'a> {
    fn of(files: impl Iterator<Item = &'a VersionRows>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut spans: Vec<_> = files.filter_map(|rows| Some(VersionSpan {
            first: rows.first_key_value()?.0, last: rows.last_key_value()?.0, rows,
        })).collect();
        spans.sort_unstable_by_key(|span| span.first);
        let mut remaining = spans.as_slice();
        let mut runs = Vec::new();
        while let Some((first, rest)) = remaining.split_first() {
            let (mut last, mut count) = (first.last, 1);
            for span in rest {
                if span.first > last { break; }
                last = last.max(span.last);
                count += 1;
            }
            let (group, tail) = remaining.split_at(count);
            runs.push((last, VersionRun::of(group, memory)?));
            remaining = tail;
        }
        Ok(Self(runs))
    }

    fn get(&self, iid: &Iid) -> Option<MarksOnLine<'_>> {
        let (_, run) = self.0.get(self.0.partition_point(|(last, _)| *last < iid))?;
        run.get(iid)
    }
}

struct HeldLine<'a> {
    versions: VersionsOnLine<'a>,
}

/// One version index per source cut, shared by every section of this view.
pub(super) struct IndexedVersions<'a> {
    lines: &'a SourceCuts,
    files: Vec<(SourceCut, HeldLine<'a>)>,
}

impl IndexedVersions<'_> {
    /// These versions and those that no retained root shows, for one file of which the roots show `shown`.
    pub(super) fn beside<'v>(&'v self, shown: &'v [Shown]) -> Beside<'v> { Beside { view: self, shown } }
}

/// What the index sections beside one file must not name.
pub(super) struct Beside<'a> {
    view: &'a IndexedVersions<'a>,
    shown: &'a [Shown],
}

/// Each line's versions with the last version it shares with the section's line, and what the roots show of the file.
pub(super) struct LineVersions<'a> {
    files: Vec<(Option<u64>, &'a HeldLine<'a>)>,
    shown: &'a [Shown],
}

impl LineVersions<'_> {
    /// Whether `entry` goes. Another line gives the number of its version to another commit past their fork, and that one's
    /// row can stand. A read under a cap judges an entry by its own slice, and shows each that has none.
    pub(super) fn names(&self, entry: &SignedEntry) -> bool {
        let version = &entry.version;
        let starts = line_step::starts_at(entry.temporal_bounds().map(|(slice, _)| slice.from));
        let mark = EraseMark { time: Timestamp(version.system_from), version: version.version, ordinal: version.ordinal };
        hidden(self.shown, version.version, starts) || self.files.iter().any(|(shared, held)| {
            line_step::means_one_commit(*shared, version.version)
                && held.versions.get(&Iid(version.iid)).is_some_and(|versions| versions.contains(&mark))
        })
    }
}

impl<'a> Beside<'a> {
    /// What the sections beside a file of the line `source` must not name.
    pub(super) fn on(&self, source: SourceCut) -> Result<LineVersions<'a>> {
        let view = self.view;
        let files = view.files.iter().map(|(line, versions)| Ok((view.lines.shared(*line, source)?, versions)));
        Ok(LineVersions { files: files.collect::<Result<_>>()?, shown: self.shown })
    }

    /// Whether a section beside `file` that still opens names one of these versions, asserted or retracted. The patch of a
    /// file drops each section that a backfill built, so one of those needs no rewrite of its own.
    pub(super) async fn named_beside(&self, store: &UnitStore, file: &publication::File, source: SourceCut) -> Result<bool> {
        if !search_needed(self.view.files.len(), self.shown.len()) { return Ok(false) }
        let named = self.on(source)?;
        for object in section_objects(file) {
            let Some((key, _, _)) = super::sealed_object(Some(object))? else { continue };
            if named.section_names(store, &key).await? { return Ok(true); }
        }
        Ok(false)
    }
}

impl LineVersions<'_> {
    async fn section_names(&self, store: &UnitStore, key: &rtdb_unit_contract::key::ObjectKey) -> Result<bool> {
        match store.read_object(key, ObjectRead::Whole).await {
            Ok(bytes) => {
                let section = rtdb_index::section::Section::decode(&bytes)?;
                return Ok(section.entries().iter().any(|entry| self.names(entry)));
            }
            Err(error) => line_step::section_error(matches!(&error, rtdb_unit_contract::error::Error::KeyPunctured { .. }), error)?,
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::{projection::VersionId, section::{Sign, Summary}};

    #[test]
    fn root_views_keep_digest_order_widen_duplicate_bounds_and_settle_each_table_independently() {
        let a = TableRef::new("one", "docs");
        let b = TableRef::new("two", "docs");
        let space = rtdb_storage_encoding::object::ObjectSpace::from_bytes([1; 32]);
        let [first, second, whole] = [1, 2, 3].map(|seq| ObjectName { space, seq });
        let cap = Shown { from: 0, to: 5, until: i64::MAX };
        let earlier = Shown { to: 3, ..cap };
        let valid = Shown { until: -4, ..cap };
        let mut files = UnseenFiles::default();
        files.record(first, 5, [Some(1)].into_iter(), cap);
        files.record(first, 9, [Some(2)].into_iter(), cap);
        assert!(files.additional.is_empty());
        for view in [cap, valid, earlier, valid, cap, earlier] {
            files.record(second, 7, [None].into_iter(), view);
        }
        files.record(whole, 5, [Some(2)].into_iter(), cap);
        assert_eq!(files.additional.len(), 2);
        let mut unseen = Unseen::default();
        unseen.settled(a.clone(), files);
        let mut files = UnseenFiles::default();
        files.record(first, 4, [Some(3)].into_iter(), earlier);
        unseen.settled(b.clone(), files);
        unseen.settled(TableRef::new("empty", "docs"), UnseenFiles::default());
        assert_eq!(unseen.tables().collect::<Vec<_>>(), vec![&a, &b]);
        assert_eq!(unseen.of(&a, first), &[cap]);
        assert_eq!(unseen.of(&a, second), &[cap, valid, earlier]);
        assert!(unseen.of(&a, whole).is_empty());
        assert_eq!(unseen.of(&b, first), &[earlier]);
        assert!(unseen.of(&b, second).is_empty());
    }

    fn file(keys: &[(u8, u64)]) -> VersionRows {
        let mut rows = VersionRows::new();
        for &(iid, version) in keys {
            rows.entry(Iid([iid; 16])).or_default().insert(EraseMark { time: Timestamp(-7), version, ordinal: 3 });
        }
        rows
    }

    #[test]
    fn separate_ranges_borrow_their_trees_and_only_overlapping_ranges_charge_marks() {
        let files = [
            file(&[(255, 7)]), file(&[(30, 2), (45, 3)]), file(&[(10, 0), (20, 1)]),
            file(&[(20, 1), (32, 4)]), file(&[(0, 0)]), file(&[]), file(&[(11, 5)]),
            file(&[(80, 5)]), file(&[(80, u64::MAX)]),
        ];
        let bytes = 9 * size_of::<(&Iid, &EraseMark)>();
        let short = MemoryBudget::new(bytes - 1);
        assert!(VersionsOnLine::of(files.iter(), &short).is_err());
        assert_eq!(short.used_bytes(), 0);
        let memory = MemoryBudget::new(bytes);
        let versions = VersionsOnLine::of(files.iter().rev(), &memory).unwrap();
        assert_eq!(memory.used_bytes(), bytes);
        assert_eq!(versions.0.len(), 4);
        for id in 0..=u8::MAX {
            let iid = Iid([id; 16]);
            let found = versions.get(&iid);
            assert_eq!(found.is_some(), files.iter().any(|rows| rows.contains_key(&iid)));
            for version in [0, 1, 2, 3, 4, 5, 6, 7, u64::MAX] {
                let mark = EraseMark { time: Timestamp(-7), version, ordinal: 3 };
                assert_eq!(
                    found.as_ref().is_some_and(|marks| marks.contains(&mark)),
                    files.iter().any(|rows| rows.get(&iid).is_some_and(|marks| marks.contains(&mark))),
                );
            }
        }
        drop(versions);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_retraction_requires_all_four_fields_on_a_shared_commit_or_an_unseen_version() {
        let files = [file(&[(4, 5)]), file(&[(4, 6)]), file(&[(9, 5)])];
        let versions = VersionsOnLine::of(files.iter(), &MemoryBudget::new(1024)).unwrap();
        let held = HeldLine { versions };
        let names = LineVersions { files: vec![(Some(5), &held)], shown: &[] };
        let entry = |id, time, version, ordinal| SignedEntry {
            key: vec![], version: VersionId { iid: [id; 16], system_from: time, version, ordinal },
            at: 9, time: 0, sign: Sign::Minus, payload: vec![], summary: Summary::default(),
        };
        assert!(names.names(&entry(4, -7, 5, 3)));
        assert!(names.names(&entry(9, -7, 5, 3)));
        assert!(!names.names(&entry(5, -7, 5, 3)));
        assert!(!names.names(&entry(4, -8, 5, 3)));
        assert!(!names.names(&entry(4, -7, 4, 3)));
        assert!(!names.names(&entry(4, -7, 5, 2)));
        assert!(!names.names(&entry(4, -7, 6, 3)));
        let hidden = LineVersions { files: vec![(None, &held)], shown: &[Shown { from: 0, to: 5, until: i64::MAX }] };
        assert!(!hidden.names(&entry(4, -7, 5, 3)));
        assert!(hidden.names(&entry(4, -7, 6, 3)));
    }
}
