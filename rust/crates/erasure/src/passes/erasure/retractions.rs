//! The versions that an erase takes from one view of a table and that its ledger entry does not name, held against the
//! index sections of the whole view.
//!
//! The retraction of a version lies beside the event that ended it, so often in another file than the version. A version
//! that an entry names is looked for in every section by that name. One that only its unit names is known to the file that
//! holds it alone, so the files of a view are read first and their sections after them.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_catalog::proto::publication;
use rtdb_fold_core::erasure::EraseMark;
use rtdb_fold_persisted::{catalog::CatalogFile, persisted::HeldVersions};
use rtdb_index::section::SignedEntry;
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::{id::Iid, object::ObjectName};
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use super::{line_step, plan::{SourceCut, SourceCuts}, unseen::{Shown, hidden, may_hide, newest_cap, oldest_generation, search_needed}};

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

/// What the retained roots show of one file, and the bounds of the versions that its sections can name. Every entry of a
/// section is of its generation or a later one.
struct Roots {
    shown: Vec<Shown>,
    oldest: u64,
    newest: u64,
}

/// Passive: the files whose sections can name a version that no retained root shows, each with what every root shows of it.
#[derive(Default)]
pub(super) struct Unseen(BTreeMap<(TableRef, ObjectName), Roots>);

impl Unseen {
    /// Adds what one retained root shows of `file`.
    pub(super) fn add(&mut self, table: &TableRef, file: &CatalogFile, shown: Shown) {
        let roots = self.0.entry((table.clone(), file.meta.object.name))
            .or_insert_with(|| Roots { shown: Vec::new(), oldest: u64::MAX, newest: 0 });
        let generations = file.descriptor.sections.iter().map(|held| held.generation)
            .chain(file.descriptor.index_backfills.iter().map(|backfill| backfill.generation));
        roots.oldest = generations.fold(roots.oldest, oldest_generation);
        roots.newest = newest_cap(roots.newest, file.capped_at.0);
        if !roots.shown.contains(&shown) { roots.shown.push(shown); }
    }

    /// Leaves out each file whose sections name only versions that some root shows. Every root was added before.
    pub(super) fn settled(mut self) -> Self {
        self.0.retain(|_, roots| may_hide(&roots.shown, roots.oldest, roots.newest));
        self
    }

    pub(super) fn tables(&self) -> impl Iterator<Item = &TableRef> { self.0.keys().map(|(table, _)| table) }

    /// What the roots show of the file, or nothing where its sections need no search.
    pub(super) fn of(&self, table: &TableRef, file: ObjectName) -> &[Shown] {
        self.0.get(&(table.clone(), file)).map_or(&[], |roots| roots.shown.as_slice())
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

    /// These versions and those that no retained root shows, for one file of which the roots show `shown`.
    pub(super) fn beside<'v>(&'v self, shown: &'v [Shown]) -> Beside<'v> { Beside { view: self, shown } }
}

/// What the index sections beside one file must not name.
pub(super) struct Beside<'a> {
    view: &'a ViewVersions<'a>,
    shown: &'a [Shown],
}

/// The same as the sections name it, whose entries count on the line of the file: the versions of each file of the view with
/// the last version that its line and this one share, and what the roots show of the file.
pub(super) struct LineVersions<'a> {
    files: Vec<(Option<u64>, &'a HeldVersions)>,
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
        let files = view.files.iter().map(|(line, versions)| Ok((view.lines.shared(*line, source)?, versions.as_ref())));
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
