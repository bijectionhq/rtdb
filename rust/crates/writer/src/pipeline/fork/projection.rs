//! A root rebuilt from a whole state: a filtered fork's birth, a regional replacement's birth and a writerless boundary.
//!
//! These roots do not come from a flush. Each reads every row of a head at one cut and writes it into files of a new
//! catalog, so no flush group and no absorption stands behind its claim. The claim is checked here instead, by the
//! decision the flush asks ([`rtdb_fold_persisted::live::coverage`]), before the root can be written.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_core::temporal::time_map::batches_table;
use rtdb_fold_persisted::{
    catalog::{BoundedCatalog, roots::{Catalogs, write_root}},
    durable_roots::publication::InStore,
    head::{HeadState, Rewritten},
    history::DbHead,
    live::coverage::{Cover, Covered},
    persisted::{AccountedRows, SelectedLabels, SelectedPlaces},
};
use rtdb_history::fork_scope::ForkScopeFilter;
use rtdb_unit_store::{publication::UploadTag, unit_store::LineageStore};
use rtdb_value::{coord::{DatabaseId, Lsn, TimedCut as Cut, Version}, error::{Anomaly, Result}, object::ObjectRef, timestamp::Timestamp};
use uuid::Uuid;

use super::census;

#[path = "projection_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod projection_step;

type Definitions = BTreeMap<rtdb_typed::model::TableName, rtdb_typed::model::Defined>;

/// Which rows of a head a projected image holds.
pub(super) enum Selection<'a> {
    /// A filtered fork's selected rows, whose census the child is born with, and the labels its batches keep: those of its
    /// selected samples when the image is begun, and of its selected rows as each table is written.
    Filter(&'a ForkScopeFilter, &'a mut census::MaterializedCensus, SelectedLabels),
    /// Every row: a regional replacement's imported image, or a writerless boundary root of the database itself, whose
    /// census its fold already carries.
    Whole,
}

impl<'a> Selection<'a> {
    fn fork_filter(&self) -> Option<&'a ForkScopeFilter> {
        match self {
            Self::Filter(filter, ..) => Some(*filter),
            Self::Whole => None,
        }
    }
}

/// The image of `cut` while its tables are written: the catalog so far, what was put for each table, and the account of the rows.
struct Birth<'h> {
    version: Version,
    cut: Cut,
    catalog: BoundedCatalog,
    rewritten: Rewritten<'h>,
    stored: BTreeMap<rtdb_value::id::TableRef, InStore>,
}

/// The position and the time at which the rows of `cut` are read.
fn read_point(cut: Cut) -> (u64, Timestamp) { (cut.basis.position(), cut.system_time) }

/// The tables that a birth writes, of all `tables` of its source.
fn written_tables(head: &HeadState, mut tables: BTreeSet<rtdb_value::id::TableRef>, filtered: bool) -> BTreeSet<rtdb_value::id::TableRef> {
    let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
    tables.retain(|table| !projection_step::is_omitted(*table == receipts || head.meta.rewind_exempt(table), filtered));
    tables
}

/// Where a projected birth image's files are read from and written to: `buffers` reads the head's files, and the
/// files are sealed in `units` under the birth's upload `tag`.
pub(super) struct Projection<'a> {
    pub(super) buffers: &'a Arc<rtdb_unit_store::cache::BufferPool>,
    pub(super) memory: &'a Arc<rtdb_budget::memory::MemoryBudget>,
    pub(super) units: &'a LineageStore,
    pub(super) tag: &'a UploadTag,
}

/// Every table of a whole state, written again into files of a new catalog, with the evidence that the files hold
/// everything the state had live through the cut. [`Projection::rebuild`] alone forms one, and [`Rebuilt::write`] is the
/// one way its root is written, so a projection that missed a table or a batch time has no root. The objects its catalog
/// names are exactly those put for it here, in every table, and its head names no archived run of the state it came from.
pub(super) struct Rebuilt<'a> {
    empty: BoundedCatalog,
    catalog: BoundedCatalog,
    covered: Covered,
    units: &'a LineageStore,
    tag: &'a UploadTag,
}

impl Rebuilt<'_> {
    /// The version the root may claim.
    pub(super) fn frontier(&self) -> Version { Version(self.covered.through()) }

    /// Writes the catalog pages under `meta`, less the archive the files were rebuilt from, and returns the root they name.
    /// The root is one of `owner`, so the coverage and `meta` have to be of that database: a root of another one's
    /// coverage would claim versions that its own files do not hold.
    pub(super) async fn write(
        self, catalogs: &Catalogs, meta: &DbHead, through: Lsn, owner: Uuid,
    ) -> Result<(ObjectRef, BoundedCatalog)> {
        let owner = DatabaseId::from_uuid(owner);
        if self.covered.database() != owner || meta.head().basis.database != owner {
            return Err(Anomaly::from_code(crate::errors::ROOT_COVERS_UNFLUSHED, "The coverage of a rebuilt root belongs to another database"));
        }
        let catalog = catalogs.checkpoint(&self.catalog, &meta.rebuilt())?;
        let (keys, output) = self.units.publication(self.tag.clone());
        let written = write_root(&catalog, &self.empty, through, &output).await?;
        keys.publish().await?;
        Ok(written)
    }
}

impl<'a> Projection<'a> {
    /// Every selected row of `head` at `cut` in files of its own at `birth_version`, over an empty catalog under
    /// `head`'s catalog id and fold, before its fold metadata is checkpointed.
    ///
    /// The tables are those the catalog lists, those with a live row, and the batch times. The catalog lists a table only
    /// once a flush published a file for it, so alone it leaves out every table that was never flushed. A whole image is
    /// refused while one live row or batch time is in no file written here, and any image while a row that a file of `head`
    /// records was neither written nor left out for a reason ([`AccountedRows`]). A filtered one starts from a head with
    /// nothing live, which the flush's own decision checks, since a live row that the filter leaves out cannot be told from
    /// one that was lost. A whole image stays on `head`'s version line, so each table keeps its latest erase. A filtered
    /// birth takes no erase over: its rows were selected under every erase of the parent, and every version the child
    /// commits lies above `birth_version`.
    pub(super) async fn rebuild(
        &self, head: &HeadState, selection: Selection<'_>, birth_version: Version, cut: Cut,
    ) -> Result<Rebuilt<'a>> {
        use rtdb_catalog::CatalogEvent;

        let empty = head.with_live_registry()?.empty_projection(self.units.store()).await?;
        let catalog = empty.with_history_of(head.catalog()).step(birth_version, &CatalogEvent::Advance)
            .map_err(|error| Anomaly::from_code(crate::errors::FORK_CATALOG, format!("The fork catalog could not start at its cut: {error:?}")))?;
        let rewritten = Rewritten::new(head, cut.basis.version());
        let mut birth = Birth { version: birth_version, cut, catalog, rewritten, stored: BTreeMap::new() };
        let filter = selection.fork_filter();
        self.write_tables(head, selection, &mut birth).await?;
        self.seal(head, filter, empty, birth).await
    }

    /// Writes every table of the birth, each into files of its own.
    async fn write_tables(&self, head: &HeadState, mut selection: Selection<'_>, birth: &mut Birth<'_>) -> Result<()> {
        let (cut, filter) = (birth.cut, selection.fork_filter());
        let (position, time) = read_point(cut);
        let batches = batches_table();
        let tables: BTreeSet<_> = head.catalog().tables().chain(head.live().table_names()).chain([&batches]).cloned().collect();
        let tables = written_tables(head, tables, filter.is_some());
        // An index table follows the table it indexes, so the places of the selected rows are known when their entries are read.
        let mut places = SelectedPlaces::default();
        let definitions = self.definitions(head, &tables, filter, cut).await?;
        // The batch times come last, once every selected row has given its label.
        for table in tables.iter().filter(|table| **table != batches).chain([&batches]) {
            let rows = match &selection {
                Selection::Filter(filter, _, labels) if *table == batches => rtdb_fold_persisted::persisted::filtered_batch_times(
                    head, self.buffers, self.memory, filter, labels, position, time,
                ).await?,
                _ => self.rows(head, table, filter, &places, cut).await?,
            };
            let AccountedRows { rows, account } = rows;
            if projection_step::is_empty(rows.row_count()) {
                birth.rewritten.wrote(&rows, 0, account, self.memory)?;
                continue;
            }
            if let Selection::Filter(_, census, labels) = &mut selection {
                labels.add_rows(head.snapshot().lineage_keys(), &head.meta, &rows)?;
                places.add_rows(&rows)?;
                census.add(&head.meta, head.snapshot().lineage_keys(), &rows, self.memory)?;
            }
            self.write_table(head, table, AccountedRows { rows, account }, &definitions, birth).await?;
        }
        Ok(())
    }

    /// The typed definitions the birth carries, whose indexes' sections each birth file carries (wave 46 I1).
    async fn definitions(
        &self, head: &HeadState, tables: &BTreeSet<rtdb_value::id::TableRef>, filter: Option<&ForkScopeFilter>, cut: Cut,
    ) -> Result<Definitions> {
        let registry = rtdb_tx::typed::cells::definitions();
        if !tables.contains(&registry) {
            return Ok(Definitions::new());
        }
        let registered = self.rows(head, &registry, filter, &SelectedPlaces::default(), cut).await?;
        rtdb_tx::typed::derive::registry_live_definitions(&registered.rows)
    }

    /// Puts the file of one table that has rows, with the index sections of its definition, and adds it to the catalog.
    async fn write_table(
        &self, head: &HeadState, table: &rtdb_value::id::TableRef, written: AccountedRows, definitions: &Definitions, birth: &mut Birth<'_>,
    ) -> Result<()> {
        let AccountedRows { rows, account } = written;
        let (keys, output) = self.units.publication(self.tag.clone());
        let names = output.object_allocator()?;
        let objects = birth.stored.entry(table.clone()).or_default();
        let (mut file, _) = crate::flush_cut::write_l0(&rows, Vec::new(), birth.version, &output, self.memory, head.snapshot().stats_seed(), names.reserve_file()?, objects).await?;
        if let Some(defined) = rtdb_typed::model::TableName::new(&table.schema, &table.table).and_then(|name| definitions.get(&name)) {
            let generation = projection_step::section_generation(head.meta.table(table).map(|definition| definition.generation));
            let sections = rtdb_tx::typed::derive::derive_fork_rows(defined, generation, birth.cut.system_time, &rows)?;
            let sections = sections.into_iter().map(|(key, entries)| (key, rtdb_index::section::Section::new(entries))).collect::<Vec<_>>();
            file.sections = crate::flush_cut::write_sections(sections, &output, &names, objects).await?;
        }
        keys.publish().await?;
        let stated = file.summary.as_ref().and_then(|summary| summary.metadata.as_ref()).and_then(|trie| trie.row_count);
        birth.rewritten.wrote(&rows, projection_step::held_rows(stated), account, self.memory)?;
        birth.catalog = birth.catalog.with_fork_file(table, file, rows.row_count())?;
        Ok(())
    }

    /// The written image, once its files hold every live row and batch time of its cut and its catalog names only them.
    async fn seal(
        &self, head: &HeadState, filter: Option<&ForkScopeFilter>, empty: BoundedCatalog,
        Birth { cut, catalog, rewritten, stored, .. }: Birth<'_>,
    ) -> Result<Rebuilt<'a>> {
        let covered = match filter {
            None => rewritten.covered(),
            Some(_) => match head.coverage(cut.basis.version())?.root {
                Cover::Complete(covered) => Some(covered),
                Cover::TimesLive | Cover::RowsLive => None,
            },
        }.ok_or_else(|| Anomaly::from_code(crate::errors::ROOT_COVERS_UNFLUSHED, "A rebuilt root would leave out a live row or batch time below its cut"))?;
        let catalog = match filter {
            None => catalog.with_erases_of(head.catalog())?,
            Some(_) => catalog,
        };
        let none = InStore::default();
        for table in catalog.tables().cloned().chain(stored.keys().cloned()).collect::<BTreeSet<_>>() {
            let files = catalog.tries(&table).await?;
            if !stored.get(&table).unwrap_or(&none).are(files.files().iter().flat_map(|file| file.descriptor.object_names())) {
                return Err(Anomaly::from_code(crate::errors::ROOT_NAMES_UNSTORED, "A rebuilt catalog names other objects than were stored for it"));
            }
        }
        Ok(Rebuilt { empty, catalog, covered, units: self.units, tag: self.tag })
    }

    /// One table's rows at `cut`: those `filter` selects, where an index entry goes with the row it names, or every row.
    async fn rows(
        &self, head: &HeadState, table: &rtdb_value::id::TableRef, filter: Option<&ForkScopeFilter>, places: &SelectedPlaces, cut: Cut,
    ) -> Result<AccountedRows> {
        use rtdb_fold_persisted::persisted::{filtered_fork_rows, whole_rows_at_cut};

        let (position, time) = read_point(cut);
        match filter {
            Some(filter) => filtered_fork_rows(head, self.buffers, self.memory, table, filter, places, position, time).await,
            None => whole_rows_at_cut(head, self.buffers, self.memory, table, position, time).await,
        }
    }
}
