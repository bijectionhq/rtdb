//! Retained roots and sharing forks (SPEC §5.7, §5.9).
//!
//! A child pins its basis by content: its birth root names the parent root, and the child's first record, `Forked`,
//! repeats it, so the child never needs the parent's log to have kept `Fork`.
//! The parent folds each `Fork` into a pin and registers the pinned root with the domain's collector, until a
//! `ForkReleased` drops it once the child has a registered root of its own or has been disposed.
//! A child's head is adopted on Logkeeper's `RootBasis::Fork { parent, cap }` (IDEAL §0.2), where `parent` is the
//! checkpoint of the parent root object the child inherits and `cap` its `through` ([`ChildBasis`]).
//! The child's log starts a fresh chain there, seeded by `fork_chain(parent, cap)`, and reads nothing of the parent's
//! segments; the child's log positions are its fold's positions from the cap on.
//! The child inherits the newest root of its parent's that reaches its cut, read as of the cut: a parked parent's root
//! is that root itself, while an awake parent's is a flush root at or above it.

use rtdb_store::fork_upload::staging::WritingForkStaging;
use rtdb_unit_store::{publication::{UploadTag, WriterEpoch}, unit_store::{LineageStore, UnitStore}};
use std::time::Duration;
use std::sync::Arc;

use rtdb_value::coord::TimedCut as Cut;
use rtdb_fold_persisted::persisted::{BasisRequest, first_surviving_version_at_or_after, history::{ForkFrom, RestorableRange, basis_retired}, retention_version_at};
use rtdb_lineage::lineage::EdgeOwner;
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_history::fork_filter::ForkFilter;
use rtdb_value::coord::{DatabaseId, Lsn as RootLsn, Version};
use logkeeper_contract::{Checkpoint, RootBasis, root_digest};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_catalog::publish::RootPublish};
use uuid::Uuid;

use super::{Lsn, WriterCore, AppendAuthority, flush::Trigger};
use rtdb_fold_persisted::durable_roots::{CappedFork, ColdImage, ColdRoot, FilteredFork, ForkCut, ForkRoot};
use rtdb_keys::family_head::recovery::image::AppliedClosure;
use rtdb_fold_persisted::durable_roots::retained::{RegisteredForkBirth, RegisteredRetainedRoot};

mod boundary;
mod census;
mod import;

/// Which rows of a head a projected image holds.
enum Selection<'a> {
    /// A filtered fork's selected rows, whose census the child is born with.
    Filter(&'a ForkFilter, &'a mut census::MaterializedCensus),
    /// Every row: a regional replacement's imported image, or a writerless boundary root of the database itself, whose
    /// census its fold already carries.
    Whole,
}

/// Where a projected birth image's files are read from and written to: `buffers` reads the head's files, and the
/// files are sealed in `units` under the birth's upload `tag`.
struct Projection<'a> {
    buffers: &'a Arc<rtdb_unit_store::cache::BufferPool>,
    memory: &'a Arc<rtdb_budget::memory::MemoryBudget>,
    units: &'a LineageStore,
    tag: &'a UploadTag,
}

impl Projection<'_> {
    /// The empty catalog a birth image starts from and the catalog holding every selected row of `head` at `cut` in
    /// files of its own at `birth_version`, under `head`'s catalog id and fold, before its fold metadata is checkpointed.
    async fn files(
        &self, head: &rtdb_fold_persisted::head::HeadState, mut selection: Selection<'_>, birth_version: Version, cut: Cut,
    ) -> Result<(rtdb_fold_persisted::catalog::BoundedCatalog, rtdb_fold_persisted::catalog::BoundedCatalog)> {
        use rtdb_catalog::CatalogEvent;

        let empty = head.catalog().empty_projection(self.units.store()).await?;
        let mut catalog = empty.with_fold(head.catalog().fold().clone()).step(birth_version, &CatalogEvent::Advance)
            .map_err(|error| Anomaly::from_code(crate::errors::FORK_CATALOG, format!("The fork catalog could not start at its cut: {error:?}")))?;
        let memory = self.memory;
        let filter = match &selection {
            Selection::Filter(filter, _) => Some(*filter),
            Selection::Whole => None,
        };
        // The typed definitions the birth carries, whose indexes' sections each birth file carries (wave 46 I1).
        let registry = rtdb_tx::typed::cells::definitions();
        let definitions = if head.catalog().tables().any(|table| *table == registry) {
            rtdb_tx::typed::derive::registry_live_definitions(&self.rows(head, &registry, filter, cut).await?)?
        } else {
            std::collections::BTreeMap::new()
        };
        for table in head.catalog().tables() {
            // A fork's receipts are its parent's; a replacement continues its source's, so it keeps them.
            if *table == rtdb_fold_core::temporal::time_map::receipts_table() && filter.is_some() {
                continue;
            }
            let rows = self.rows(head, table, filter, cut).await?;
            if rows.row_count() == 0 { continue; }
            if let Selection::Filter(_, census) = &mut selection {
                census.add(&head.meta, head.snapshot().lineage_keys(), &rows, memory)?;
            }
            let (keys, output) = self.units.publication(self.tag.clone());
            let names = output.object_allocator()?;
            let mut file = crate::flush_cut::write_l0(&rows, Vec::new(), birth_version, &output, memory, head.snapshot().stats_seed(), names.reserve_file()?).await?;
            if let Some(defined) = rtdb_typed::model::TableName::new(&table.schema, &table.table).and_then(|name| definitions.get(&name)) {
                let generation = head.meta.table(table).map_or(0, |definition| definition.generation);
                let sections = rtdb_tx::typed::derive::derive_fork_rows(defined, generation, cut.system_time, &rows)?;
                let sections = sections.into_iter().map(|(key, entries)| (key, rtdb_index::section::Section::new(entries))).collect::<Vec<_>>();
                file.sections = crate::flush_cut::write_sections(sections, &output, &names).await?;
            }
            keys.publish().await?;
            catalog = catalog.with_fork_file(table, file, rows.row_count())?;
        }
        Ok((empty, catalog))
    }

    /// One table's rows at `cut`: those `filter` selects, or every row.
    async fn rows(
        &self, head: &rtdb_fold_persisted::head::HeadState, table: &rtdb_value::id::TableRef, filter: Option<&ForkFilter>, cut: Cut,
    ) -> Result<rtdb_fold_persisted::live::LiveTable> {
        use rtdb_fold_persisted::persisted::{filtered_fork_rows, whole_rows_at_cut};

        let (position, time) = (cut.basis.position(), cut.system_time);
        match filter {
            Some(filter) => filtered_fork_rows(head, self.buffers, self.memory, table, filter, position, time).await,
            None => whole_rows_at_cut(head, self.buffers, self.memory, table, position, time).await,
        }
    }
}

/// What a fork child is born on: the point it inherits, and `parent`, the checkpoint of the parent root object holding
/// that point's publication, which the child's `RootBasis::Fork` names, capped at its `through`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildBasis {
    child: Uuid,
    owner: EdgeOwner,
    pub point: PinnedRoot,
    pub parent: Checkpoint,
    exact: Option<ExactFork>,
    pub birth_time: Timestamp,
    pub witnessed_floor: Option<Timestamp>,
    /// The family erases the inherited root still owes, which the child is born owing.
    owed: Vec<AppliedClosure>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ExactFork {
    version: Version,
    time: Timestamp,
    valid_time: Option<Timestamp>,
}

/// A fork's cut over a registered parent root its edge now holds.
struct PinnedFork {
    owner: EdgeOwner,
    parent: Checkpoint,
    owed: Vec<AppliedClosure>,
    selection: ForkSelection,
}

struct ForkSelection {
    witnessed_floor: Option<Timestamp>,
    cap: Option<Timestamp>,
    exact: Option<(Version, Timestamp)>,
    window: Duration,
}

impl ChildBasis {
    pub fn with_birth_time(mut self, birth_time: Timestamp) -> Self {
        self.birth_time = birth_time;
        self
    }

    pub fn with_witnessed_floor(mut self, floor: Timestamp) -> Self {
        self.witnessed_floor = Some(self.witnessed_floor.map_or(floor, |existing| existing.max(floor)));
        self
    }

    pub(super) fn exact(&self) -> Option<(Version, Timestamp)> {
        self.exact.map(|cut| (cut.version, cut.time))
    }

    /// The basis the child's head is adopted on.
    pub fn basis(&self) -> RootBasis {
        RootBasis::Fork { parent: Box::new(self.parent.clone()), cap: self.parent.through }
    }

    async fn registered(&self, store: &UnitStore, child: Uuid) -> Result<RegisteredRetainedRoot> {
        let parent = Uuid::from_u128(self.parent.db.db.0);
        if child != self.child { return Err(basis_retired()); }
        RegisteredRetainedRoot::require_fork_pin(store, parent, child, self.owner, Lsn(self.point.at), self.point.root)
            .await?.at_checkpoint(&self.parent)
    }

    pub(super) fn cut(&self) -> ForkCut {
        match self.exact {
            Some(ExactFork { version, time, valid_time }) => ForkCut::Exact {
                position: version.0,
                time,
                cap: self.point.cap,
                valid_time,
            },
            None => ForkCut::Head,
        }
    }

    fn child_root(&self, cut: ForkCut, window: Duration) -> Result<ColdImage> {
        ColdImage::of(&ColdRoot::Fork(self.fork(cut, window)), self.basis())
    }

    fn fork(&self, cut: ForkCut, window: Duration) -> ForkRoot {
        let parent = Uuid::from_u128(self.parent.db.db.0);
        let point = &self.point;
        ForkRoot {
            parent, at: point.at, root: point.root, cut, depth: point.depth, window, birth_time: self.birth_time,
            filtered: None, shared: None, owed: self.owed.clone(), custody_edep: None, witnessed_floor: self.witnessed_floor,
        }
    }
}

pub struct Forks<'a> {
    pub(super) database: &'a mut WriterCore,
}

impl WriterCore {
    pub fn forks(&mut self) -> Forks<'_> {
        Forks { database: self }
    }

    /// The fold of the registered image that the next child seat will open.
    pub async fn folded_fork_birth(&self, birth: &RegisteredForkBirth) -> Result<Arc<rtdb_fold_persisted::history::DbHead>> {
        let opened = rtdb_tx::replay::Committed::from_cold(
            self.options.database, &self.catalogs, self.options.adapter_receipt_retention, &ColdRoot::Fork(birth.fork().clone()),
        ).await?;
        Ok(Arc::clone(&opened.transactions.head().meta))
    }
}

pub struct ForkHistory<'a> {
    pub(super) database: &'a WriterCore,
}

impl WriterCore {
    pub fn fork_history(&self) -> ForkHistory<'_> {
        ForkHistory { database: self }
    }
}

impl Forks<'_> {
    fn birth_uploads(&self, child: Uuid, staging: Option<&WritingForkStaging>) -> (LineageStore, UploadTag) {
        let parent_units = &self.database.options.units;
        let (units, tag_store) = match staging {
            Some(staging) => (
                parent_units.with_fork_staging(staging.clone()),
                Arc::new(parent_units.units().with_fork_staging(staging.clone())),
            ),
            None => (parent_units.clone(), Arc::clone(&self.database.store)),
        };
        // Epoch zero keeps uploads covered until the child registers a writer root or is disposed.
        // The aligned birth version can exceed the selected parent cut.
        // Leave projection unknown until a reviewed root accounts for the bytes.
        (units, UploadTag::writer(tag_store, child, WriterEpoch::GENESIS))
    }

    /// Writes a fork's selected rows and catalog before its birth root can point at them.
    pub async fn filtered_birth(
        &mut self, child: Uuid, origin: &ChildBasis, window: Duration, filter: &ForkFilter, cut: Cut,
        staging: Option<&WritingForkStaging>,
    ) -> Result<ColdImage> {
        use rtdb_fold_persisted::catalog::roots::open_fork;

        filter.check()?;
        let registered = origin.registered(self.database.store.as_ref(), child).await?;
        let window = rtdb_fold_persisted::durable_roots::birth_window(window)?;
        let fork = origin.fork(origin.cut(), window);
        let (parent_root, _) = registered.image(self.database.store.as_ref()).await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        let (head, resolved) = open_fork(child, registered, fork.as_of(), origin.exact(), fork.valid_time(), fork.birth_time, &self.database.catalogs).await?;
        check_filtered_cut(fork.parent, head.meta.inherited_birth_version(), resolved)?;
        if cut != resolved {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FORK_POSITION, "The filter must match the recorded parent cut"));
        }
        // Custody is permanent. Reject an already closed or foreign attempt
        // before acquiring it. Uploads still check for a later closure.
        if let Some(attempt) = staging {
            attempt.ensure_open_for(child).await?;
        } else if self.database.options.reclaim.erase_retirement_windows().is_some() {
            return Err(rtdb_store::fork_upload::staging::staging_pending());
        }
        rtdb_lineage::lineage::acquire_filtered_copy(
            self.database.store.as_ref(), fork.parent, child, resolved.basis.position(),
        ).await?;
        self.filtered_root(child, fork, &origin.parent, parent_root, head, filter, resolved, staging).await
    }

    /// The filtered child's root over `head`, the parent's state at the cut: every selected row of `filter` at `cut` written into
    /// the child's own files, before its birth root can point at them.
    #[allow(clippy::too_many_arguments)]
    async fn filtered_root(
        &mut self, child: Uuid, mut fork: ForkRoot, parent: &Checkpoint, parent_root: ColdImage, head: rtdb_fold_persisted::head::HeadState,
        filter: &ForkFilter, cut: Cut, staging: Option<&WritingForkStaging>,
    ) -> Result<ColdImage> {
        use rtdb_fold_persisted::catalog::roots::write_root;

        // The freshly materialized files belong to the child's aligned birth line.
        let birth_version = Version(fork.at);
        let (units, tag) = self.birth_uploads(child, staging);
        let last_cap = head.meta.fork_caps().iter().map(|cap| cap.at).max().unwrap_or(0);
        let mut attempts = 0..super::flush::DROP_ATTEMPTS;
        let root = loop {
            if attempts.next().is_none() {
                return Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN,
                    "Erase ledger entries kept landing while the filtered fork was written; the fork runs again later"));
            }
            let masked_under = self.database.erasure_reader.mark();
            let head = self.database.erasure().masked(&head);
            let memory = &self.database.catalogs.memory;
            let meta = head.meta.materialized_through(last_cap.max(birth_version.0)).truncate_census_registers(cut.basis.position());
            let mut birth_census = census::MaterializedCensus::new(&meta, cut);
            let projection = Projection { buffers: &self.database.buffers, memory, units: &units, tag: &tag };
            let (empty, catalog) = projection.files(&head, Selection::Filter(filter, &mut birth_census), birth_version, cut).await?;
            let (census, birth_census) = birth_census.finish(fork.birth_time)?;
            let meta = meta.with_census_fold(census).with_filtered_birth_census(birth_census);
            let closed = head.snapshot().lineage_erasures().closed_units()
                .map(rtdb_value::unit_digest::UnitDigest).collect();
            let mut series = meta.instant_series().rewrite_excluding(&closed)?;
            series.series.retain(|key, _| filter.admits(&key.table, &key.place, &key.series_id));
            series.events.retain(|_, edits| {
                edits.retain(|(_, edit)| filter.admits(&edit.table.table_ref(), &edit.place, &edit.series_id));
                !edits.is_empty()
            });
            let meta = meta.with_instant_series(series);
            let meta = match fork.witnessed_floor {
                Some(floor) => meta.witnessed(floor),
                None => meta,
            };
            let catalog = self.database.catalogs().checkpoint(&catalog, &meta)?;
            let (keys, output) = units.publication(tag.clone());
            let (root, _) = write_root(&catalog, &empty, rtdb_value::coord::Lsn(fork.at), &output).await?;
            keys.publish().await?;
            // An overtaken attempt leaves birth claims for collection even after staging closes.
            if self.database.erasure_work().masking_current(&masked_under).await? { break root; }
        };
        let at = rtdb_log::segment_log::next(Lsn(fork.at))?;
        let (filter_digest, sealed_filter) = self.database.options.record_keys
            .stage_fork_filter(child, fork.parent, at, filter).await?;
        fork.filtered = Some(FilteredFork {
            owner: child, digest: root.digest, position: cut.basis.position(), time: cut.system_time,
            filter_digest, sealed_filter, parent_root: parent_root.root,
        });
        fork.depth = 0;
        if let Some(image) = fork.checkpoint_image(parent)? {
            self.database.options.parent_roots.remember_object(parent.db.clone(), &image);
        }
        ColdImage::of(&ColdRoot::Fork(fork), RootBasis::Fork { parent: Box::new(parent.clone()), cap: parent.through })
    }

    /// Builds an O(1) zero-copy shared birth image for any head, historical `ForkCut::Exact`, or bitemporal fork:
    /// records the exact `(position, system_time, valid_time)` cut in `ForkRoot` without scanning parent data pages
    /// or running `rebuild_census` synchronously (census boundary is anchored lazily on open).
    pub async fn shared_birth(
        &mut self, child: Uuid, origin: &ChildBasis, window: Duration,
        _staging: Option<&WritingForkStaging>,
    ) -> Result<ColdImage> {
        let _registered = origin.registered(self.database.store.as_ref(), child).await?;
        let window = rtdb_fold_persisted::durable_roots::birth_window(window)?;
        let fork = origin.fork(origin.cut(), window);
        ColdImage::of(&ColdRoot::Fork(fork), origin.basis())
    }

    /// The newest published root at or before `at` (the head, flushed, when `None`) that is still retained, and its
    /// top-page digest. Nothing holds it: a fork holds the root it reads through its edge.
    pub async fn retained_root(&mut self, at: Option<u64>) -> Result<(u64, [u8; 32])> {
        Box::pin(async move {
            let (registered, _) = self.local_retained_root(at.map(rtdb_value::coord::Lsn)).await?;
            let (at, root) = registered.identity();
            Ok((at.0, root))
        }).await
    }

    pub(super) async fn local_retained_root(&mut self, at: Option<rtdb_value::coord::Lsn>) -> Result<(RegisteredRetainedRoot, RootPublish)> {
        self.database.refresh().await?;
        let writer_epoch = self.database.authority()?;
        if at.is_none() {
            while self.database.flush_writer().flush_as(writer_epoch, Trigger::Park).await?.is_some() {}
            if !self.database.state().transactions.head().live().last_writes().is_empty() {
                return Err(Anomaly::from_code(crate::errors::RETAINED_ROOT, "Rows remain unflushed at the head"));
            }
            // A definition or control record since the newest root is in no root until one is cut through it.
            self.database.flush_writer().publish_catalog(writer_epoch).await?;
        }
        let state = self.database.state();
        let (through, root) = state.root_history.newest_covered(at.map(|lsn| lsn.0)).ok_or_else(basis_retired)?;
        let registered = self.registered_root(RootLsn(through), root).await?;
        let publish = match state.newest_root().map(|entry| &entry.root_publish) {
            Some(publish) if (publish.through.0, publish.root) == (through, root) => publish.clone(),
            _ => registered.image(self.database.store.as_ref()).await?.1.root_publish,
        };
        Ok((registered, publish))
    }

    /// An exact history selection needs a registered root through the observed frontier.
    /// Untimed records can advance it while leaving the catalog image equal to its newest root.
    pub(super) async fn local_retained_root_covering(&mut self, frontier: Version) -> Result<(RegisteredRetainedRoot, RootPublish)> {
        let (registered, publish) = self.local_retained_root(None).await?;
        if publish.covers_version(frontier) {
            return Ok((registered, publish));
        }

        let writer_epoch = self.database.authority()?;
        let mut flush = self.database.flush_writer();
        let at = flush.publish_current_root(writer_epoch).await?;
        self.database.flush_writer().drop_covered_segments(writer_epoch).await?;
        let state = self.database.state();
        let publish = state.newest_root().filter(|record| record.at == at)
            .map(|record| record.root_publish.clone())
            .filter(|publish| publish.covers_version(frontier) && state.root_history.covers((publish.through.0, publish.root)))
            .ok_or_else(|| Anomaly::from_code(crate::errors::FORK_ROOT_BEHIND, "The registered root does not cover the observed frontier"))?;
        let registered = self.registered_root(publish.through, publish.root).await?;
        Ok((registered, publish))
    }

    async fn registered_root(&self, through: rtdb_value::coord::Lsn, root: [u8; 32]) -> Result<RegisteredRetainedRoot> {
        RegisteredRetainedRoot::require_published(self.database.store.as_ref(), self.database.options.database, Lsn(through.0), root).await
    }

    /// Where a fork or restore at system time `time` starts: the newest root, flushed and published through the head
    /// and held as [`Forks::retained_root`] holds it, read as of `time` when `time` is below the root's head.
    /// A restore reads it to find the root it goes back over. Refuses `rtdb/history-window` below
    /// [`ForkHistory::restorable_range`].
    pub async fn fork_point(&mut self, time: Timestamp) -> Result<PinnedRoot> {
        Box::pin(async move {
            let (registered, cap) = self.local_fork_point(time).await?;
            let (at, root) = registered.identity();
            let meta = &self.database.state().transactions.head().meta;
            Ok(PinnedRoot { at: at.0, root, cap, depth: meta.fork_depth().saturating_add(1), window: meta.readable_window() })
        }).await
    }

    pub(super) async fn local_fork_point(&mut self, time: Timestamp) -> Result<(RegisteredRetainedRoot, Option<Timestamp>)> {
        self.database.refresh().await?;
        let state = self.database.state();
        let frontier = state.stream.version(state.head)?;
        let (root, _) = self.local_retained_root_covering(frontier).await?;
        let ForkSelection { cap, .. } = self.fork_cut(root.clone(), ForkFrom::AsOf(time), Some(frontier)).await?;
        Ok((root, cap))
    }

    /// Once no current file is a fork ancestor's under a cap any more, and none is read masked (SHARD-v2 R60 P1 §5: a child
    /// that composed its parent's owners reads their files at its share's cells until materialization rewrote them), appends
    /// `ForkMaterialized` for the highest such cap: the child has rewritten what its caps named, and its reads have nothing
    /// left to skip. Answers whether any capped or masked file remains.
    pub async fn settle_fork_caps(&mut self) -> Result<bool> {
        Box::pin(async move {
            let writer_epoch = self.database.settled_prefix()?.authority;
            let head = self.database.state().transactions.head();
            let meta = &head.meta;
            let edge = meta.fork_edge();
            let at = meta.fork_caps().iter().map(|cap| cap.at)
                .chain(edge.map(|edge| edge.through.0)).max();
            let Some(at) = at else { return Ok(false) };
            if rtdb_maintenance::masked_files_remain(head.catalog())
                || rtdb_maintenance::capped_files_remain(head.catalog(), self.database.catalogs().head_codec(), at).await?
                || edge.is_some() && rtdb_maintenance::inherited_files_remain(head.catalog()).await?
            {
                return Ok(true);
            }
            let section = rtdb_value::schema::Framed::encode(&rtdb_history::lineage::ForkMaterialized {
                at: rtdb_value::coord::Version(at),
            })?;
            self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
            Ok(false)
        }).await
    }

    /// Pins the root at `at` for `child` and appends `Fork`; a repeat for the same child returns its first pin.
    pub async fn fork(&mut self, child: DatabaseId, at: u64) -> Result<(u64, [u8; 32])> {
        Box::pin(async move {
            self.database.refresh().await?;
            let writer_epoch = self.database.authority()?;
            let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref());
            if records.disposal_admitted(child.uuid()).await? {
                return Err(Anomaly::from_code(crate::errors::FORK_CHILD_DISPOSED, "The fork child has been disposed"));
            }
            if let Some(pin) = self.database.state().transactions.head().meta.fork_pin(&child.0) {
                if pin.at != RootLsn(at) {
                    return Err(fork_conflict());
                }
                let (at, root) = self.registered_root(pin.at, pin.root).await?.identity();
                return Ok((at.0, root));
            }
            let (through, root) = match self.database.state().root_history.newest_covered(Some(at)) {
                Some((through, root)) if through == at => (through, root),
                _ => return Err(basis_retired()),
            };
            let registered = self.registered_root(rtdb_value::coord::Lsn(through), root).await?;
            let (selected, image) = registered.image(self.database.store.as_ref()).await?;
            let registered = registered.at_checkpoint(selected.basis.checkpoint().ok_or_else(unrooted)?)?;
            rtdb_lineage::lineage::require_fork_cut(
                self.database.store.as_ref(), registered.database(), image.root_publish.frontier.0,
            ).await?;
            let (root_lsn, digest) = registered.identity();
            let pinned = rtdb_history::lineage::ForkPinned::new(child, root_lsn, digest);
            let section = rtdb_value::schema::Framed::encode(&pinned)?;
            let meta = &self.database.state().transactions.head().meta;
            meta.fold_control(&section, meta.head().basis.position())?;
            rtdb_lineage::lineage::open_edge(
                self.database.store.as_ref(), registered.database(), child.uuid(), self.database.options.wall.now().as_micros(), Some((through, root)),
            ).await?;
            // An old register read cannot turn a provisional edge into a
            // published source after collection has removed that catalog.
            let (owner, _) = registered.pin_fork(self.database.store.as_ref(), child.uuid(), self.database.options.wall.now().as_micros()).await?;
            if owner != EdgeOwner::LogPin { return Err(basis_retired()); }
            self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
            self.database.flush_read().register_roots(writer_epoch, None).await?;
            Ok((through, root))
        }).await
    }

    /// Closes each log-pinned edge whose child this log never pinned. Its writer stopped between opening the edge and
    /// appending `ForkPinned`, so no later record would release it, and it would keep the parent's root for ever. A child
    /// that was born keeps its edge.
    pub(super) async fn settle_unrecorded_forks(&self) -> Result<()> {
        let (store, database) = (self.database.store.as_ref(), self.database.options.database);
        let edges = rtdb_lineage::lineage::edges(store, database).await?;
        for (child, edge) in &edges {
            if edge.owner != EdgeOwner::LogPin { continue; }
            let Ok(child) = Uuid::parse_str(child) else { continue };
            if self.database.state().transactions.head().meta.fork_pin(child.as_bytes()).is_some()
                || rtdb_lineage::lineage::exists(store, child).await?
                || rtdb_lineage::lineage_secrets::has_birth(store, child).await?
            {
                continue;
            }
            rtdb_lineage::lineage::close_edge(store, database, child).await?;
        }
        Ok(())
    }

    /// Appends `ForkReleased` for every pinned child that has a registered root of its own or has been disposed: the
    /// child's own roots then reach what it inherited, or nothing needs it, so the pin need not keep the parent root.
    /// Once the registry no longer pins them, the tombstone of each released child that has left the lineage goes.
    pub(super) async fn release_forks(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let children: Vec<Uuid> = self.database.state().transactions.head().meta.fork_pins().map(|(child, _)| Uuid::from_bytes(child)).collect();
        let mut released = Vec::new();
        for child in children {
            let store = self.database.store.as_ref();
            let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(store);
            if records.disposal_admitted(child).await? || records.has_published_root(child).await? {
                rtdb_lineage::lineage::close_edge(store, self.database.options.database, child).await?;
                let section = rtdb_value::schema::Framed::encode(&rtdb_history::lineage::ForkReleased {
                    child: child.into(),
                })?;
                self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
                released.push(child);
            }
        }
        if !released.is_empty() {
            self.database.flush_read().register_roots(writer_epoch, None).await?;
            let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref());
            for child in released {
                records.forget_left_child(self.database.options.database, child).await?;
            }
            self.database.flush_read().collect_or_warn().await;
        }
        Ok(())
    }
}

impl<'a> ForkHistory<'a> {
    /// The system times a fork or restore of this database may be taken at, through its head, from its
    /// history floor: a fork earlier than it would claim history its files no longer hold.
    /// Reads the folded head and its batch times, with no flush and no hold.
    pub async fn restorable_range(&self) -> Result<RestorableRange> {
        let head = self.database.state().transactions.head().clone();
        Ok(rtdb_fold_persisted::persisted::history::restorable_range(&head, head.catalog().fold().read_floor()))
    }

    /// The floor a keeper witness permits a parked collector to publish.
    pub async fn retention_floor(&self, witnessed: Option<Timestamp>) -> Result<RestorableFloor> {
        let head = self.database.state().transactions.head();
        self.project_floor(head.cut().system_time, head.meta.readable_window(), witnessed).await
    }

    pub(super) async fn project_floor(
        &self, through: Timestamp, window: Duration, witnessed: Option<Timestamp>,
    ) -> Result<RestorableFloor> {
        let after = self.database.reaction_history_after().await?;
        let snapshot = self.retention_snapshot();
        let lane = snapshot.lane(after).await?;
        snapshot.project(through, window, witnessed, lane).await
    }

    pub(super) fn retention_snapshot(&self) -> RetentionSnapshot {
        let state = self.database.state();
        RetentionSnapshot {
            head: state.transactions.head().clone(),
            buffers: Arc::clone(&self.database.buffers),
            stream: state.stream,
            end: state.head,
        }
    }
}

/// One applied prefix and its logical-to-physical mapping for every history search.
pub(super) struct RetentionSnapshot {
    head: rtdb_fold_persisted::head::HeadState,
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    stream: rtdb_history::frame_header::FrameCoordinates,
    end: Lsn,
}

impl RetentionSnapshot {
    pub(super) fn head(&self) -> &rtdb_fold_persisted::head::HeadState { &self.head }

    /// Later batches extend the same time index. Holds and restore links can
    /// change the selected version even when the frozen catalog is unchanged.
    pub(super) fn still_applies(&self, database: &WriterCore) -> bool {
        let state = database.state();
        let current = &state.transactions.head().meta;
        let prior = &self.head.meta;
        state.stream == self.stream && state.head >= self.end
            && current.placed() == prior.placed()
            && current.inherited_birth_version() == prior.inherited_birth_version()
            && current.restore_links().eq(prior.restore_links())
            && current.readable_window() == prior.readable_window()
            && current.raised_floor() == prior.raised_floor()
            && current.live_pins(None).eq(prior.live_pins(None))
            && current.live_scoped_hold_floor(None) == prior.live_scoped_hold_floor(None)
            && current.fork_pins().eq(prior.fork_pins())
    }

    async fn recorded_time(&self, version: Version) -> Result<Option<Timestamp>> {
        rtdb_fold_persisted::persisted::surviving_data_time(&self.head, &self.buffers, version).await
    }

    pub(super) async fn lane(&self, after: Option<Version>) -> Result<Option<(Version, Option<Timestamp>)>> {
        match after {
            Some(after) => Ok(Some((after, self.recorded_time(after).await?))),
            None => Ok(None),
        }
    }

    pub(super) async fn project(
        &self, through: Timestamp, window: Duration, witnessed: Option<Timestamp>, lane: Option<(Version, Option<Timestamp>)>,
    ) -> Result<RestorableFloor> {
        let head = &self.head;
        let lane_time = lane.map(|(_, time)| time.unwrap_or(Timestamp::MIN));
        let oldest_pin = head.meta.live_pins(witnessed).map(|(_, pin)| pin.time).chain(lane_time).min();
        let mut history = head.catalog().fold().clone();
        history.fold_publish(through, window, oldest_pin);
        let time = history.read_floor();
        let mut position = if time == Timestamp::MIN { 0 } else {
            first_surviving_version_at_or_after(head, &self.buffers, time).await?
                .unwrap_or(head.cut().basis.version()).0
        };
        if let Some((after, _)) = lane {
            position = position.min(after.0);
        }
        for (_, pin) in head.meta.live_pins(witnessed) {
            let held = match pin.after {
                Some(after) => after,
                None => retention_version_at(head, &self.buffers, pin.time).await?.0,
            };
            position = position.min(held);
        }
        if let Some(raised) = head.meta.raised_floor() {
            position = position.max(raised.position);
        }
        // The annex records a sealed frame from this database's own log. Imported history has an aligned birth
        // offset even when it has no fork edge. Neither birth carries an Exact frame from this log.
        if Version(position) <= self.stream.version(Lsn(0))?
            || head.meta.inherited_birth_version().is_some_and(|version| Version(position) <= version)
        {
            return Ok(RestorableFloor::default());
        }
        let position = head.meta.first_surviving_version(Version(position)).0;
        let head_version = self.stream.version(self.end)?;
        if Version(position) > head_version {
            return Ok(RestorableFloor::default());
        }
        let recorded = match lane {
            Some((after, time)) if after == Version(position) => time,
            _ => self.recorded_time(Version(position)).await?,
        };
        let time_micros = recorded.map(|time| time.0);
        Ok(RestorableFloor { position, time_micros })
    }
}

impl Forks<'_> {
    /// The root a fork of `child` of this awake database inherits, cut `from` (SPEC r4 §3.3 fork step 3), with its
    /// writer: the newest retained root when it reaches the cut, else the root of a flush through the head. The parent
    /// keeps writing throughout, and nothing parks it.
    /// A writer that must roll rolls in place first ([`crate::SeatLifecycle::roll`]), since Logkeeper refuses the appends of a
    /// segment `D_SEG` old; a fork from the head then cuts the parent exactly at the end of the segment the roll fenced.
    /// The edge goes into this database's lineage manifest first, pinning its newest root by name while it is pending;
    /// then the root is chosen and recorded on the edge, which alone pins it in collection until the edge closes
    /// A repeat keeps the edge and adds the root it reads.
    /// The child's basis names the checkpoint the chosen root's object carries ([`ChildBasis`]).
    /// Refuses as [`Forks::cold_fork_point`] does, and [`FORK_UNCHECKPOINTED`] when the chosen root's object is
    /// uncheckpointed.
    pub async fn fork_root(&mut self, child: Uuid, from: ForkFrom) -> Result<ChildBasis> {
        Box::pin(async move {
            let rolled = match self.database.seat_lifecycle().roll().await? {
                super::seat::Roll::InPlace(end) => Some(end),
                super::seat::Roll::NotDue | super::seat::Roll::Resumed(_) | super::seat::Roll::Fenced => None,
                super::seat::Roll::Lost => return Err(rtdb_log::no_writer()),
            };
            self.database.refresh().await?;
            self.database.authority()?;
            let valid_time = from.valid_time();
            let from = match (from, rolled) {
                (ForkFrom::Head | ForkFrom::Bitemporal { system_time: None, position: None, .. }, Some(end)) => {
                    ForkFrom::Position(self.database.state().stream.version(end)?.0)
                }
                (from, _) => from,
            };
            let depth = child_depth(&self.database.state().transactions.head().meta)?;
            let state = self.database.state();
            let frontier = state.stream.version(state.head)?;
            let reaching = state.newest_root().map(|record| &record.root_publish)
                .filter(|publish| publish.covers_version(frontier) && state.root_history.covers((publish.through.0, publish.root)));
            let registered = match reaching {
                Some(publish) => self.registered_root(publish.through, publish.root).await?,
                None => self.local_retained_root_covering(frontier).await?.0,
            };
            let (at, root) = registered.identity();
            let parent_witnessed = self.database.state().transactions.head().meta.witnessed_lo();
            let PinnedFork { owner, parent, owed, selection: ForkSelection { cap, exact, window, .. } } = self.open_pinned_fork(registered, child, from, Some(frontier)).await?;
            let witnessed = self.database.keeper_time().await?;
            let birth_time = witnessed.upper();
            let witnessed_floor = Some(parent_witnessed.map_or(witnessed.lower(), |lo| lo.max(witnessed.lower())));
            let exact = exact.map(|(version, time)| ExactFork { version, time, valid_time });
            Ok(ChildBasis { child, owner, point: PinnedRoot { at: at.0, root, cap, depth, window }, parent, exact, birth_time, witnessed_floor, owed })
        }).await
    }

    /// The checkpoint this database's root object at `through` carries, the one its flush took there, and the family
    /// erases that root still owes.
    async fn root_checkpoint(&self, registered: &RegisteredRetainedRoot) -> Result<(Checkpoint, Vec<AppliedClosure>)> {
        let (image, _) = registered.image(self.database.store.as_ref()).await?;
        let owed = image.decode()?.owed().to_vec();
        Ok((checkpoint(image)?, owed))
    }

    /// The `Cold` head a fork child `child` of this parked database is born with, cut `from`, on a scratch database with no
    /// writer, inheriting this database's newest root. The edge goes into this database's lineage manifest first,
    /// naming the root, and only then is the root read (IDEAL §7): a parked database's root reaches every cut at or
    /// below its head, so nothing is flushed.
    /// Its creator writes the result as the child's root object with [`rtdb_fold_persisted::durable_roots::put_birth_root`] before
    /// [`rtdb_log::DatabaseLog::adopt_fork`] creates the child's head.
    /// The child's `window` is checked before the edge opens.
    pub async fn fork_cold(&mut self, child: Uuid, from: ForkFrom, window: Duration) -> Result<(ColdImage, RootBasis)> {
        let window = rtdb_fold_persisted::durable_roots::birth_window(window)?;
        let basis = self.cold_fork_point(child, from).await?;
        Ok((self.shared_birth(child, &basis, window, None).await?, basis.basis()))
    }

    /// Inherits the lost database's newest authenticated checkpoint at its durable cut. It opens an edge to `child`, which
    /// the caller closes once the child has its head, and for which it armed a due item first.
    pub async fn fork_lost(
        &mut self, lost: &rtdb_log::DatabaseLog, durable: &Checkpoint, child: Uuid, birth_time: Timestamp, custody_edep: Option<u64>,
    ) -> Result<(ColdImage, RootBasis)> {
        Box::pin(async move {
            if Uuid::from_u128(durable.db.db.0) != self.database.options.database || lost.database() != self.database.options.database {
                return Err(Anomaly::from_code(crate::errors::FORK_PARENT, "A loss successor inherits another database's root"));
            }
            let image = rtdb_fold_persisted::durable_roots::object_at(self.database.store.as_ref(), self.database.options.database, durable.through, rtdb_fold_persisted::durable_roots::RootNamed::Checkpoint(&durable.reference())).await?;
            if root_digest(&image.root) != durable.root || image.chain() != durable.chain || image.last_masking != durable.last_masking {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The lost database's root object is not the root its checkpoint names"));
            }
            let ColdRoot::Root(root) = image.decode()? else { return Err(unrooted()) };
            let registered = RegisteredRetainedRoot::require_published(
                self.database.store.as_ref(), self.database.options.database, durable.through, root.root_publish.root,
            ).await?;
            let (point, PinnedFork { owner, owed, .. }) = self.fork_over(registered, &image, child, ForkFrom::Head).await?;
            let witnessed = rtdb_log::KeeperTime::new(lost).witness().await?;
            let basis = ChildBasis {
                child, owner, point, parent: durable.clone(), exact: None, birth_time, witnessed_floor: Some(witnessed.lower()), owed,
            };
            basis.registered(self.database.store.as_ref(), child).await?;
            // The successor continues the lost database's history, so it keeps its window.
            let cold = basis.child_root(ForkCut::DeclaredLoss { lost: self.database.options.database, inherited: None }, point.window)?.with_birth_custody_edep(custody_edep)?;
            rtdb_fold_persisted::durable_roots::put_birth_root(
                self.database.store.as_ref(), child, &cold, Some(witnessed),
            ).await?;
            Ok((cold, basis.basis()))
        }).await
    }

    /// [`Forks::fork_cold`] up to the child's root: the edge and the point over this parked database's newest
    /// root, whose window the creator can use to choose the child's window before calling [`Forks::shared_birth`].
    /// Refuses `rtdb/fork-unrooted` for a database with no root of its own, [`FORK_UNCHECKPOINTED`] when that root is a
    /// uncheckpointed, and `rtdb/history-window` for a cut below its [`ForkHistory::restorable_range`].
    pub async fn cold_fork_point(&mut self, child: Uuid, from: ForkFrom) -> Result<ChildBasis> {
        Box::pin(async move {
            let registered = RegisteredRetainedRoot::newest_published(self.database.store.as_ref(), self.database.options.database)
                .await?.ok_or_else(unrooted)?;
            let (image, _) = registered.image(self.database.store.as_ref()).await?;
            let parent = checkpoint(image.clone())?;
            let valid_time = from.valid_time();
            let (point, PinnedFork { owner, owed, selection, .. }) = self.fork_over(registered, &image, child, from).await?;
            let birth_time = Timestamp(self.database.options.wall.now().as_micros());
            let ForkSelection { witnessed_floor, exact, .. } = selection;
            let exact = exact.map(|(version, time)| ExactFork { version, time, valid_time });
            Ok(ChildBasis { child, owner, point, parent, exact, birth_time, witnessed_floor, owed })
        }).await
    }

    /// The edge to `child` naming the registered root, then the root installed and the point cut `from` over it: over home's
    /// root, or, where the root places owners other than home, on the line over every root it lists.
    async fn fork_over(
        &mut self, registered: RegisteredRetainedRoot, image: &ColdImage, child: Uuid, from: ForkFrom,
    ) -> Result<(PinnedRoot, PinnedFork)> {
        let registered = registered.at_checkpoint(image.basis.checkpoint().ok_or_else(unrooted)?)?;
        let root = registered.bind(image)?;
        let depth = root.depth.checked_add(1)
            .ok_or_else(rtdb_fold_persisted::history::fork_depth_overflow)?;
        let point = (root.root_publish.through.0, root.root_publish.root);
        let pinned = self.open_pinned_fork(registered, child, from, None).await?;
        let ForkSelection { cap, window, .. } = pinned.selection;
        Ok((PinnedRoot { at: point.0, root: point.1, cap, depth, window }, pinned))
    }

    async fn open_pinned_fork(
        &mut self, registered: RegisteredRetainedRoot, child: Uuid, from: ForkFrom, ceiling: Option<Version>,
    ) -> Result<PinnedFork> {
        let (owner, registered) = registered.pin_fork(self.database.store.as_ref(), child, self.database.options.wall.now().as_micros()).await?;
        // Once the edge is recorded, disposal will see it before removing a reachable page.
        // A disposal that already passed its last reachability check has written the tombstone.
        let store = self.database.store.as_ref();
        let parent = registered.database();
        // A failed selection owns no exclusive close right. Only the armed
        // attempt, keeper expiry or settlement may release this shared pin.
        if rtdb_reclaim_ledger::collection::CollectionRecords::new(store).is_disposed(parent).await?
            || !rtdb_lineage::lineage_secrets::has_birth(store, parent).await?
        {
            return Err(Anomaly::gone("The fork parent has been disposed"));
        }
        let (parent, owed) = self.root_checkpoint(&registered).await?;
        let selection = self.fork_cut(registered.at_checkpoint(&parent)?, from, ceiling).await?;
        Ok(PinnedFork { owner, parent, owed, selection })
    }

    /// Resolve a past position to an exact cut even when it shares its timestamp with the head.
    async fn fork_cut(
        &self, registered: RegisteredRetainedRoot, from: ForkFrom, ceiling: Option<Version>,
    ) -> Result<ForkSelection> {
        let (request, asserted_time) = match from {
            ForkFrom::Head | ForkFrom::Bitemporal { system_time: None, position: None, .. } => (BasisRequest::Head, None),
            ForkFrom::AsOf(time) | ForkFrom::Bitemporal { system_time: Some(time), position: None, .. } => (BasisRequest::AsOf(time), None),
            ForkFrom::Position(position) => (BasisRequest::Exact(Version(position)), None),
            ForkFrom::Exact { position, time } => (BasisRequest::Exact(Version(position)), Some(time)),
            ForkFrom::Bitemporal { position: Some(position), system_time, .. } => (BasisRequest::Exact(Version(position)), system_time),
        };
        let database = registered.database();
        let (head, publication, opened) = rtdb_fold_persisted::catalog::roots::open_fork_basis(
            registered, request, ceiling, &self.database.catalogs,
        ).await?;
        let version = opened.cut().version();
        let time = opened.recorded_time().unwrap_or(Timestamp::MIN);
        if asserted_time.is_some_and(|asserted| time != asserted) {
            return Err(Anomaly::from_code(crate::errors::FORK_PARENT, "The exact fork cut disagrees with its recorded time"));
        }
        rtdb_lineage::lineage::require_fork_cut(self.database.store.as_ref(), database, version.0).await?;
        rtdb_erase_ledger::retirement::require_lineage_basis(
            self.database.store.as_ref(), &self.database.options.domain, database, version.0,
        ).await?;
        let exact = (!matches!(from, ForkFrom::Head) || version != publication.frontier).then_some((version, time));
        Ok(ForkSelection {
            cap: opened.effective_cap(), exact, window: head.meta.readable_window(),
            witnessed_floor: head.meta.witnessed_lo(),
        })
    }
}

fn checkpoint(image: ColdImage) -> Result<Checkpoint> {
    match image.basis {
        RootBasis::Checkpoint(checkpoint) if checkpoint.root == root_digest(&image.root) => Ok(*checkpoint),
        RootBasis::Checkpoint(_) => Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "A root object's checkpoint names other root bytes")),
        _ => Err(Anomaly::from_code(crate::errors::FORK_UNCHECKED,
            "A fork requires a checkpoint for the inherited root; wake the database and fork again")),
    }
}

/// A filtered image materializes the version selected when the parent catalog opened.
fn check_filtered_cut(parent: Uuid, selected: Option<Version>, cut: Cut) -> Result<()> {
    if cut.basis.database_id() != *parent.as_bytes() || selected != Some(cut.basis.version()) {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FORK_POSITION, "The filter must materialize the parent root's selected version"));
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn a_filtered_fork_uses_its_selected_version_above_the_catalog_lsn() {
    use rtdb_value::coord::Cut as Basis;

    let parent = Uuid::from_u128(42);
    let cut = |version| Cut { basis: Basis::new(parent.into_bytes(), version), system_time: Timestamp(100) };
    assert!(check_filtered_cut(parent, Some(Version(47)), cut(47)).is_ok());
    assert!(check_filtered_cut(parent, Some(Version(47)), cut(7)).is_err());
    assert!(check_filtered_cut(parent, Some(Version(47)), cut(48)).is_err());
    assert!(check_filtered_cut(Uuid::from_u128(43), Some(Version(47)), cut(47)).is_err());
}

/// How many forks deep a child of a database whose fold is `meta` is.
fn child_depth(meta: &rtdb_fold_persisted::history::DbHead) -> Result<u32> {
    meta.fork_depth().checked_add(1)
        .ok_or_else(rtdb_fold_persisted::history::fork_depth_overflow)
}

/// What a fork or restore at a system time pins: the root published at `at`, whose top-page digest is `root`, read as of
/// `cap` when the time is below the root's head. `depth` is the child's: the parent's plus one. `window` is the
/// parent's history window in effect, from which the child's creator resolves the child's.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PinnedRoot {
    pub at: u64,
    pub root: [u8; 32],
    pub cap: Option<Timestamp>,
    pub depth: u32,
    pub window: Duration,
}

/// The code of a fork whose inherited root carries no checkpoint. A child
/// cannot be born on it.
pub const FORK_UNCHECKPOINTED: &str = "rtdb/fork-unchecked";

fn unrooted() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_UNROOTED, "A database forks once it has a root of its own")
}

fn fork_conflict() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_CONFLICT, "The child was already forked at another position")
}

#[cfg(test)]
mod bitemporal_o1_tests {
    use super::*;
    use crate::pipeline::test_support::{CHILD, Cell, DATABASE};
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::durable_roots::put_birth_root;
    use rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW;
    use rtdb_fold_persisted::persisted::{ReadKey, history::ForkFrom};
    use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
    use rtdb_tx::valid_time::ValidTime;
    use rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, time::Interval, value::Value};
    use std::collections::BTreeSet;

    fn docs_table() -> TableRef {
        TableRef::new("public", "docs")
    }

    fn put_with_valid(key: u8, id: i64, body: &str, valid_from: i64, valid_to: i64) -> GuardedWrite {
        GuardedWrite {
            adapter: None,
            request_digest: None,
            request_memory: None,
            client_admission_tag: None,
            write_admission: None,
            anchor: Default::default(),
            key: rtdb_value::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
            require: vec![],
            window: Window::default(),
            guards: vec![],
            then: RowEffect::Put {
                table: docs_table(),
                rows: vec![Row {
                    id: EntityId::Integer(id),
                    valid: Some(ValidTime::Literal(Interval::from_micros(valid_from, valid_to).unwrap())),
                    cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8(body.into())))]),
                }],
                if_absent: false,
            }.into(),
            otherwise: Effects::default(),
            requires: vec![],
        }
    }

    async fn read_all_events(db: &WriterCore) -> Vec<(i64, Interval)> {
        let head = db.head();
        let key = ReadKey::Range { table: docs_table(), lo: Vec::new(), hi: Vec::new() };
        let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX })
            .unwrap()
            .admit(0, 0)
            .unwrap();
        let reads = rtdb_fold_persisted::persisted::prefetch(
            &head,
            &db.buffers(),
            &BTreeSet::from([key]),
            head.cut(),
            &mut admission,
        ).await.unwrap();
        let mut rows: Vec<(i64, Interval)> = reads
            .range(&docs_table(), &[], &[])
            .unwrap()
            .iter()
            .flat_map(|(_, events)| events.iter())
            .filter_map(|event| {
                let rtdb_format::event::StoredOperation::Put(fields) = &event.operation else { return None };
                let Some(Value::I64(id)) = fields.get("_id") else { return None };
                Some((*id, event.valid_time))
            })
            .collect();
        rows.sort_by_key(|(id, _)| *id);
        rows
    }

    #[tokio::test]
    async fn a_bitemporal_fork_checks_the_recorded_time_of_an_exact_position() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        cell.at(100);
        parent.apply_transaction(&put_with_valid(1, 1, "first", 50, 150)).await.unwrap();
        let cut = parent.head().cut();
        cell.at(200);
        parent.apply_transaction(&put_with_valid(2, 2, "second", 50, 150)).await.unwrap();
        let at = |time| ForkFrom::Bitemporal {
            position: Some(cut.basis.position()), system_time: Some(time), valid_time: Timestamp(75),
        };
        let later = parent.head().cut().system_time;
        assert!(later > cut.system_time);
        let error = parent.forks().fork_root(CHILD, at(later)).await.unwrap_err();
        assert_eq!(error.code, crate::errors::FORK_PARENT);
        let basis = parent.forks().fork_root(CHILD, at(cut.system_time)).await.unwrap().with_birth_time(Timestamp(900));
        let image = parent.forks().shared_birth(CHILD, &basis, DEFAULT_HISTORY_WINDOW, None).await.unwrap();
        let ColdRoot::Fork(root) = image.decode().unwrap() else { panic!("expected fork") };
        assert_eq!(root.birth_time, Timestamp(900));
        let inherited = root.cut.exact().unwrap();
        assert_eq!((inherited.position, inherited.time), (cut.basis.position(), cut.system_time));
        assert_eq!(basis.exact(), Some((cut.basis.version(), cut.system_time)));
        assert_eq!(inherited.valid_time, Some(Timestamp(75)));
    }

    #[tokio::test]
    async fn bitemporal_fork_isolates_parent_events_on_both_axes_while_child_writes_succeed_uncapped() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;

        // Commit 1 (system_time = 100):
        // - id 1: valid [50, 150) -> strictly inside valid_time cap 200
        // - id 2: valid [100, 500) -> straddles valid_time cap 200, must clip to [100, 201)
        // - id 3: valid [250, 400) -> strictly past valid_time cap 200, must be hidden
        cell.at(100);
        parent.apply_transaction(&put_with_valid(1, 1, "inside", 50, 150)).await.unwrap();
        parent.apply_transaction(&put_with_valid(2, 2, "straddling", 100, 500)).await.unwrap();
        parent.apply_transaction(&put_with_valid(3, 3, "future-valid", 250, 400)).await.unwrap();
        let cut_sys = parent.head().cut().system_time;

        // Commit 2 (system_time = 200): past system_time cap, even though valid_time [50, 150) is inside valid cap.
        cell.at(200);
        parent.apply_transaction(&put_with_valid(4, 4, "future-sys", 50, 150)).await.unwrap();

        let from = ForkFrom::Bitemporal {
            system_time: Some(cut_sys),
            position: None,
            valid_time: Timestamp(200),
        };
        let basis = parent.forks().fork_root(CHILD, from).await.unwrap();
        assert_eq!(basis.cut().exact().unwrap().valid_time, Some(Timestamp(200)));
        let forked = parent.forks().shared_birth(CHILD, &basis, DEFAULT_HISTORY_WINDOW, None).await.unwrap();
        let ColdRoot::Fork(decoded) = forked.decode().unwrap() else { panic!("expected ForkRoot") };
        assert_eq!(decoded.valid_time(), Some(Timestamp(200)));
        assert!(decoded.shared.is_none(), "bitemporal fork must be zero-copy O(1) without CappedFork projection");

        put_birth_root(cell.store.as_ref(), CHILD, &forked, None).await.unwrap();
        cell.logs.observer(CHILD).adopt_fork(forked.root, basis.basis()).await.unwrap();

        let mut child = cell.writer(CHILD, 1).await;
        assert_eq!(
            read_all_events(&child).await,
            vec![
                (1, Interval::from_micros(50, 150).unwrap()),
                (2, Interval::from_micros(100, 201).unwrap()),
            ],
            "parent events outside (valid_time=200, system_time=cut_sys) must be hidden or clipped"
        );

        // Child writes past the parent's valid_time cap succeed completely uncapped on the child's timeline!
        cell.at(300);
        child.apply_transaction(&put_with_valid(5, 5, "child-future-valid", 300, 600)).await.unwrap();
        assert_eq!(
            read_all_events(&child).await,
            vec![
                (1, Interval::from_micros(50, 150).unwrap()),
                (2, Interval::from_micros(100, 201).unwrap()),
                (5, Interval::from_micros(300, 600).unwrap()),
            ],
            "new child writes live uncapped on the child's timeline"
        );
    }

    #[tokio::test]
    async fn historical_exact_fork_completes_in_o1_without_scanning_parent_data_pages() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;

        cell.at(100);
        let first = parent.apply_transaction(&put_with_valid(1, 1, "v1", 0, 1000)).await.unwrap();
        cell.at(200);
        parent.apply_transaction(&put_with_valid(2, 2, "v2", 0, 1000)).await.unwrap();
        parent.flush_writer().flush().await.unwrap();

        let basis = parent.forks().fork_root(
            CHILD,
            ForkFrom::Position(first.basis.position()),
        ).await.unwrap();

        // Record buffer pool read counters before `shared_birth`: O(1) zero-copy must scan ZERO parent data pages.
        let before_misses = parent.buffers().budget().misses();
        let before_batches = parent.buffers().budget().record_batch_requests();
        let forked = parent.forks().shared_birth(CHILD, &basis, DEFAULT_HISTORY_WINDOW, None).await.unwrap();
        let after_misses = parent.buffers().budget().misses();
        let after_batches = parent.buffers().budget().record_batch_requests();
        assert_eq!(
            (after_misses - before_misses, after_batches - before_batches),
            (0, 0),
            "shared_birth on ForkCut::Exact must not scan any parent data pages"
        );

        let ColdRoot::Fork(decoded) = forked.decode().unwrap() else { panic!("expected ForkRoot") };
        assert!(decoded.shared.is_none(), "no O(N) CappedFork catalog rewrite");
        assert!(matches!(decoded.cut, ForkCut::Exact { position, .. } if position == first.basis.position()));

        put_birth_root(cell.store.as_ref(), CHILD, &forked, None).await.unwrap();
        cell.logs.observer(CHILD).adopt_fork(forked.root, basis.basis()).await.unwrap();
        let child = cell.reader(CHILD).await;
        assert_eq!(child.head().meta.census_fold().time(), first.system_time);
        assert_eq!(read_all_events(&child).await, vec![(1, Interval::from_micros(0, 1000).unwrap())]);
    }
}
