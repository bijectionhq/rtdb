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

use rtdb_unit_store::unit_store::UnitStore;
use std::time::Duration;
use std::sync::Arc;

use rtdb_value::coord::TimedCut as Cut;
use rtdb_fold_persisted::persisted::history::{ForkFrom, RestorableRange, basis_retired, before_history};
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_history::fork_filter::ForkFilter;
use rtdb_value::coord::{DatabaseId, Lsn as RootLsn, Version};
use logkeeper_contract::{Checkpoint, RootBasis, root_digest};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_fold_persisted::catalog::publish::RootPublish};
use uuid::Uuid;

use super::{Lsn, WriterCore, AppendAuthority, flush::Trigger};
use rtdb_fold_persisted::placed_roots::{BirthEvidence, CappedFork, ColdImage, ColdRoot, FilteredFork, ForkCut, ForkRoot};
use rtdb_fold_persisted::placed_roots::retained::{RegisteredForkBirth, RegisteredRetainedRoot};

mod census;

/// What a fork child is born on: the point it inherits, and `parent`, the checkpoint of the parent root object holding
/// that point's publication, which the child's `RootBasis::Fork` names, capped at its `through`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildBasis {
    pub point: PinnedRoot,
    pub parent: Checkpoint,
    pub exact: Option<(Version, Timestamp)>,
    pub birth_time: Timestamp,
}

impl ChildBasis {
    pub fn with_birth_time(mut self, birth_time: Timestamp) -> Self {
        self.birth_time = birth_time;
        self
    }

    /// The basis the child's head is adopted on.
    pub fn basis(&self) -> RootBasis {
        RootBasis::Fork { parent: Box::new(self.parent.clone()), cap: self.parent.through }
    }

    async fn registered(&self, store: &UnitStore) -> Result<RegisteredRetainedRoot> {
        RegisteredRetainedRoot::require(store, Uuid::from_u128(self.parent.db.db.0), Lsn(self.point.at), self.point.root).await
    }

    fn cut(&self) -> ForkCut {
        match self.exact {
            Some((version, time)) => ForkCut::Exact { position: version.0, time, cap: self.point.cap },
            None => self.point.cap.map_or(ForkCut::Head, ForkCut::AsOf),
        }
    }

    fn child_root(&self, cut: ForkCut, window: Duration) -> Result<ColdImage> {
        ColdImage::of(&ColdRoot::Fork(self.fork(cut, window)), self.basis())
    }

    fn fork(&self, cut: ForkCut, window: Duration) -> ForkRoot {
        let parent = Uuid::from_u128(self.parent.db.db.0);
        let point = &self.point;
        ForkRoot { parent, at: point.at, root: point.root, cut, depth: point.depth, window, birth_time: self.birth_time, filtered: None, shared: None, edep_cover: None }
    }
}

/// A fork child's birth a database of more than one shard composed (SHARD-v2 R60 P1 §4, u = w), which
/// [`Forks::composed_birth`] writes as the child's own root: the parent's root of roots at `at`, with top-page digest `root`, which
/// the child's basis names; the cut the child reads it at; the child's head, its catalog composed from home's image and every
/// owner's root by owned-cells masks with no shard root, its fold metadata every listing's at the cut; and every owner database of
/// the parent, which the child references before its catalog is durable (§6).
#[derive(Clone)]
pub struct ComposedChild {
    pub at: RootLsn,
    pub root: [u8; 32],
    pub cut: Cut,
    pub head: rtdb_fold_persisted::head::HeadState,
    pub owners: std::collections::BTreeSet<Uuid>,
}

/// A fork point of a database of more than one shard (SHARD-v2 R60 S1, P1 §4), which its shard runtime answers
/// ([`super::plane::Plane::fork_point`]): every owner flushed to a root at or above the cut and its last adopted `Place`, and home's
/// root of roots published listing them, at `at` with top-page digest `root`, its root object written on its checkpoint; `cut`, the
/// cut on the version line `from` resolved to; `through`, the line's time at that root, the newest time any owner's head holds,
/// which a cap below it reads under; and `home`, home's head at rest at that root. A birth from it composes every listed root by
/// owned-cells masks ([`super::plane::Plane::compose_fork`]), never reading home's root alone.
#[derive(Clone)]
pub struct ShardedPoint {
    pub at: RootLsn,
    pub root: [u8; 32],
    pub cut: Cut,
    pub through: Timestamp,
    pub home: rtdb_fold_persisted::head::HeadState,
}

impl ShardedPoint {
    /// The point pinned as a fork or a restore at `time` pins it: home's root of roots, capped at `time` where `time` is below the
    /// line's time at that root, with the child's depth and home's history window in effect.
    fn pinned(&self, time: Timestamp) -> Result<PinnedRoot> {
        let meta = &self.home.meta;
        Ok(PinnedRoot { at: self.at.0, root: self.root, cap: (time < self.through).then_some(time), depth: child_depth(meta)?, window: meta.readable_window() })
    }
}

/// Whether `head` places a cell outside home or lists another owner's root (SHARD-v2 R60 P1 §8): its root holds the rows of every
/// owner only by the roots it lists, so a fork of it composes them. A parked database merged every owner back and places none,
/// though its placement keeps the trail of its `Place`s: it forks and restores as a database of one shard, its masks admitted.
pub(super) fn places_owners(head: &rtdb_fold_persisted::head::HeadState) -> bool {
    let placement = head.meta.shard_placement();
    placement.shards().any(|shard| shard != rtdb_format::log_record::shard::ShardId::HOME && !placement.ranges_of(shard).is_empty())
        || !head.catalog().shard_roots().is_empty()
}

/// The fork cut a child born on `origin` reads: its exact cut, else its cap, else the head.
fn origin_from(origin: &ChildBasis) -> ForkFrom {
    match origin.exact {
        Some((version, time)) => ForkFrom::Exact { position: version.0, time },
        None => origin.point.cap.map_or(ForkFrom::Head, ForkFrom::AsOf),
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
    /// The proof a never-flushed declared loss is of a database of one shard (SHARD-v2 R60 H3): the log of `log`'s database past
    /// `after`, its birth position, holds no record a database of shards appends, as the shard runtime reads it
    /// ([`super::plane::Plane::require_unplaced_since`]). A database that split after its birth is the successor of a lost home of
    /// shards, composed from the checkpointed root of roots its split published, and is refused until that root is its durable
    /// point.
    pub async fn require_unplaced_since(&self, log: &rtdb_log::DatabaseLog, after: Lsn) -> Result<()> {
        let plane = self.database.plane();
        plane.require_unplaced_since(&*self.database, log, after).await
    }

    /// Writes a fork's selected rows and catalog before its birth root can point at them. A parent whose root places owners other
    /// than home selects over the composed head at the cut, every owner's rows read once through its mask (SHARD-v2 R60 P1 §4,
    /// [`Forks::filtered_composed`]), never over home's root alone.
    pub async fn filtered_birth(
        &mut self, child: Uuid, origin: &ChildBasis, window: Duration, filter: &ForkFilter, cut: Cut,
        staging: Option<&rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Result<ColdImage> {
        use rtdb_fold_persisted::catalog::roots::open_fork;

        filter.check()?;
        let registered = origin.registered(self.database.store.as_ref()).await?;
        if let Some(composed) = self.compose_basis(child, origin).await? {
            return self.filtered_composed(child, composed, Some(window), window, origin.birth_time, filter, cut, staging).await;
        }
        let window = rtdb_fold_persisted::placed_roots::birth_window(window)?;
        let fork = origin.fork(origin.cut(), window);
        let (parent_root, _) = registered.image(self.database.store.as_ref()).await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        let head = open_fork(child, registered, fork.as_of(), origin.exact, fork.birth_time, &self.database.catalogs).await?;
        check_filtered_cut(fork.parent, head.meta.inherited_birth_version(), cut)?;
        self.filtered_root(child, fork, &origin.parent, parent_root, head, filter, cut, staging).await
    }

    /// [`Forks::filtered_birth`] of `child` from `composed`, the birth a database whose root places owners other than home composed at
    /// one `u` (SHARD-v2 R60 P1 §4): the selection reads the composed head at the cut, home's image and every owner's root each
    /// through its mask, so no owner's row is lost or read twice. The edge names the root of roots the child is born on. The
    /// child's rows are written anew, so it references no owner database. Its window is `window`, or the parent's, at most
    /// `window_cap`; `birth_time` its birth time.
    #[allow(clippy::too_many_arguments)]
    pub async fn filtered_composed(
        &mut self, child: Uuid, composed: ComposedChild, window: Option<Duration>, window_cap: Duration, birth_time: Timestamp,
        filter: &ForkFilter, cut: Cut, staging: Option<&rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Result<ColdImage> {
        filter.check()?;
        let ComposedChild { at, root, cut: composed_cut, mut head, owners: _ } = composed;
        // The child's rows are written anew at its cut, so no cap of the composed birth, at the parent's root of roots' version
        // frontier (SHARD-v2 R60 P1 §4), outlives them: its line stays at its log positions, the birth address its filter is staged at.
        if let Some(capped) = head.meta.fork_caps().iter().map(|cap| cap.at).max() {
            head.meta = Arc::new(head.meta.materialized_through(capped));
        }
        let database = self.database.options.database;
        let registered = self.registered_root(RootLsn(at.0), root).await?;
        rtdb_unit_store::crypt::lineage::open_edge(self.database.store.as_ref(), database, child, self.database.options.wall.now().as_micros(), Some((at.0, root))).await?;
        rtdb_unit_store::crypt::lineage::root_edge(self.database.store.as_ref(), database, child, at.0, root).await?;
        let parent = self.root_checkpoint(registered).await?;
        let window = rtdb_fold_persisted::placed_roots::birth_window(window.unwrap_or(head.meta.readable_window()).min(window_cap))?;
        let (position, time) = (composed_cut.basis.position(), composed_cut.system_time);
        let fork = ForkRoot {
            parent: database, at: at.0, root, cut: ForkCut::Exact { position, time, cap: Some(time) }, depth: head.meta.fork_depth(), window,
            birth_time, filtered: None, shared: None,
            edep_cover: None,
        };
        check_filtered_cut(fork.parent, Some(composed_cut.basis.version()), cut)?;
        let (parent_root, _) = registered.image(self.database.store.as_ref()).await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        self.filtered_root(child, fork, &parent, parent_root, head, filter, cut, staging).await
    }

    /// The filtered child's root over `head`, the parent's state at the cut: every selected row of `filter` at `cut` written into
    /// the child's own files, before its birth root can point at them.
    #[allow(clippy::too_many_arguments)]
    async fn filtered_root(
        &mut self, child: Uuid, mut fork: ForkRoot, parent: &Checkpoint, parent_root: ColdImage, head: rtdb_fold_persisted::head::HeadState,
        filter: &ForkFilter, cut: Cut, staging: Option<&rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Result<ColdImage> {
        use rtdb_fold_persisted::catalog::roots::write_root;
        use rtdb_fold_persisted::catalog::CatalogEvent;

        let store = Arc::clone(&self.database.store);
        let head = self.database.erasure().masked(&head);
        // The freshly materialized files belong to the child's aligned birth line.
        let birth_version = Version(fork.at);
        let empty = head.catalog().empty_fork_image();
        let mut catalog = empty.with_fold(head.catalog().fold().clone()).step(birth_version, &CatalogEvent::Advance)
            .map_err(|error| Anomaly::from_code(crate::errors::FORK_CATALOG, format!("The fork catalog could not start at its cut: {error:?}")))?;
        // Epoch zero keeps uploads covered until this reserved child first registers a writer's root or is disposed.
        let units = match staging {
            Some(staging) => self.database.options.units.with_fork_staging(staging.clone()),
            None => self.database.options.units.clone(),
        };
        let tag_store: Arc<UnitStore> = match staging {
            Some(staging) => Arc::new(self.database.options.units.units().with_fork_staging(staging.clone())),
            None => Arc::clone(&store),
        };
        let tag = rtdb_unit_store::publication::UploadTag::writer(tag_store, child, rtdb_unit_store::publication::WriterEpoch::GENESIS);
        let memory = &self.database.catalogs.memory;
        let last_cap = head.meta.fork_caps().iter().map(|cap| cap.at).max().unwrap_or(0);
        let meta = head.meta.materialized_through(last_cap.max(birth_version.0)).truncate_census_registers(cut.basis.position());
        let mut birth_census = census::MaterializedCensus::new(&meta, cut);
        // The typed definitions the child is born with, whose indexes' sections each birth file carries (wave 46 I1).
        let registry = rtdb_tx::typed::cells::definitions();
        let definitions = if head.catalog().tables().any(|table| *table == registry) {
            let rows = rtdb_fold_persisted::persisted::filtered_fork_rows(
                &head, &self.database.buffers, memory, &registry, filter, cut.basis.position(), cut.system_time,
            ).await?;
            rtdb_tx::typed::derive::registry_definitions(rtdb_tx::typed::derive::live_events(&rows)?)?
        } else {
            std::collections::BTreeMap::new()
        };
        for table in head.catalog().tables() {
            if *table == rtdb_fold_core::temporal::time_map::receipts_table() {
                continue;
            }
            let rows = rtdb_fold_persisted::persisted::filtered_fork_rows(
                &head, &self.database.buffers, memory, table, filter, cut.basis.position(), cut.system_time,
            ).await?;
            if rows.row_count() == 0 { continue; }
            birth_census.add(&head.meta, head.snapshot().lineage_keys(), &rows, memory)?;
            let (keys, output) = units.publication(tag.clone());
            let mut names = crate::flush_cut::FreshNames::new();
            let mut file = crate::flush_cut::write_l0(&rows, Vec::new(), birth_version, &output, memory, head.snapshot().stats_seed(), &mut names).await?;
            if let Some(defined) = rtdb_typed::model::TableName::new(&table.schema, &table.table).and_then(|name| definitions.get(&name)) {
                let generation = head.meta.table(table).map_or(0, |definition| definition.generation);
                let sections = rtdb_tx::typed::derive::derive_fork_rows(defined, generation, cut.system_time, rtdb_tx::typed::derive::live_events(&rows)?)?;
                let sections = sections.into_iter().map(|(key, entries)| (key, rtdb_index::section::Section::new(entries))).collect::<Vec<_>>();
                file.sections = crate::flush_cut::write_sections(sections, &output, &mut names).await?;
            }
            keys.publish().await?;
            catalog = catalog.with_fork_file(table, file, rows.row_count())?;
        }
        let (census, birth_census) = birth_census.finish(fork.birth_time)?;
        let meta = meta.with_census_fold(census).with_filtered_birth_census(birth_census);
        let catalog = catalog.with_head_image(&meta)?;
        let (keys, output) = units.publication(tag);
        let (root, _) = write_root(&catalog, &empty, rtdb_value::coord::Lsn(fork.at), &output).await?;
        keys.publish().await?;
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

    pub async fn shared_birth(
        &mut self, child: Uuid, origin: &ChildBasis, window: Duration,
        staging: Option<&rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Result<ColdImage> {
        use rtdb_fold_persisted::catalog::roots::{open_fork, write_root};
        use rtdb_value::coord::Cut as Basis;

        let registered = origin.registered(self.database.store.as_ref()).await?;
        // SHARD-v2 R60 P1 §4, §8: a parent whose root places owners other than home composes the child's birth from every owner's
        // root, never cloning home's root alone.
        if let Some(composed) = self.compose_basis(child, origin).await? {
            return self.composed_root(child, composed, window, origin.birth_time, staging).await;
        }
        let window = rtdb_fold_persisted::placed_roots::birth_window(window)?;
        let mut fork = origin.fork(origin.cut(), window);
        // SHARD-v2 R60 P1 §6, §8: a parked database that ran shards holds files of owner databases its merges composed by
        // reference, so its child references each before any catalog naming them is durable. A database never placed names none.
        let owners = self.database.state().transactions.head().meta.shard_placement().owner_databases();
        rtdb_unit_store::crypt::lineage::reference_owners(
            self.database.store.as_ref(), child, owners.current.into_iter().chain(owners.retired),
        ).await?;
        if matches!(fork.cut, ForkCut::Head) {
            return ColdImage::of(&ColdRoot::Fork(fork), origin.basis());
        }
        self.database.erasure_work().refresh_ledgers_now().await?;
        let head = open_fork(child, registered, fork.as_of(), origin.exact, fork.birth_time, &self.database.catalogs).await?;
        let head = self.database.erasure().masked(&head);
        let stage_cut = origin.exact.or_else(|| head.meta.inherited_birth_version().zip(fork.as_of()));
        let (version, time) = stage_cut.ok_or_else(|| {
            Anomaly::from_code(crate::errors::FORK_CAP_UNCUT, "The shared fork cap has no retained cut")
        })?;
        if let ForkCut::AsOf(cap) = fork.cut {
            fork.cut = ForkCut::Exact { position: version.0, time, cap: Some(cap) };
        }
        let cut = Cut { basis: Basis::new(*child.as_bytes(), version.0), system_time: time };
        let mut census = rtdb_fold_persisted::persisted::rebuild_census(
            &head, &self.database.buffers, &self.database.options.memory, cut, head.meta.census_register().clone(),
        ).await?;
        census.start_moments(fork.birth_time);
        let head = head.with_census(census);
        let units = match staging {
            Some(staging) => self.database.options.units.with_fork_staging(staging.clone()),
            None => self.database.options.units.clone(),
        };
        let tag_store: Arc<UnitStore> = match staging {
            Some(staging) => Arc::new(self.database.options.units.units().with_fork_staging(staging.clone())),
            None => Arc::clone(&self.database.store),
        };
        let tag = rtdb_unit_store::publication::UploadTag::writer(tag_store, child, rtdb_unit_store::publication::WriterEpoch::GENESIS);
        let (keys, output) = units.publication(tag);
        let (root, _) = write_root(&head.image()?, head.catalog(), rtdb_value::coord::Lsn(fork.at), &output).await?;
        keys.publish().await?;
        fork.shared = Some(CappedFork { owner: child, digest: root.digest, time });
        ColdImage::of(&ColdRoot::Fork(fork), origin.basis())
    }

    /// The birth of `child` from `origin` composed at one `u` when this database's root places owners other than home (SHARD-v2 R60
    /// P1 §4, §8, S1): awake, through its shard runtime, which flushes every owner to the cut and publishes the root of roots
    /// ([`super::plane::Plane::compose_fork`]); loaded from a root of roots no runtime here runs, from the owners' roots it lists,
    /// each reaching the cut ([`super::plane::Plane::compose_listed`]). `None` for a root home holds whole, at N = 1 and for a
    /// parked database that merged every owner back, which forks over its own root as today.
    async fn compose_basis(&mut self, child: Uuid, origin: &ChildBasis) -> Result<Option<ComposedChild>> {
        let plane = self.database.plane();
        if self.database.is_sharded() {
            return plane.compose_fork(self.database, child, origin_from(origin)).await.map(Some);
        }
        if !places_owners(self.database.state().transactions.head()) {
            return Ok(None);
        }
        plane.compose_listed(self.database, child, origin_from(origin), (RootLsn(origin.point.at), origin.point.root)).await.map(Some)
    }

    /// Writes the root of `child`, a fork child of this database of more than one shard, from `composed`, the birth its shard
    /// runtime composed at one `u = w` ([`super::plane::Plane::compose_fork`], SHARD-v2 R60 P1 §4), and answers its birth image.
    /// The edge goes into this database's lineage manifest first, naming the root of roots the child is born on, then the child
    /// references every owner database of the parent, before its catalog is durable (§6). The child's census at the cut is rebuilt
    /// over the composed head, every file read through its mask, as a capped shared birth's is; the root is the child's own, at the
    /// root of roots' position, named by a capped shared fork, so the child never reads home's root, whose shard roots it does not
    /// list. Its window is `window`, or the parent's, at most `window_cap`.
    pub async fn composed_birth(
        &mut self, child: Uuid, composed: ComposedChild, window: Option<Duration>, window_cap: Duration,
        staging: Option<&rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Result<ColdImage> {
        let birth_time = self.database.keeper_time().await?.upper();
        let window = window.unwrap_or(composed.head.meta.readable_window()).min(window_cap);
        self.composed_root(child, composed, window, birth_time, staging).await
    }

    /// [`Forks::composed_birth`] with the child's `window` and `birth_time` chosen: the edge naming the root of roots, every owner
    /// database referenced, then the child's own root, written before its birth image names it.
    async fn composed_root(
        &mut self, child: Uuid, composed: ComposedChild, window: Duration, birth_time: Timestamp,
        staging: Option<&rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Result<ColdImage> {
        use rtdb_fold_persisted::catalog::roots::write_root;
        use rtdb_value::coord::Cut as Basis;

        let ComposedChild { at, root, cut, head, owners } = composed;
        let store = Arc::clone(&self.database.store);
        let database = self.database.options.database;
        let registered = self.registered_root(RootLsn(at.0), root).await?;
        rtdb_unit_store::crypt::lineage::open_edge(store.as_ref(), database, child, self.database.options.wall.now().as_micros(), Some((at.0, root))).await?;
        rtdb_unit_store::crypt::lineage::root_edge(store.as_ref(), database, child, at.0, root).await?;
        rtdb_unit_store::crypt::lineage::reference_owners(store.as_ref(), child, owners).await?;
        let parent = self.root_checkpoint(registered).await?;
        let window = rtdb_fold_persisted::placed_roots::birth_window(window)?;
        let depth = head.meta.fork_depth();
        let (position, time) = (cut.basis.position(), cut.system_time);
        self.database.erasure_work().refresh_ledgers_now().await?;
        let head = self.database.erasure().masked(&head);
        let at_cut = Cut { basis: Basis::new(*child.as_bytes(), position), system_time: time };
        let mut census = rtdb_fold_persisted::persisted::rebuild_census(
            &head, &self.database.buffers, &self.database.options.memory, at_cut, head.meta.census_register().clone(),
        ).await?;
        census.start_moments(birth_time);
        let head = head.with_census(census);
        let units = match staging {
            Some(staging) => self.database.options.units.with_fork_staging(staging.clone()),
            None => self.database.options.units.clone(),
        };
        let tag_store: Arc<UnitStore> = match staging {
            Some(staging) => Arc::new(self.database.options.units.units().with_fork_staging(staging.clone())),
            None => Arc::clone(&store),
        };
        let tag = rtdb_unit_store::publication::UploadTag::writer(tag_store, child, rtdb_unit_store::publication::WriterEpoch::GENESIS);
        let (keys, output) = units.publication(tag);
        let (written, _) = write_root(&head.image()?, head.catalog(), at, &output).await?;
        keys.publish().await?;
        let fork = ForkRoot {
            parent: database, at: at.0, root, cut: ForkCut::Exact { position, time, cap: Some(time) }, depth, window, birth_time,
            filtered: None, shared: Some(CappedFork { owner: child, digest: written.digest, time }),
            edep_cover: None,
        };
        let basis = RootBasis::Fork { parent: Box::new(parent.clone()), cap: parent.through };
        ColdImage::of(&ColdRoot::Fork(fork), basis)
    }

    /// The newest published root at or before `at` (the head, flushed, when `None`) that is still retained, and its
    /// top-page digest. Nothing holds it: a fork holds the root it reads through its edge.
    /// A database of more than one shard flushes every owner and publishes home's root of roots through its shard runtime, home's
    /// writer being the log's one appender (SHARD-v2 R60 S1, G1): the head's root is that root of roots, listing every owner's
    /// root. A root at or before `at` is one home's log published, read as at N = 1.
    pub async fn retained_root(&mut self, at: Option<u64>) -> Result<(u64, [u8; 32])> {
        Box::pin(async move {
            if self.database.is_sharded() && at.is_none() {
                let plane = self.database.plane();
                let point = plane.fork_point(self.database, ForkFrom::Head).await?;
                return Ok((point.at.0, point.root));
            }
            let (registered, _) = self.local_retained_root(at.map(rtdb_value::coord::Lsn)).await?;
            let (at, root) = registered.identity();
            Ok((at.0, root))
        }).await
    }

    async fn local_retained_root(&mut self, at: Option<rtdb_value::coord::Lsn>) -> Result<(RegisteredRetainedRoot, RootPublish)> {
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
        let (_, publish) = self.database.fork_history().newest_retained(at.map(|lsn| lsn.0)).ok_or_else(basis_retired)?;
        let registered = self.registered_root(publish.through, publish.root).await?;
        Ok((registered, publish))
    }

    async fn registered_root(&self, through: rtdb_value::coord::Lsn, root: [u8; 32]) -> Result<RegisteredRetainedRoot> {
        RegisteredRetainedRoot::require(self.database.store.as_ref(), self.database.options.database, Lsn(through.0), root).await
    }

    /// Where a fork or restore at system time `time` starts: the newest root, flushed and published through the head
    /// and held as [`Forks::retained_root`] holds it, read as of `time` when `time` is below the root's head.
    /// A restore reads it to find the root it goes back over. Refuses `rtdb/history-window` below
    /// [`ForkHistory::restorable_range`].
    /// A database of more than one shard pins home's root of roots, every owner flushed to it, through its shard runtime
    /// (SHARD-v2 R60 S1, P1 §4): its history floor is home's, and the cap applies below the line's time at that root.
    pub async fn fork_point(&mut self, time: Timestamp) -> Result<PinnedRoot> {
        Box::pin(async move {
            if self.database.is_sharded() {
                let plane = self.database.plane();
                let floor = plane.home_head(self.database).map_or(Timestamp::MIN, |home| home.catalog().fold().read_floor());
                if time < floor {
                    return Err(before_history(floor));
                }
                let point = plane.fork_point(self.database, ForkFrom::AsOf(time)).await?;
                return point.pinned(time);
            }
            let (registered, cap) = self.local_fork_point(time).await?;
            let (at, root) = registered.identity();
            let meta = &self.database.state().transactions.head().meta;
            Ok(PinnedRoot { at: at.0, root, cap, depth: meta.fork_depth().saturating_add(1), window: meta.readable_window() })
        }).await
    }

    pub(super) async fn local_fork_point(&mut self, time: Timestamp) -> Result<(RegisteredRetainedRoot, Option<Timestamp>)> {
        let from = self.database.fork_history().restorable_range().await?.from;
        if time < from {
            return Err(before_history(from));
        }
        let (root, publish) = self.local_retained_root(None).await?;
        let head = self.database.state().transactions.head();
        if !publish.covers_version(head.cut().basis.version()) {
            return Err(Anomaly::from_code(crate::errors::FORK_ROOT_BEHIND, "The fork's root does not reach the head it was cut through"));
        }
        let through = head.meta.head().system_time;
        Ok((root, (time < through).then_some(time)))
    }

    /// Once no current file is a fork ancestor's under a cap any more, and none is read masked (SHARD-v2 R60 P1 §5: a child
    /// that composed its parent's owners reads their files at its share's cells until materialization rewrote them), appends
    /// `ForkMaterialized` for the highest such cap: the child has rewritten what its caps named, and its reads have nothing
    /// left to skip. Answers whether any capped or masked file remains.
    pub async fn settle_fork_caps(&mut self) -> Result<bool> {
        Box::pin(async move {
            let head = self.database.state().transactions.head();
            let meta = &head.meta;
            let edge = meta.fork_edge();
            let at = meta.fork_caps().iter().map(|cap| cap.at)
                .chain(edge.map(|edge| edge.through.0)).max();
            let Some(at) = at else { return Ok(false) };
            let writer_epoch = self.database.authority()?;
            if rtdb_maintenance::masked_files_remain(head.catalog())
                || rtdb_maintenance::capped_files_remain(head.catalog(), at).await?
                || edge.is_some() && rtdb_maintenance::inherited_files_remain(head.catalog()).await?
            {
                return Ok(true);
            }
            let section = rtdb_value::schema::Framed::encode(&rtdb_history::lineage::ForkMaterialized {
                at: rtdb_value::coord::Version(at),
            })?.into_untyped();
            self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
            Ok(false)
        }).await
    }

    /// Pins the root at `at` for `child` and appends `Fork`; a repeat for the same child returns its first pin.
    /// A database of more than one shard pins home's root of roots published at `at` through its shard runtime, home's writer being
    /// the log's one appender (SHARD-v2 R60 S1, P1 §6, [`super::plane::Plane::pin_fork`]): the child's edge on that root of roots
    /// and home's reference to every owner database come first, so every collection, home's and each owner's, keeps what the
    /// pinned point reaches, every listed owner root included.
    pub async fn fork(&mut self, child: DatabaseId, at: u64) -> Result<(u64, [u8; 32])> {
        Box::pin(async move {
            self.database.refresh().await?;
            let writer_epoch = self.database.authority()?;
            if rtdb_unit_store::reclaim_ledger::CollectionRecords::new(self.database.store.as_ref()).is_disposed(child.uuid()).await? {
                return Err(Anomaly::from_code(crate::errors::FORK_CHILD_DISPOSED, "The fork child has been disposed"));
            }
            if let Some(pin) = self.database.state().transactions.head().meta.fork_pin(&child.0) {
                if pin.at != RootLsn(at) {
                    return Err(fork_conflict());
                }
                let (at, root) = self.registered_root(pin.at, pin.root).await?.identity();
                return Ok((at.0, root));
            }
            let (through, root) = match self.database.fork_history().newest_retained_publish(Some(at)) {
                Some((_, through, root)) if through == at => (through, root),
                _ => return Err(basis_retired()),
            };
            let registered = self.registered_root(rtdb_value::coord::Lsn(through), root).await?;
            let (root_lsn, digest) = registered.identity();
            let pinned = rtdb_history::lineage::ForkPinned::new(child, root_lsn, digest);
            let section = rtdb_value::schema::Framed::encode(&pinned)?.into_untyped();
            let meta = &self.database.state().transactions.head().meta;
            meta.fold_control(&section, meta.head().basis.position())?;
            if self.database.is_sharded() {
                let plane = self.database.plane();
                plane.pin_fork(self.database, pinned).await?;
                return Ok((through, root));
            }
            rtdb_unit_store::crypt::lineage::open_edge(
                self.database.store.as_ref(), registered.database(), child.uuid(), self.database.options.wall.now().as_micros(), Some((through, root)),
            ).await?;
            rtdb_unit_store::crypt::lineage::root_edge(self.database.store.as_ref(), registered.database(), child.uuid(), through, root).await?;
            self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
            self.database.flush_read().register_roots(writer_epoch, None).await?;
            Ok((through, root))
        }).await
    }

    /// Appends `ForkReleased` for every pinned child that has a registered root of its own or has been disposed: the
    /// child's own roots then reach what it inherited, or nothing needs it, so the pin need not keep the parent root.
    /// Once the registry no longer pins them, the tombstone of each released child that has left the lineage goes.
    pub(super) async fn release_forks(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let children: Vec<Uuid> = self.database.state().transactions.head().meta.fork_pins().map(|(child, _)| Uuid::from_bytes(child)).collect();
        let mut released = Vec::new();
        for child in children {
            let store = self.database.store.as_ref();
            let records = rtdb_unit_store::reclaim_ledger::CollectionRecords::new(store);
            if records.is_disposed(child).await? || records.has_registered_root(child).await? {
                rtdb_unit_store::crypt::lineage::close_edge(store, self.database.options.database, child).await?;
                let section = rtdb_value::schema::Framed::encode(&rtdb_history::lineage::ForkReleased {
                    child: child.into(),
                })?.into_untyped();
                self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
                released.push(child);
            }
        }
        if !released.is_empty() {
            self.database.flush_read().register_roots(writer_epoch, None).await?;
            let records = rtdb_unit_store::reclaim_ledger::CollectionRecords::new(self.database.store.as_ref());
            for child in released {
                records.forget_left_child(self.database.options.database, child).await?;
            }
            self.database.flush_read().collect_or_warn().await;
        }
        Ok(())
    }
}

impl<'a> ForkHistory<'a> {
    pub(super) fn newest_retained_publish(&self, at: Option<u64>) -> Option<(Lsn, u64, [u8; 32])> {
        self.newest_retained(at).map(|(lsn, root_publish)| (lsn, root_publish.through.0, root_publish.root))
    }

    /// The newest retained `RootPublish` at or before `at`, and where it is in the log.
    fn newest_retained(&self, at: Option<u64>) -> Option<(Lsn, RootPublish)> {
        let state = self.database.state();
        let fits = |through: u64| at.is_none_or(|at| through <= at);
        let retained = state.entry_sections.iter().enumerate().filter_map(|(offset, sections)| {
            sections.decode_section::<rtdb_fold_persisted::sections::RootPublish>().ok().flatten()
                .map(|root_publish| (Lsn(state.floor.0 + offset as u64), root_publish.0))
        });
        let recovery = state.root_publishes.iter()
            .flat_map(|(previous, newest)| previous.iter().chain(std::iter::once(newest)))
            .map(|root_published| (root_published.at, root_published.root_publish.clone()));
        retained.chain(recovery)
            .filter(|(lsn, root_publish)| *lsn >= state.log_floor && fits(root_publish.through.0))
            .max_by_key(|(lsn, root_publish)| (root_publish.through.0, *lsn))
    }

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
        let state = self.database.state();
        let head = state.transactions.head();
        let lane = self.database.reaction_history_after().await?;
        let lane_time = match lane {
            Some(after) => Some(self.restore_cap_time(after).await?.unwrap_or(Timestamp::MIN)),
            None => None,
        };
        let oldest_pin = head.meta.live_pins(witnessed).map(|(_, pin)| pin.time).chain(lane_time).min();
        let mut history = head.catalog().fold().clone();
        history.fold_publish(through, window, oldest_pin);
        let time = history.read_floor();
        let mut position = if time == Timestamp::MIN { 0 } else {
            rtdb_fold_persisted::persisted::batch_written_at(head, &self.database.buffers, time).await?.0
        };
        if let Some(after) = lane {
            position = position.min(after.0);
        }
        for (_, pin) in head.meta.live_pins(witnessed) {
            let held = match pin.after {
                Some(after) => after,
                None => rtdb_fold_persisted::persisted::batch_at(head, &self.database.buffers, pin.time).await?.0,
            };
            position = position.min(held);
        }
        if let Some(raised) = head.meta.raised_floor() {
            position = position.max(raised.position);
        }
        // The annex records a sealed cut from this database's own log. Its birth proof covers the inherited boundary.
        if head.meta.inherited_birth_version().is_some_and(|version| Version(position) <= version) {
            return Ok(RestorableFloor::default());
        }
        for restore in head.meta.restores() {
            if restore.position < position && position < restore.at { position = restore.at; }
        }
        let head_version = if state.sharded() {
            state.stream_top().into_iter().chain(state.newest_root().map(|root| root.root_publish.frontier))
                .max().unwrap_or_else(|| head.cut().basis.version())
        } else {
            state.stream.version(state.head)?
        };
        if Version(position) > head_version {
            return Ok(RestorableFloor::default());
        }
        let time_micros = self.restore_cap_time(Version(position)).await?.map(|time| time.0);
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
    /// A database of more than one shard chooses home's root of roots through its shard runtime, every owner flushed to the cut and
    /// its last adopted `Place` (SHARD-v2 R60 S1, P1 §4), and the child's basis names home's checkpoint of it at the exact cut on
    /// the line; a birth from the basis composes every owner's root ([`Forks::shared_birth`], [`Forks::filtered_birth`]).
    pub async fn fork_root(&mut self, child: Uuid, from: ForkFrom) -> Result<ChildBasis> {
        Box::pin(async move {
            if self.database.is_sharded() {
                return self.sharded_fork_root(child, from).await;
            }
            let rolled = match self.database.seat_lifecycle().roll().await? {
                super::seat::Roll::InPlace(end) => Some(end),
                super::seat::Roll::NotDue | super::seat::Roll::Fenced => None,
                super::seat::Roll::Lost => return Err(rtdb_log::no_writer()),
            };
            self.database.refresh().await?;
            self.database.authority()?;
            let from = match (from, rolled) {
                (ForkFrom::Head, Some(end)) => ForkFrom::Position(self.database.state().stream.version(end)?.0),
                (from, _) => from,
            };
            let depth = child_depth(&self.database.state().transactions.head().meta)?;
            let (cap, exact) = self.fork_cut(from).await?;
            let reaching = self.database.fork_history().newest_retained(None)
                .filter(|(_, root_publish)| match exact {
                    Some((version, time)) => version <= root_publish.frontier && time <= root_publish.t_through,
                    None => cap.is_some_and(|cap| cap <= root_publish.t_through),
                });
            let registered = match reaching {
                Some((_, publish)) => self.registered_root(publish.through, publish.root).await?,
                None => self.local_retained_root(None).await?.0,
            };
            let (at, root) = registered.identity();
            let (_, root_publish) = self.database.fork_history().newest_retained(Some(at.0))
                .filter(|(_, root_publish)| (root_publish.through, root_publish.root) == (at, root))
                .ok_or_else(basis_retired)?;
            let t_through = root_publish.t_through;
            rtdb_unit_store::crypt::lineage::open_edge(self.database.store.as_ref(), registered.database(), child, self.database.options.wall.now().as_micros(), Some((at.0, root))).await?;
            rtdb_unit_store::crypt::lineage::root_edge(self.database.store.as_ref(), self.database.options.database, child, at.0, root).await?;
            let (image, _) = registered.image(self.database.store.as_ref()).await?;
            let parent = checkpoint(image)?;
            let birth_time = self.database.keeper_time().await?.upper();
            let window = self.database.state().transactions.head().meta.readable_window();
            Ok(ChildBasis { point: PinnedRoot { at: at.0, root, cap: cap.filter(|cap| *cap < t_through), depth, window }, parent, exact, birth_time })
        }).await
    }

    /// [`Forks::fork_root`] of a database of more than one shard (SHARD-v2 R60 S1): the point its shard runtime chose, the edge to
    /// `child` naming it, and home's checkpoint of it.
    async fn sharded_fork_root(&mut self, child: Uuid, from: ForkFrom) -> Result<ChildBasis> {
        let plane = self.database.plane();
        let point = plane.fork_point(self.database, from).await?;
        let database = self.database.options.database;
        let registered = self.registered_root(RootLsn(point.at.0), point.root).await?;
        rtdb_unit_store::crypt::lineage::open_edge(self.database.store.as_ref(), database, child, self.database.options.wall.now().as_micros(), Some((point.at.0, point.root))).await?;
        rtdb_unit_store::crypt::lineage::root_edge(self.database.store.as_ref(), database, child, point.at.0, point.root).await?;
        let parent = self.root_checkpoint(registered).await?;
        let birth_time = self.database.keeper_time().await?.upper();
        let (version, time) = (point.cut.basis.version(), point.cut.system_time);
        Ok(ChildBasis { point: point.pinned(time)?, parent, exact: Some((version, time)), birth_time })
    }

    /// The checkpoint this database's root object at `through` carries: the one its flush took there.
    async fn root_checkpoint(&self, registered: RegisteredRetainedRoot) -> Result<Checkpoint> {
        let (image, _) = registered.image(self.database.store.as_ref()).await?;
        checkpoint(image)
    }

    /// The `Cold` head a fork child `child` of this parked database is born with, cut `from`, on a scratch database with no
    /// writer, inheriting this database's newest root. The edge goes into this database's lineage manifest first,
    /// naming the root, and only then is the root read (IDEAL §7): a parked database's root reaches every cut at or
    /// below its head, so nothing is flushed.
    /// Its creator writes the result as the child's root object with [`rtdb_fold_persisted::placed_roots::put_birth_root`] before
    /// [`rtdb_log::DatabaseLog::adopt_fork`] creates the child's head.
    /// The child's `window` is checked before the edge opens.
    pub async fn fork_cold(&mut self, child: Uuid, from: ForkFrom, window: Duration) -> Result<(ColdImage, RootBasis)> {
        let window = rtdb_fold_persisted::placed_roots::birth_window(window)?;
        let basis = self.cold_fork_point(child, from).await?;
        Ok((self.shared_birth(child, &basis, window, None).await?, basis.basis()))
    }

    /// Writes the declared-loss successor's fork root before the cell adopts its head: it inherits the lost database's root object
    /// that `durable`, the lost database's newest checkpoint, names, and its basis is `Fork { durable, cap: durable.through }`.
    ///
    /// The placement at the lost head is the checkpoint's plus what `lost`, the lost database's log, appended past it (SHARD-v2 R60
    /// H3, G2). Where it places a cell the lost database was the home of a database of shards, and its successor `D′` is composed by
    /// the shard runtime ([`super::plane::Plane::compose_successor`]) and written by [`Forks::successor_birth`]; otherwise it inherits
    /// the root whole, at N = 1, as it always did. A writer whose shard runtime runs here is the database's live home, and is refused
    /// [`RESTORE_AWAKE`](crate::errors::RESTORE_AWAKE) before any read.
    pub async fn fork_lost(
        &mut self, lost: &rtdb_log::DatabaseLog, durable: &Checkpoint, child: Uuid, birth_time: Timestamp, edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
    ) -> Result<(ColdImage, RootBasis, Option<super::plane::SuccessorSources>)> {
        Box::pin(async move {
            if self.database.is_sharded() {
                return Err(Anomaly::from_code(crate::errors::RESTORE_AWAKE,
                    "A declared-loss successor continues a home that runs nowhere; this writer runs the database's shards"));
            }
            if Uuid::from_u128(durable.db.db.0) != self.database.options.database || lost.database() != self.database.options.database {
                return Err(Anomaly::from_code(crate::errors::FORK_PARENT, "A loss successor inherits another database's root"));
            }
            let image = rtdb_fold_persisted::placed_roots::object_at(self.database.store.as_ref(), self.database.options.database, durable.through).await?;
            if root_digest(&image.root) != durable.root {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The lost database's root object is not the root its checkpoint names"));
            }
            let ColdRoot::Root(root) = image.decode()? else { return Err(unrooted()) };
            let (at, digest, frontier) = (root.root_publish.through.0, root.root_publish.root, root.root_publish.frontier);
            let registered = self.registered_root(root.root_publish.through, digest).await?;
            let (point, _) = self.fork_over(registered, &image, child, ForkFrom::Head).await?;
            // SHARD-v2 R60 §2 H1–H5, S5: the lost database's placement decides which successor it has. The edge is open and the root
            // read: a refusal closes the edge, as `fork_over`'s own does.
            let plane = self.database.plane();
            let ask = super::plane::LostHome { log: lost.clone(), durable: durable.clone(), at, root: digest, frontier, child };
            let composed = match plane.compose_successor(self.database, ask).await {
                Ok(composed) => composed,
                Err(refused) => {
                    rtdb_unit_store::crypt::lineage::close_edge(self.database.store.as_ref(), self.database.options.database, child).await?;
                    return Err(refused);
                }
            };
            if let Some(successor) = composed {
                return self.successor_birth(lost, durable, child, point, successor, birth_time, edep_cover).await;
            }
            let basis = ChildBasis { point, parent: durable.clone(), exact: None, birth_time };
            // The successor continues the lost database's history, so it keeps its window.
            let cold = basis.child_root(ForkCut::DeclaredLoss { lost: self.database.options.database }, point.window)?.with_birth_edep_cover(edep_cover)?;
            let witnessed = rtdb_log::KeeperTime::new(lost).witness(rtdb_log::time::fresh_nonce()).await?;
            rtdb_fold_persisted::placed_roots::put_birth_root(
                self.database.store.as_ref(), child, &cold, Some(BirthEvidence::Witnessed(witnessed)),
            ).await?;
            Ok((cold, basis.basis(), None))
        }).await
    }

    /// Writes the birth root of `child`, `D′`, the successor of this lost home of a database of shards, from `successor`, the birth
    /// its shard runtime composed at `u = C` (SHARD-v2 R60 §2 H3–H5, §6 RV2, R60 P1 §4), on `point`, the lost checkpoint's root of
    /// roots whose edge [`Forks::fork_lost`] opened:
    ///
    /// 1. `D′` references every owner database of the lost database, and each database a `Prepare` of it created is recorded as its
    ///    retired owner for disposal (H5), before any catalog naming their files is durable (§6);
    /// 2. its census at `C` is rebuilt over the composed head, every file read through its mask, and its catalog is written as its
    ///    own root at the root of roots' position, named by a capped shared fork cut `DeclaredLoss`, so the cell finds the lost home
    ///    and `D′` serves only once the lost head's `End` names it; its line starts at `F′` (RV2), which its replay reads off its head;
    /// 3. before anything of `D′` serves, its inherited files are re-purged against the K11 completions of every database a listing
    ///    of it comes from, home's included (RE5(b)): the composed head records, per closed unit, the lowest purge frontier of its
    ///    listings, and each predecessor's completions are judged against it. While a re-purge fails, `D′`'s birth is refused.
    async fn successor_birth(
        &mut self, lost: &rtdb_log::DatabaseLog, durable: &Checkpoint, child: Uuid, point: PinnedRoot,
        successor: super::plane::ComposedSuccessor, birth_time: Timestamp, edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
    ) -> Result<(ColdImage, RootBasis, Option<super::plane::SuccessorSources>)> {
        use rtdb_fold_persisted::catalog::roots::write_root;
        use rtdb_value::coord::Cut as Basis;

        let super::plane::ComposedSuccessor { composed, first: _, retired, predecessors, sources } = successor;
        let ComposedChild { at, root, cut, head, owners } = composed;
        if (at, root) != (RootLsn(point.at), point.root) {
            return Err(Anomaly::from_code(crate::errors::FORK_PARENT, "A lost home's successor is born on the root of roots its edge names"));
        }
        let store = Arc::clone(&self.database.store);
        let lost_database = self.database.options.database;
        let (position, time) = (cut.basis.position(), cut.system_time);
        // §6, H5: the references stand, and the retired owners are recorded, before the catalog naming their files is durable.
        rtdb_unit_store::crypt::lineage::reference_owners(store.as_ref(), child, owners.iter().copied()).await?;
        rtdb_unit_store::crypt::lineage::retire_lost_owners(store.as_ref(), lost_database, child, position, retired).await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        let head = self.database.erasure().masked(&head);
        let at_cut = Cut { basis: Basis::new(*child.as_bytes(), position), system_time: time };
        let mut census = rtdb_fold_persisted::persisted::rebuild_census(
            &head, &self.database.buffers, &self.database.options.memory, at_cut, head.meta.census_register().clone(),
        ).await?;
        census.start_moments(birth_time);
        let head = head.with_census(census);
        let chain: Vec<Uuid> = std::iter::once(lost_database)
            .chain(head.meta.ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.database_id)))
            .collect();
        let tag = rtdb_unit_store::publication::UploadTag::writer(Arc::clone(&store), child, rtdb_unit_store::publication::WriterEpoch::GENESIS);
        let (keys, output) = self.database.options.units.publication(tag);
        let (written, _) = write_root(&head.image()?, head.catalog(), at, &output).await?;
        keys.publish().await?;
        let fork = ForkRoot {
            parent: lost_database, at: at.0, root, cut: ForkCut::DeclaredLoss { lost: lost_database }, depth: point.depth, window: point.window,
            birth_time, filtered: None, shared: Some(CappedFork { owner: child, time, digest: written.digest }),
            edep_cover,
        };
        let basis = RootBasis::Fork { parent: Box::new(durable.clone()), cap: durable.through };
        let cold = ColdImage::of(&ColdRoot::Fork(fork), basis.clone())?;
        let witnessed = rtdb_log::KeeperTime::new(lost).witness(rtdb_log::time::fresh_nonce()).await?;
        let evidence = BirthEvidence::ComposedLoss { witnessed, root: written.clone(), version: cut.basis.version() };
        rtdb_fold_persisted::placed_roots::put_birth_root(store.as_ref(), child, &cold, Some(evidence)).await?;
        // RE5(b): before `D′` serves anything, every listing's inherited files are re-purged at the lowest purge frontier any listing
        // records, against each predecessor's K11 completions. `D′` is born at N = 1, where RE5(a) is not adopted.
        let time = rtdb_log::KeeperTime::new(lost);
        for predecessor in predecessors {
            let inherited = crate::reclaim::InheritedRoot {
                predecessor, successor: child, root: written.clone(), root_lsn: at, keys: lost_database, chain: chain.clone(), placed: false,
            };
            self.database.options.reclaim.repurge_inherited(&time, &inherited).await?;
        }
        Ok((cold, basis, Some(sources)))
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
            let (point, exact) = self.fork_over(registered, &image, child, from).await?;
            let birth_time = Timestamp(self.database.options.wall.now().as_micros());
            Ok(ChildBasis { point, parent, exact, birth_time })
        }).await
    }

    /// The edge to `child` naming the registered root, then the root installed and the point cut `from` over it: over home's
    /// root, or, where the root places owners other than home, on the line over every root it lists.
    async fn fork_over(
        &mut self, registered: RegisteredRetainedRoot, image: &ColdImage, child: Uuid, from: ForkFrom,
    ) -> Result<(PinnedRoot, Option<(Version, Timestamp)>)> {
        let root = registered.bind(image)?;
        let depth = root.depth.checked_add(1)
            .ok_or_else(rtdb_fold_persisted::history::fork_depth_overflow)?;
        let point = (root.root_publish.through.0, root.root_publish.root);
        registered.pin_fork(self.database.store.as_ref(), child, self.database.options.wall.now().as_micros()).await?;
        // Once the edge is recorded, disposal will see it before removing a reachable page.
        // A disposal that already passed its last reachability check has written the tombstone.
        let store = self.database.store.as_ref();
        let parent = self.database.options.database;
        if rtdb_unit_store::reclaim_ledger::CollectionRecords::new(store).is_disposed(parent).await?
            || !rtdb_unit_store::crypt::lineage_secrets::has_birth(store, parent).await?
        {
            rtdb_unit_store::crypt::lineage::close_edge(store, parent, child).await?;
            return Err(Anomaly::gone("The fork parent has been disposed"));
        }
        let state = rtdb_tx::replay::Committed::from_cold(self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, &ColdRoot::Root(root)).await;
        let result = async {
            self.database.install_committed(state?);
            // SHARD-v2 R60 P1 §8: a root placing other owners resolves on the version line over every listed root.
            let (cap, exact) = if places_owners(self.database.state().transactions.head()) {
                let plane = self.database.plane();
                let cut = plane.listed_cut(self.database, from).await?;
                (Some(cut.system_time), Some((cut.basis.version(), cut.system_time)))
            } else {
                self.fork_cut(from).await?
            };
            let window = self.database.state().transactions.head().meta.readable_window();
            Ok((PinnedRoot { at: point.0, root: point.1, cap, depth, window }, exact))
        }.await;
        if result.is_err() {
            rtdb_unit_store::crypt::lineage::close_edge(self.database.store.as_ref(), parent, child).await?;
        }
        result
    }

    /// Resolve a past position to an exact cut even when it shares its timestamp with the head.
    async fn fork_cut(&self, from: ForkFrom) -> Result<(Option<Timestamp>, Option<(Version, Timestamp)>)> {
        let head = self.database.state().transactions.head();
        if let ForkFrom::Position(position) | ForkFrom::Exact { position, .. } = from {
            head.meta.check_not_undone(position)?;
            head.meta.check_retained_version(rtdb_value::coord::Version(position))?;
        }
        let from = match from {
            ForkFrom::Position(position) if position < head.cut().basis.position() => {
                let time = rtdb_fold_persisted::persisted::batch_time(head, &self.database.buffers, Version(position)).await?;
                ForkFrom::Exact { position, time }
            }
            from => from,
        };
        let cap = rtdb_fold_persisted::persisted::history::fork_cap(
            head, &self.database.buffers, from, head.catalog().fold().read_floor(),
        ).await?;
        let exact = match from {
            ForkFrom::Exact { position, time } => Some((Version(position), time)),
            _ => None,
        };
        let basis = match (exact, cap) {
            (Some((version, _)), _) => version.0,
            (None, Some(time)) => rtdb_fold_persisted::persisted::batch_at(head, &self.database.buffers, time).await?.0,
            (None, None) => head.cut().basis.position(),
        };
        rtdb_fold_persisted::ledger::retirement::require_lineage_basis(
            self.database.store.as_ref(), &self.database.options.domain, self.database.options.database, basis,
        ).await?;
        Ok((cap, exact))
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
