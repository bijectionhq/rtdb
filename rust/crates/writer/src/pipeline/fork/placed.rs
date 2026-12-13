//! Composition of retained roots and birth catalogs across physical owners.

use std::{sync::Arc, time::Duration};

use logkeeper_contract::{Checkpoint, RootBasis};
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_fold_persisted::durable_roots::{BirthEvidence, CappedFork, ColdImage, ColdRoot, ForkCut, ForkRoot};
use rtdb_history::fork_filter::ForkFilter;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::{Lsn as RootLsn, TimedCut as Cut}, error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

use super::{ChildBasis, Forks, Lsn, PinnedRoot, check_filtered_cut, child_depth};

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
/// ([`crate::plane::Plane::fork_point`]): every owner flushed to a root at or above the cut and its last adopted `Place`, and home's
/// root of roots published listing them, at `at` with top-page digest `root`, its root object written on its checkpoint; `cut`, the
/// cut on the version line `from` resolved to; `through`, the line's time at that root, the newest time any owner's head holds,
/// which a cap below it reads under; and `home`, home's head at rest at that root. A birth from it composes every listed root by
/// owned-cells masks ([`crate::plane::Plane::compose_fork`]), never reading home's root alone.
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
    pub(super) fn pinned(&self, time: Timestamp) -> Result<PinnedRoot> {
        let meta = &self.home.meta;
        Ok(PinnedRoot { at: self.at.0, root: self.root, cap: (time < self.through).then_some(time), depth: child_depth(meta)?, window: meta.readable_window() })
    }
}

/// The fork cut a child born on `origin` reads: its exact cut, else its cap, else the head.
fn origin_from(origin: &ChildBasis) -> ForkFrom {
    match origin.exact {
        Some((version, time)) => ForkFrom::Exact { position: version.0, time },
        None => origin.point.cap.map_or(ForkFrom::Head, ForkFrom::AsOf),
    }
}

impl Forks<'_> {
    /// The proof a never-flushed declared loss is of a database of one shard (SHARD-v2 R60 H3): the log of `log`'s database past
    /// `after`, its birth position, holds no record a database of shards appends, as the shard runtime reads it
    /// ([`crate::plane::Plane::require_unplaced_since`]). A database that split after its birth is the successor of a lost home of
    /// shards, composed from the checkpointed root of roots its split published, and is refused until that root is its durable
    /// point.
    pub async fn require_unplaced_since(&self, log: &rtdb_log::DatabaseLog, after: Lsn) -> Result<()> {
        let plane = self.database.plane();
        plane.require_unplaced_since(&*self.database, log, after).await
    }

    fn retained_forks(&self) -> Result<Option<&'static dyn crate::runtime::RetainedForks>> {
        let head = self.database.state().transactions.head();
        self.database.options.database_runtimes.retained_forks(head)
    }

    async fn admit_composed_layouts(&self, composed: &ComposedChild, filter: Option<&ForkFilter>) -> Result<()> {
        let Some(runtime) = self.retained_forks()? else { return Ok(()) };
        let home = match self.database.seated_access.capture() {
            Some(held) => held.reader().applied_head()?,
            None => self.database.durable_transactions().head().clone(),
        };
        runtime.admit_layouts(crate::runtime::BirthLayoutStorage {
            home,
            deadlines: self.database.options.row_deadline_store.as_ref(),
            log: self.database.segment_log().seat().map(|seat| &seat.log),
            owner_pools: self.database.owner_pool_resolver().map(Arc::as_ref),
            memory: &self.database.options.memory,
            units: self.database.store.as_ref(),
        }, composed, filter).await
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
        self.admit_composed_layouts(&composed, Some(filter)).await?;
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
        let window = rtdb_fold_persisted::durable_roots::birth_window(window.unwrap_or(head.meta.readable_window()).min(window_cap))?;
        let (position, time) = (composed_cut.basis.position(), composed_cut.system_time);
        let fork = ForkRoot {
            parent: database, at: at.0, root, cut: ForkCut::Exact { position, time, cap: Some(time) }, depth: head.meta.fork_depth(), window,
            birth_time, filtered: None, shared: None,
            custody_edep: None,
        };
        check_filtered_cut(fork.parent, Some(composed_cut.basis.version()), cut)?;
        let (parent_root, _) = registered.image(self.database.store.as_ref()).await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        self.filtered_root(child, fork, &parent, parent_root, head, filter, cut, staging).await
    }

    /// The birth of `child` from `origin` composed at one `u` when this database's root places owners other than home (SHARD-v2 R60
    /// P1 §4, §8, S1): awake, through its shard runtime, which flushes every owner to the cut and publishes the root of roots
    /// ([`crate::plane::Plane::compose_fork`]); loaded from a root of roots no runtime here runs, from the owners' roots it lists,
    /// each reaching the cut ([`crate::plane::Plane::compose_listed`]). `None` for a root home holds whole, at N = 1 and for a
    /// parked database that merged every owner back, which forks over its own root as today.
    pub(super) async fn compose_basis(&mut self, child: Uuid, origin: &ChildBasis) -> Result<Option<ComposedChild>> {
        if self.database.is_sharded() {
            return self.database.order_fork(child, origin_from(origin)).await.map(Some);
        }
        let Some(runtime) = self.retained_forks()? else { return Ok(None) };
        let head = self.database.state().transactions.head();
        if !runtime.places_owners(head) {
            return Ok(None);
        }
        let source = crate::runtime::RetainedForkSource {
            head,
            root: origin.registered(self.database.store.as_ref()).await?,
            from: origin_from(origin),
            buffers: &self.database.buffers,
        };
        runtime.compose_listed(source, child, self.database.catalogs().fold_meta_limits).await.map(Some)
    }

    /// Writes the root of `child`, a fork child of this database of more than one shard, from `composed`, the birth its shard
    /// runtime composed at one `u = w` ([`crate::plane::Plane::compose_fork`], SHARD-v2 R60 P1 §4), and answers its birth image.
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
    pub(super) async fn composed_root(
        &mut self, child: Uuid, composed: ComposedChild, window: Duration, birth_time: Timestamp,
        staging: Option<&rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Result<ColdImage> {
        use rtdb_fold_persisted::catalog::roots::write_root;
        use rtdb_value::coord::Cut as Basis;

        self.admit_composed_layouts(&composed, None).await?;
        let ComposedChild { at, root, cut, head, owners } = composed;
        let store = Arc::clone(&self.database.store);
        let database = self.database.options.database;
        let registered = self.registered_root(RootLsn(at.0), root).await?;
        rtdb_unit_store::crypt::lineage::open_edge(store.as_ref(), database, child, self.database.options.wall.now().as_micros(), Some((at.0, root))).await?;
        rtdb_unit_store::crypt::lineage::root_edge(store.as_ref(), database, child, at.0, root).await?;
        rtdb_unit_store::crypt::lineage::reference_owners(store.as_ref(), child, owners).await?;
        let parent = self.root_checkpoint(registered).await?;
        let window = rtdb_fold_persisted::durable_roots::birth_window(window)?;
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
        let (written, _) = write_root(&self.database.catalogs().checkpoint(head.catalog(), &head.meta)?, head.catalog(), at, &output).await?;
        keys.publish().await?;
        let fork = ForkRoot {
            parent: database, at: at.0, root, cut: ForkCut::Exact { position, time, cap: Some(time) }, depth, window, birth_time,
            filtered: None, shared: Some(CappedFork { owner: child, digest: written.digest, time }),
            custody_edep: None,
        };
        let basis = RootBasis::Fork { parent: Box::new(parent.clone()), cap: parent.through };
        ColdImage::of(&ColdRoot::Fork(fork), basis)
    }

    /// [`Forks::fork_root`] of a database of more than one shard (SHARD-v2 R60 S1): the point its shard runtime chose, the edge to
    /// `child` naming it, and home's checkpoint of it.
    pub(super) async fn sharded_fork_root(&mut self, child: Uuid, from: ForkFrom) -> Result<ChildBasis> {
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
    pub(super) async fn successor_birth(
        &mut self, lost: &rtdb_log::DatabaseLog, durable: &Checkpoint, child: Uuid, point: PinnedRoot,
        successor: crate::runtime::ComposedSuccessor, birth_time: Timestamp, custody_edep: Option<u64>,
    ) -> Result<(ColdImage, RootBasis, Option<crate::runtime::SuccessorSources>)> {
        use rtdb_fold_persisted::catalog::roots::write_root;
        use rtdb_value::coord::Cut as Basis;

        let crate::runtime::ComposedSuccessor { composed, first: _, retired, predecessors, sources } = successor;
        let ComposedChild { at, root, cut, head, owners } = composed;
        if (at, root) != (RootLsn(point.at), point.root) {
            return Err(Anomaly::from_code(crate::errors::FORK_PARENT, "A lost home's successor is born on the root of roots its edge names"));
        }
        let store = Arc::clone(&self.database.store);
        let lost_database = self.database.options.database;
        let (position, time) = (cut.basis.position(), cut.system_time);
        // §6, H5: the references stand, and the retired owners are recorded, before the catalog naming their files is durable.
        rtdb_unit_store::crypt::lineage::reference_owners(store.as_ref(), child, owners.iter().copied()).await?;
        let lineage = self.database.catalogs().head_codec().successor_lineage().ok_or_else(|| {
            Anomaly::from_code(rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED, "A composed successor requires its installed lineage interpreter")
        })?;
        lineage.register_retirements(store.as_ref(), lost_database, child, cut.basis.version(), retired).await?;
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
        let (written, _) = write_root(&self.database.catalogs().checkpoint(head.catalog(), &head.meta)?, head.catalog(), at, &output).await?;
        keys.publish().await?;
        let fork = ForkRoot {
            parent: lost_database, at: at.0, root, cut: ForkCut::DeclaredLoss { lost: lost_database }, depth: point.depth, window: point.window,
            birth_time, filtered: None, shared: Some(CappedFork { owner: child, time, digest: written.digest }),
            custody_edep,
        };
        let basis = RootBasis::Fork { parent: Box::new(durable.clone()), cap: durable.through };
        let cold = ColdImage::of(&ColdRoot::Fork(fork), basis.clone())?;
        let witnessed = rtdb_log::KeeperTime::new(lost).witness().await?;
        let evidence = BirthEvidence::ComposedLoss { witnessed, root: written.clone(), version: cut.basis.version() };
        rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), child, &cold, Some(evidence)).await?;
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
}
