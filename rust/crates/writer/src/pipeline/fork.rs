//! Retained roots and sharing forks (SPEC §5.7, §5.9).
//!
//! A child pins its basis by content: its birth root names the parent root, and the child's first record, `Forked`,
//! repeats it, so the child never needs anything of the parent's log.
//! The birth attempt's edge on the parent's lineage manifest holds that root until the birth settles. The birth
//! reference holds it from the birth until the child has a registered root of its own or has been disposed.
//! A child's head is adopted on Logkeeper's `RootBasis::Fork { parent, cap }` (IDEAL §0.2), where `parent` is the
//! checkpoint of the parent root object the child inherits and `cap` its `through` ([`ChildBasis`]).
//! The child's log starts a fresh chain there, seeded by `fork_chain(parent, cap)`, and reads nothing of the parent's
//! segments; the child's log positions are its fold's positions from the cap on.
//! The child inherits the newest root of its parent's that reaches its cut, read as of the cut: a parked parent's root
//! is that root itself, while an awake parent's is a flush root at or above it.

use rtdb_store::fork_upload::staging::WritingForkStaging;
use rtdb_unit_store::{publication::UploadTag, unit_store::{LineageStore, UnitStore}};
use std::time::Duration;
use std::sync::Arc;

use rtdb_value::coord::TimedCut as Cut;
use rtdb_fold_persisted::persisted::{BasisRequest, history::{ForkFrom, RestorableRange, basis_retired}};
use rtdb_lineage::lineage::EdgeOwner;
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_history::{fork_scope::ForkScopeFilter, lineage::BirthTerms};
use rtdb_value::coord::{Lsn as RootLsn, Version, WriterEpoch};
use logkeeper_contract::{Checkpoint, RootBasis, root_digest};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_catalog::publish::RootPublish};
use uuid::Uuid;

use super::{Lsn, WriterCore};
use crate::retention::{RetentionSnapshot, floor_step::{Frozen, holds_stand}};
use rtdb_fold_persisted::history::{inherited_bound, settlement::Settlement};
use rtdb_fold_persisted::durable_roots::{CappedFork, ColdImage, ColdRoot, FilteredFork, ForkCut, ForkRoot};
use rtdb_keys::family_head::recovery::image::AppliedClosure;
use rtdb_fold_persisted::durable_roots::retained::{RegisteredForkBirth, RegisteredRetainedRoot};

mod boundary;
mod census;
mod import;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed_step;
mod projection;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sealed_step;

use fork_step::{self as step, CutRequest};
use projection::{Projection, Selection};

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
    frontier: Version,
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
        self.witnessed_floor = inherited_bound(self.witnessed_floor, Some(floor));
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

    fn child_root(&self, cut: ForkCut, window: Duration, terms: BirthTerms) -> Result<ColdImage> {
        ColdImage::of(&ColdRoot::Fork(self.fork(cut, window, terms)), self.basis())
    }

    fn fork(&self, cut: ForkCut, window: Duration, terms: BirthTerms) -> ForkRoot {
        let parent = Uuid::from_u128(self.parent.db.db.0);
        let point = &self.point;
        ForkRoot {
            parent, at: point.at, frontier: point.frontier, root: point.root, cut, depth: point.depth, window, birth_time: self.birth_time, terms,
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

    async fn opened_fork_birth(&self, birth: &RegisteredForkBirth) -> Result<rtdb_tx::replay::Committed> {
        rtdb_tx::replay::Committed::from_cold(
            self.options.database, &self.catalogs, self.options.adapter_receipt_retention, &ColdRoot::Fork(birth.fork().clone()).opened_birth()?,
        ).await
    }

    /// The fold of the registered image that the next child seat will open.
    pub async fn folded_fork_birth(&self, birth: &RegisteredForkBirth) -> Result<Arc<rtdb_fold_persisted::history::DbHead>> {
        Ok(Arc::clone(&self.opened_fork_birth(birth).await?.transactions.head().meta))
    }

    /// The armings live in the registered image, under every erase the lineage chain has acknowledged: what a child that
    /// continues its parent owns at birth.
    pub async fn folded_birth_deadlines(
        &self, birth: &RegisteredForkBirth,
    ) -> Result<rtdb_history::row_deadline::armings::WrittenArmings> {
        self.live_armings(&self.opened_fork_birth(birth).await?).await
    }

    /// [`Self::folded_birth_deadlines`] for a child born on an `Imported` root, whose files already leave out every erase
    /// that the root owes.
    pub async fn imported_birth_deadlines(
        &self, imported: &rtdb_fold_persisted::durable_roots::ImportedRoot,
    ) -> Result<rtdb_history::row_deadline::armings::WrittenArmings> {
        self.live_armings(&rtdb_tx::replay::Committed::from_cold(
            self.options.database, &self.catalogs, self.options.adapter_receipt_retention, &ColdRoot::Imported(imported.clone()).opened_birth()?,
        ).await?).await
    }

    async fn live_armings(
        &self, opened: &rtdb_tx::replay::Committed,
    ) -> Result<rtdb_history::row_deadline::armings::WrittenArmings> {
        let head = opened.transactions.head();
        self.erasure_reader.refresh(self.chain_of(head.meta.descent()), rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await?;
        rtdb_fold_persisted::persisted::folded_row_deadlines(
            &self.erasure().masked(head)?, &self.buffers, &self.options.memory, head.cut(),
        ).await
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

/// The instant series of `meta` that `filter` admits, under the masks of `head` and without a unit that an erase closed.
fn filtered_series(
    head: &rtdb_fold_persisted::head::HeadState, meta: &rtdb_fold_persisted::history::DbHead, filter: &ForkScopeFilter,
) -> Result<rtdb_fold_persisted::history::InstantSeriesManifest> {
    let closed = head.snapshot().lineage_erasures().closed_units()
        .map(rtdb_value::key_id::KeyId).collect();
    let mut series = meta.instant_series().rewrite_excluding(&closed)?;
    series.series.retain(|key, _| filter.admits(&key.table, &key.place, &key.series_id));
    series.events.retain(|_, edits| {
        edits.retain(|(_, edit)| filter.admits(&edit.table.table_ref(), &edit.place, &edit.series_id));
        !edits.is_empty()
    });
    // A mark ends the feeds of its table that began before the erase. No reader followed the child before its birth.
    series.erased.clear();
    Ok(series)
}

/// The fold that a filtered child is born with: that of its parent, with the census and the series of the selected rows.
fn filtered_meta(
    meta: rtdb_fold_persisted::history::DbHead,
    (census, birth_census): (rtdb_fold_persisted::census::CensusFold, rtdb_fold_persisted::census::FilteredBirthCensus),
    series: rtdb_fold_persisted::history::InstantSeriesManifest, witnessed_floor: Option<Timestamp>,
) -> rtdb_fold_persisted::history::DbHead {
    // The child has the entries of its rows as far as the parent has them.
    let whole = meta.index_rows_whole();
    let meta = meta.with_census_fold(census).with_filtered_birth_census(birth_census).with_index_rows(whole).with_instant_series(series);
    match witnessed_floor {
        Some(floor) => meta.witnessed(floor),
        None => meta,
    }
}

fn filter_overtaken() -> Anomaly {
    Anomaly::from_code(crate::errors::ROOT_OVERTAKEN,
        "Erase ledger entries kept landing while the filtered fork was written; the fork runs again later")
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
    #[allow(clippy::too_many_arguments)]
    pub async fn filtered_birth(
        &mut self, child: Uuid, origin: &ChildBasis, window: Duration, filter: &ForkScopeFilter, cut: Cut,
        staging: Option<&WritingForkStaging>, terms: BirthTerms,
    ) -> Result<ColdImage> {
        use rtdb_fold_persisted::catalog::roots::open_fork;

        filter.check()?;
        let registered = origin.registered(self.database.store.as_ref(), child).await?;
        let window = rtdb_fold_persisted::durable_roots::birth_window(window)?;
        let fork = origin.fork(origin.cut(), window, terms);
        let (parent_root, _) = registered.image(self.database.store.as_ref()).await?;
        // This root can be older than the one that the database is open from. So the masks have to be right for it too: a ledger
        // whose marker does not admit it is read whole.
        self.database.leave_settled_rows(&parent_root.decode()?).await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        let (head, resolved) = open_fork(child, registered, fork.as_of(), origin.exact(), fork.valid_time(), fork.birth_time, &self.database.catalogs).await?;
        check_filtered_cut(fork.parent, head.meta.inherited_birth_version(), resolved)?;
        if cut != resolved {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FORK_POSITION, "The filter must match the recorded parent cut"));
        }
        // The parent's retained counts are selected with its rows, or the filter is refused before anything is kept for it.
        let meta = head.meta.admitting(filter)?;
        let head = head.with_meta(Arc::new(meta));
        // Custody is permanent. Reject an already closed or foreign attempt
        // before acquiring it. Uploads still check for a later closure.
        if let Some(attempt) = staging {
            attempt.ensure_open_for(child).await?;
        }
        if fork_w29_step::owes_staging(staging.is_some(), self.database.options.reclaim.erase_retirement_windows().is_some()) {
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
        filter: &ForkScopeFilter, cut: Cut, staging: Option<&WritingForkStaging>,
    ) -> Result<ColdImage> {
        // The freshly materialized files stand at the version of the root, which the child's own line follows. The batch
        // times they hold keep the versions of the parent, all at or below it.
        let birth_version = fork.frontier;
        let (units, tag) = self.birth_uploads(child, staging);
        let own_through = step::materialized_through(head.meta.fork_caps().iter().map(|cap| cap.at).max(), birth_version.0);
        let mut written = 0;
        let root = loop {
            written = fork_w29_step::next_write(written, super::flush::DROP_ATTEMPTS).ok_or_else(filter_overtaken)?;
            let read = self.database.erasure_reader.require_reading()?;
            let head = self.database.erasure().masked(&head)?;
            let memory = &self.database.catalogs.memory;
            let meta = head.meta.materialized_through(own_through);
            let series = filtered_series(&head, &meta, filter)?;
            let labels = rtdb_fold_persisted::persisted::SelectedLabels::of_series(head.snapshot().lineage_keys(), &series, memory)?;
            let mut birth_census = census::MaterializedCensus::new(&meta, cut);
            let projection = Projection { buffers: &self.database.buffers, memory, units: &units, tag: &tag };
            let rebuilt = projection.rebuild(&head, Selection::Filter(filter, &mut birth_census, labels), birth_version, cut).await?;
            let meta = filtered_meta(meta, birth_census.finish(fork.birth_time)?, series, fork.witnessed_floor);
            let (root, _) = rebuilt.write(self.database.catalogs(), &meta, rtdb_value::coord::Lsn(fork.at), child).await?;
            // An overtaken attempt leaves birth claims for collection even after staging closes.
            if self.database.erasure_work().masking_current(read.mark()).await? { break root; }
        };
        let (filter_digest, sealed_filter) = self.database.options.record_keys.stage_fork_filter(child, &fork, filter).await?;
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
        _staging: Option<&WritingForkStaging>, terms: BirthTerms,
    ) -> Result<ColdImage> {
        let _registered = origin.registered(self.database.store.as_ref(), child).await?;
        let window = rtdb_fold_persisted::durable_roots::birth_window(window)?;
        let fork = origin.fork(origin.cut(), window, terms);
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
            self.database.flush_writer().flush_down(writer_epoch).await?;
            if !self.database.require_prefix()?.transactions.head().live().last_writes().is_empty() {
                return Err(Anomaly::from_code(crate::errors::RETAINED_ROOT, "Rows remain unflushed at the head"));
            }
            // A definition or control record since the newest root is in no root until one is cut through it.
            self.database.flush_writer().publish_catalog(writer_epoch).await?;
        }
        let state = self.database.require_prefix()?;
        let (through, root) = state.root_history.newest_covered(at.map(|lsn| lsn.0)).ok_or_else(basis_retired)?;
        let registered = self.registered_root(RootLsn(through), root).await?;
        let publish = match state.newest_root().map(|entry| &entry.root_publish) {
            Some(publish) if step::is_publication_of(publish.through.0, &publish.root, through, &root) => publish.clone(),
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
        let state = self.database.require_prefix()?;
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
            let (publish, cap) = self.local_fork_point(time).await?;
            let meta = &self.database.require_prefix()?.transactions.head().meta;
            Ok(PinnedRoot { at: publish.through.0, frontier: publish.frontier, root: publish.root, cap, depth: step::reported_depth(meta.fork_depth()), window: meta.readable_window() })
        }).await
    }

    async fn local_fork_point(&mut self, time: Timestamp) -> Result<(RootPublish, Option<Timestamp>)> {
        self.database.refresh().await?;
        let state = self.database.require_prefix()?;
        let frontier = state.stream.version(state.head)?;
        let (root, publish) = self.local_retained_root_covering(frontier).await?;
        let ForkSelection { cap, .. } = self.fork_cut(root, ForkFrom::AsOf(time), Some(frontier)).await?;
        Ok((publish, cap))
    }

    /// Appends `ForkMaterialized` once the live head's files need no cap or parent any more
    /// ([`HeadState::settlement`](rtdb_fold_persisted::HeadState::settlement)): the database has rewritten what its caps
    /// named, and its reads have nothing left to skip. Answers whether any such file remains.
    pub async fn settle_fork_caps(&mut self) -> Result<bool> {
        Box::pin(async move {
            let writer_epoch = self.database.settled_prefix()?.authority;
            match self.database.require_prefix()?.transactions.head().settlement().await? {
                Settlement::Free => Ok(false),
                Settlement::Waiting => Ok(true),
                Settlement::Settled(settled) => {
                    self.database.writes().append_sections(writer_epoch, settled.record()?).await?;
                    Ok(false)
                }
            }
        }).await
    }
}

impl<'a> ForkHistory<'a> {
    /// The system times a fork or restore of this database may be taken at, through its head, from its
    /// history floor: a fork earlier than it would claim history its files no longer hold.
    /// Reads the folded head and its batch times, with no flush and no hold.
    pub async fn restorable_range(&self) -> Result<RestorableRange> {
        let head = self.database.require_prefix()?.transactions.head().clone();
        Ok(rtdb_fold_persisted::persisted::history::restorable_range(&head, head.catalog().fold().read_floor()))
    }

    /// The floor a keeper witness permits a parked collector to publish.
    pub async fn retention_floor(&self, witnessed: Option<rtdb_value::lapse::WitnessedLower>) -> Result<RestorableFloor> {
        let head = self.database.require_prefix()?.transactions.head();
        self.project_floor(head.cut().system_time, head.meta.readable_window(), witnessed).await
    }

    pub(super) async fn project_floor(
        &self, through: Timestamp, window: Duration, witnessed: Option<rtdb_value::lapse::WitnessedLower>,
    ) -> Result<RestorableFloor> {
        let after = self.database.history_lane(through, window).await?;
        let snapshot = self.retention_snapshot()?;
        let lane = snapshot.lane(after).await?;
        snapshot.project(through, window, witnessed, lane).await
    }

    pub(super) fn retention_snapshot(&self) -> Result<RetentionSnapshot> {
        let state = self.database.require_prefix()?;
        Ok(RetentionSnapshot {
            head: state.transactions.head().clone(),
            buffers: Arc::clone(&self.database.buffers),
            stream: state.stream,
            end: state.head,
            fence: self.database.suspension_fence(),
        })
    }
}

impl RetentionSnapshot {
    /// Later batches extend the same time index. Holds and restore links can
    /// change the selected version even when the frozen catalog is unchanged.
    pub(super) fn still_applies(&self, database: &WriterCore) -> bool {
        let Ok(state) = database.require_prefix() else { return false };
        let current = &state.transactions.head().meta;
        let prior = &self.head.meta;
        holds_stand(Frozen {
            same_log: state.stream == self.stream && current.placed() == prior.placed()
                && current.inherited_birth_version() == prior.inherited_birth_version(),
            end: self.end.0,
            now: state.head.0,
            same_line: current.restore_links().eq(prior.restore_links()),
            same_window: current.readable_window() == prior.readable_window(),
            same_raise: current.raised_floor() == prior.raised_floor(),
            same_fence: database.suspension_fence() == self.fence,
            same_pins: current.live_pins(None).eq(prior.live_pins(None)),
            same_scoped: current.live_scoped_hold_floor(None) == prior.live_scoped_hold_floor(None),
            same_forks: current.fork_pins().eq(prior.fork_pins()),
        })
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
    /// A repeat keeps the edge and adds the root it reads. Where an earlier attempt had the birth admitted, it takes the root
    /// of that attempt ([`RegisteredRetainedRoot::of_unfinished_birth`]). A caller that may retry names a position: the head is
    /// another cut on another day, and the register refuses that one.
    /// The child's basis names the checkpoint the chosen root's object carries ([`ChildBasis`]).
    /// Refuses as [`Forks::cold_fork_point`] does, and [`crate::errors::FORK_UNCHECKED`] when the chosen root's object is
    /// uncheckpointed.
    pub async fn fork_root(&mut self, child: Uuid, from: ForkFrom) -> Result<ChildBasis> {
        Box::pin(async move {
            let admitted = RegisteredRetainedRoot::of_unfinished_birth(self.database.store.as_ref(), self.database.options.database, child).await?;
            let rolled = match self.database.seat_lifecycle().roll().await? {
                super::seat::Roll::InPlace(end) => Some(end),
                super::seat::Roll::NotDue | super::seat::Roll::Resumed(_) | super::seat::Roll::Fenced => None,
                super::seat::Roll::Lost => return Err(rtdb_log::no_writer()),
            };
            self.database.refresh().await?;
            self.database.authority()?;
            let valid_time = from.valid_time();
            let from = match (from, rolled) {
                (ForkFrom::Head | ForkFrom::Bitemporal { system_time: None, position: None, .. }, Some(end)) if admitted.is_none() => {
                    ForkFrom::Position(self.database.require_prefix()?.stream.version(end)?.0)
                }
                (from, _) => from,
            };
            self.fork_reaching(child, from, valid_time, admitted).await
        }).await
    }

    /// The basis of `child` over the root on which its birth was `admitted`, else over one that reaches the head.
    async fn fork_reaching(
        &mut self, child: Uuid, from: ForkFrom, valid_time: Option<Timestamp>, admitted: Option<RegisteredRetainedRoot>,
    ) -> Result<ChildBasis> {
        Box::pin(async move {
            let depth = child_depth(&self.database.require_prefix()?.transactions.head().meta)?;
            let state = self.database.require_prefix()?;
            let frontier = state.stream.version(state.head)?;
            let reaching = state.newest_root().map(|record| &record.root_publish)
                .filter(|publish| publish.covers_version(frontier) && state.root_history.covers((publish.through.0, publish.root)));
            let registered = match (admitted, reaching) {
                (Some(admitted), _) => admitted,
                (None, Some(publish)) => self.registered_root(publish.through, publish.root).await?,
                (None, None) => self.local_retained_root_covering(frontier).await?.0,
            };
            let (at, root) = registered.identity();
            let parent_witnessed = self.database.require_prefix()?.transactions.head().meta.witnessed_lo();
            let PinnedFork { owner, frontier, parent, owed, selection: ForkSelection { cap, exact, window, .. } } = self.open_pinned_fork(registered, child, from, Some(frontier)).await?;
            let witnessed = self.database.keeper_time().await?;
            let birth_time = witnessed.upper();
            let witnessed_floor = inherited_bound(parent_witnessed, Some(witnessed.lower()));
            let exact = exact.map(|(version, time)| ExactFork { version, time, valid_time });
            Ok(ChildBasis { child, owner, point: PinnedRoot { at: at.0, frontier, root, cap, depth, window }, parent, exact, birth_time, witnessed_floor, owed })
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
    pub async fn fork_cold(
        &mut self, child: Uuid, from: ForkFrom, window: Duration, terms: BirthTerms,
    ) -> Result<(ColdImage, RootBasis)> {
        let window = rtdb_fold_persisted::durable_roots::birth_window(window)?;
        let basis = self.cold_fork_point(child, from).await?;
        Ok((self.shared_birth(child, &basis, window, None, terms).await?, basis.basis()))
    }

    /// The root object that the checkpoint of the lost database names.
    async fn lost_image(&self, durable: &Checkpoint) -> Result<ColdImage> {
        let image = rtdb_fold_persisted::durable_roots::object_at(self.database.store.as_ref(), self.database.options.database, durable.through, rtdb_fold_persisted::durable_roots::RootNamed::Checkpoint(&durable.reference())).await?;
        if root_digest(&image.root) != durable.root || image.chain() != durable.chain || image.last_masking != durable.last_masking {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The lost database's root object is not the root its checkpoint names"));
        }
        Ok(image)
    }

    /// Inherits the lost database's newest authenticated checkpoint at its durable cut. It opens an edge to `child`, which
    /// the caller closes once the child has its head, and for which it armed a due item first. Where an earlier attempt had the
    /// birth admitted on another root of the same version, the successor inherits that one. A root of another version is no
    /// such root, and the register refuses the newest.
    pub async fn fork_lost(
        &mut self, lost: &rtdb_log::DatabaseLog, durable: &Checkpoint, child: Uuid, birth_time: Timestamp, custody_edep: Option<u64>,
        terms: BirthTerms,
    ) -> Result<(ColdImage, RootBasis)> {
        Box::pin(async move {
            if !step::is_lost_parent(durable.db.db.0, lost.database().as_u128(), self.database.options.database.as_u128()) {
                return Err(Anomaly::from_code(crate::errors::FORK_PARENT, "A loss successor inherits another database's root"));
            }
            let image = self.lost_image(durable).await?;
            let ColdRoot::Root(root) = image.decode()? else { return Err(unrooted()) };
            let (mut image, mut durable) = (image, durable.clone());
            let mut registered = RegisteredRetainedRoot::require_published(
                self.database.store.as_ref(), self.database.options.database, durable.through, root.root_publish.root,
            ).await?;
            if let Some(admitted) = RegisteredRetainedRoot::of_unfinished_birth(self.database.store.as_ref(), self.database.options.database, child).await? {
                let (held, source) = admitted.image(self.database.store.as_ref()).await?;
                if source.root_publish.frontier == root.root_publish.frontier {
                    (registered, durable, image) = (admitted, checkpoint(held.clone())?, held);
                }
            }
            let (point, PinnedFork { owner, owed, .. }) = self.fork_over(registered, &image, child, ForkFrom::Head).await?;
            let witnessed = rtdb_log::KeeperTime::new(lost).witness().await?;
            let basis = ChildBasis {
                child, owner, point, parent: durable, exact: None, birth_time, witnessed_floor: Some(witnessed.lower()), owed,
            };
            basis.registered(self.database.store.as_ref(), child).await?;
            // The successor continues the lost database's history, so it keeps its window.
            let cold = basis.child_root(ForkCut::DeclaredLoss { lost: self.database.options.database, inherited: None }, point.window, terms)?.with_birth_custody_edep(custody_edep)?;
            rtdb_fold_persisted::durable_roots::put_birth_root(
                self.database.store.as_ref(), child, &cold, Some(witnessed),
            ).await?;
            Ok((cold, basis.basis()))
        }).await
    }

    /// [`Forks::fork_cold`] up to the child's root: the edge and the point over this parked database's newest
    /// root, whose window the creator can use to choose the child's window before calling [`Forks::shared_birth`].
    /// Refuses `rtdb/fork-unrooted` for a database with no root of its own, [`crate::errors::FORK_UNCHECKED`] when that root is a
    /// uncheckpointed, and `rtdb/history-window` for a cut below its [`ForkHistory::restorable_range`].
    pub async fn cold_fork_point(&mut self, child: Uuid, from: ForkFrom) -> Result<ChildBasis> {
        Box::pin(async move {
            let (store, database) = (self.database.store.as_ref(), self.database.options.database);
            let registered = match RegisteredRetainedRoot::of_unfinished_birth(store, database, child).await? {
                Some(admitted) => admitted,
                None => RegisteredRetainedRoot::newest_published(store, database).await?.ok_or_else(unrooted)?,
            };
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
        let depth = step::child_depth(root.depth)
            .ok_or_else(rtdb_fold_persisted::history::fork_depth_overflow)?;
        let point = (root.root_publish.through.0, root.root_publish.root);
        let pinned = self.open_pinned_fork(registered, child, from, None).await?;
        let ForkSelection { cap, window, .. } = pinned.selection;
        Ok((PinnedRoot { at: point.0, frontier: pinned.frontier, root: point.1, cap, depth, window }, pinned))
    }

    async fn open_pinned_fork(
        &mut self, registered: RegisteredRetainedRoot, child: Uuid, from: ForkFrom, ceiling: Option<Version>,
    ) -> Result<PinnedFork> {
        let (_, source) = registered.image(self.database.store.as_ref()).await?;
        let now = self.database.stored_now().await?;
        let (owner, registered) = registered.pin_fork(self.database.store.as_ref(), child, now.0).await?;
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
        Ok(PinnedFork { owner, frontier: source.root_publish.frontier, parent, owed, selection })
    }

    /// Resolve a past position to an exact cut even when it shares its timestamp with the head.
    async fn fork_cut(
        &self, registered: RegisteredRetainedRoot, from: ForkFrom, ceiling: Option<Version>,
    ) -> Result<ForkSelection> {
        let (request, asserted_time) = basis_request(from);
        let database = registered.database();
        let (head, publication, opened) = rtdb_fold_persisted::catalog::roots::open_fork_basis(
            registered, request, ceiling, &self.database.catalogs,
        ).await?;
        let version = opened.cut().version();
        let time = opened.recorded_time().unwrap_or(Timestamp::MIN);
        if !step::time_agrees(asserted_time.map(|asserted| asserted.0), time.0) {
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

/// The basis that a fork reads its parent at, and the time that the caller says the basis has.
fn basis_request(from: ForkFrom) -> (BasisRequest, Option<Timestamp>) {
    match from {
        ForkFrom::Head => (BasisRequest::Head, None),
        ForkFrom::AsOf(time) => (BasisRequest::AsOf(time), None),
        ForkFrom::Position(position) => (BasisRequest::Exact(Version(position)), None),
        ForkFrom::Exact { position, time } => (BasisRequest::Exact(Version(position)), Some(time)),
        ForkFrom::Bitemporal { system_time, position, .. } => {
            let (cut, asserted) = step::bitemporal_cut(system_time.map(|time| time.0), position);
            (cut.into(), asserted.map(Timestamp))
        }
    }
}

impl From<CutRequest> for BasisRequest {
    fn from(cut: CutRequest) -> Self {
        match cut {
            CutRequest::Head => Self::Head,
            CutRequest::AsOf(time) => Self::AsOf(Timestamp(time)),
            CutRequest::Exact(version) => Self::Exact(Version(version)),
        }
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
    step::child_depth(meta.fork_depth())
        .ok_or_else(rtdb_fold_persisted::history::fork_depth_overflow)
}

/// What a fork or restore at a system time pins: the root published at the log position `at`, which covers the version
/// `frontier` and whose top-page digest is `root`, read as of
/// `cap` when the time is below the root's head. `depth` is the child's: the parent's plus one. `window` is the
/// parent's history window in effect, from which the child's creator resolves the child's.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PinnedRoot {
    pub at: u64,
    pub frontier: Version,
    pub root: [u8; 32],
    pub cap: Option<Timestamp>,
    pub depth: u32,
    pub window: Duration,
}

fn unrooted() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_UNROOTED, "A database forks once it has a root of its own")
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
        let image = parent.forks().shared_birth(CHILD, &basis, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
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
        let forked = parent.forks().shared_birth(CHILD, &basis, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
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

        // The clock is past the valid-time cap. The receipts below the cut still answer for their keys.
        let decided = child.head().cut();
        let _ = child.apply_transaction(&put_with_valid(1, 1, "inside", 50, 150)).await;
        assert_eq!(child.head().cut(), decided, "a key the parent decided at or below the cut is not decided again");
    }

    /// The parent's census at its root counts what it wrote after the cut, so a capped child replaces it before its
    /// first commit folds over it.
    #[tokio::test]
    async fn a_capped_fork_counts_its_own_rows_after_it_writes_and_reopens() {
        const CONTROL: Uuid = Uuid::from_u128(0x0c0);
        let cell = Cell::new();
        cell.create(DATABASE).await;
        cell.create(CONTROL).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        // The control writes only what the child inherits, then what the child writes.
        let mut control = cell.writer(CONTROL, 1).await;
        let counted = |db: &WriterCore| db.head().meta.census_aggregate().ungrouped().values();

        cell.at(100);
        let first = parent.apply_transaction(&put_with_valid(1, 1, "kept", 0, 1000)).await.unwrap();
        control.apply_transaction(&put_with_valid(1, 1, "kept", 0, 1000)).await.unwrap();
        let inherited = counted(&control);
        cell.at(200);
        parent.apply_transaction(&put_with_valid(2, 1, "longer than the inherited row", 0, 1000)).await.unwrap();
        parent.apply_transaction(&put_with_valid(3, 2, "written after the cut", 0, 1000)).await.unwrap();

        let basis = parent.forks().fork_root(CHILD, ForkFrom::Position(first.basis.position())).await.unwrap();
        let forked = parent.forks().shared_birth(CHILD, &basis, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
        put_birth_root(cell.store.as_ref(), CHILD, &forked, None).await.unwrap();
        cell.logs.observer(CHILD).adopt_fork(forked.root, basis.basis()).await.unwrap();
        let unwritten = cell.reader(CHILD).await;
        assert_eq!(unwritten.recorded_census(None).await.unwrap().ungrouped().values(), inherited);

        cell.at(300);
        let mut child = cell.writer(CHILD, 1).await;
        assert_eq!(counted(&child), inherited, "the genesis installs the census of the cut");
        child.apply_transaction(&put_with_valid(4, 3, "the child's", 0, 1000)).await.unwrap();
        control.apply_transaction(&put_with_valid(4, 3, "the child's", 0, 1000)).await.unwrap();
        let expected = counted(&control);
        assert_eq!(counted(&child), expected);
        assert_eq!(child.recorded_census(None).await.unwrap().ungrouped().values(), expected);

        let replayed = cell.reader(CHILD).await;
        assert_eq!(counted(&replayed), expected, "replay from the birth root loads the persisted census");
        child.flush_writer().flush().await.unwrap();
        let rooted = cell.reader(CHILD).await;
        assert_eq!(rooted.recorded_census(None).await.unwrap().ungrouped().values(), expected);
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
        let forked = parent.forks().shared_birth(CHILD, &basis, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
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
