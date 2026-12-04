//! Retained roots and sharing forks (SPEC §5.7, §5.9).
//!
//! A child pins its basis by content: its birth root names the parent root, and the child's first record, `Forked`,
//! repeats it, so the child never needs the parent's log to have kept `Fork`.
//! The parent folds each `Fork` into a pin and registers the pinned root with the domain's collector, until a
//! `ForkReleased` drops it once the child has a registered root of its own or has been disposed.
//! A child's head is adopted on Logkeeper's `RootBasis::Fork { parent, cap }` (IDEAL §0.2), where `parent` is the
//! checkpoint of the parent root object the child inherits and `cap` its `through` ([`ForkOrigin`]).
//! The child's log starts a fresh chain there, seeded by `fork_chain(parent, cap)`, and reads nothing of the parent's
//! segments; the child's log positions are its fold's positions from the cap on.
//! The child inherits the newest root of its parent's that reaches its cut, read as of the cut: a parked parent's root
//! is that root itself, while an awake parent's is a flush root at or above it.

use std::{collections::BTreeSet, time::Duration};

use bytes::Bytes;
use rtdb_format::db_log::Record;
use rtdb_index::fold_meta::{FoldMetaEffect, PinnedRoot};
use rtdb_lineage::{Digest, LineageDbId};
use logkeeper_contract::{Checkpoint, Head, HeadVersion, Refusal, RootBasis, Versioned, WriteResult, root_digest};
use rtdb_log::{DatabaseLog, fork_child};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp, kernel::RootPublish};
use uuid::Uuid;

use super::{Lsn, MultiDatabase, WriterEpoch, flush::Trigger};
use super::roots::{ColdImage, ColdRoot, ForkCut, ForkRoot, RootRef};
use crate::domain::RegisteredPin;

/// What a fork child is born on: the point it inherits, and `parent`, the checkpoint of the parent root object holding
/// that point's publication, which the child's `RootBasis::Fork` names, capped at its `through`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkOrigin {
    pub point: ForkPoint,
    pub parent: Checkpoint,
}

impl ForkOrigin {
    /// The basis the child's head is adopted on.
    pub fn basis(&self) -> RootBasis {
        RootBasis::Fork { parent: Box::new(self.parent.clone()), cap: self.parent.through }
    }

    /// The `Cold` head a fork child is born with: `Cold { ForkRoot(root, cut, depth, window) }` on [`Self::basis`]
    /// (IDEAL §7 step 3). `window` is the child's from its first cut, which its creator resolved from the parent's
    /// [`ForkPoint::window`] and the child's tier; refuses `rtdb.multi/history-window` for a zero window or one past
    /// [`rtdb_index::fold_meta::MAX_HISTORY_WINDOW`].
    /// Its creator writes it as the child's root object with [`super::roots::put_birth_root`] before [`adopt_child`]
    /// creates the head.
    pub fn cold(&self, window: Duration) -> Result<ColdImage> {
        let cut = self.point.cap.map_or(ForkCut::Head, ForkCut::AsOf);
        self.child_root(cut, super::roots::birth_window(window)?)
    }

    fn child_root(&self, cut: ForkCut, window: Duration) -> Result<ColdImage> {
        let parent = Uuid::from_u128(self.parent.db.db.0);
        let point = &self.point;
        ColdImage::of(&ColdRoot::Fork(ForkRoot { parent, at: point.at, root: point.root, cut, depth: point.depth, window }), self.basis())
    }
}

/// Creates `child`'s head, `Cold` with root bytes `root` on `basis`, a fork's ([`ForkOrigin::basis`]) or a declared-loss
/// successor's: at the cap, on the chain `fork_chain` seeds there, at version one, since the child is a new database id.
/// `child` is the child's log, as its creator opened it.
pub async fn adopt_child(child: &DatabaseLog, root: Bytes, basis: RootBasis) -> WriteResult<Versioned<Head>> {
    let RootBasis::Fork { parent, cap } = &basis else { return Err(Refusal::InvalidBasis.into()) };
    let (through, chain, last_masking) = fork_child(parent, *cap);
    child.heads.adopt(&child.db, root, through, chain, basis.clone(), last_masking, HeadVersion(0)).await
}

/// Closes the edge from `parent` to `child` once the child's own pin or its abort has settled the fork, from `parent`'s
/// lineage manifest alone: no writer of `parent` takes part, and a parked parent stays parked. The edge is the only thing
/// that held the roots it names, so a collection of `parent` follows; one that fails is retried by the next.
pub async fn close_fork_edge(storage: &crate::DomainStorage, parent: Uuid, child: Uuid) -> Result<()> {
    crate::domain::close_edge(storage.buffers().object_store().as_ref(), parent, child).await?;
    if let Err(error) = storage.collect(parent).await {
        tracing::warn!(database = %parent, code = %error.code, "Could not collect after a fork edge closed");
    }
    Ok(())
}

pub struct Forks<'a> {
    pub(super) database: &'a mut MultiDatabase,
}

impl MultiDatabase {
    pub fn forks(&mut self) -> Forks<'_> {
        Forks { database: self }
    }
}

pub struct ForkHistory<'a> {
    pub(super) database: &'a MultiDatabase,
}

impl MultiDatabase {
    pub fn fork_history(&self) -> ForkHistory<'_> {
        ForkHistory { database: self }
    }
}

impl Forks<'_> {
    /// The newest published root at or before `at` (the head, flushed, when `None`) that is still retained, and its
    /// top-page digest. Nothing holds it: a fork holds the root it reads through its edge.
    pub async fn retained_root(&mut self, at: Option<u64>) -> Result<(u64, Digest)> {
        Box::pin(async move {
            self.database.refresh().await?;
            let writer_epoch = self.database.authority()?;
            if at.is_none() {
                while self.database.flush_as(writer_epoch, Trigger::Park).await?.is_some() {}
                if !self.database.state().transactions.head().live().last_writes().is_empty() {
                    return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/retained-root", "Rows remain unflushed at the head"));
                }
                // A definition or control record since the newest root is in no root until one is cut through it.
                self.database.publish_catalog(writer_epoch).await?;
            }
            let (_, through, root) = self.database.fork_history().newest_retained_publish(at).ok_or_else(basis_retired)?;
            Ok((through, root))
        }).await
    }

    /// Where a fork or restore at system time `time` starts: the newest root, flushed and published through the head
    /// and held as [`Forks::retained_root`] holds it, read as of `time` when `time` is below the root's head.
    /// A restore reads it to find the root it goes back over. Refuses `rtdb/history-window` below
    /// [`ForkHistory::restorable_range`].
    pub async fn fork_point(&mut self, time: Timestamp) -> Result<ForkPoint> {
        Box::pin(async move {
            let from = self.database.fork_history().restorable_range().await?.from;
            if time < from {
                return Err(before_history(from));
            }
            let (at, root) = self.retained_root(None).await?;
            let head = self.database.state().transactions.head();
            if head.cut().basis.position() > at {
                return Err(Anomaly::fault("rtdb/fork-root-behind", "The fork's root does not reach the head it was cut through"));
            }
            let through = head.meta.head().system_time;
            // A restore reads a point and forks nothing: `cold_fork_point` is where the depth is refused.
            let depth = head.meta.lineage().fork_depth().saturating_add(1);
            let window = head.meta.retention().readable_window();
            Ok(ForkPoint { at, root, cap: (time < through).then_some(time), depth, window })
        }).await
    }

    /// Once no current file is a fork ancestor's under a cap any more, appends `ForkMaterialized` for the highest such
    /// cap: the child has rewritten what its caps named, and its reads have nothing left to skip. Answers whether any capped
    /// file remains.
    pub async fn settle_fork_caps(&mut self) -> Result<bool> {
        Box::pin(async move {
            let Some(at) = self.database.state().transactions.head().meta.lineage().fork_caps().iter().map(|cap| cap.at).max() else { return Ok(false) };
            let writer_epoch = self.database.authority()?;
            let catalog = std::sync::Arc::clone(&self.database.state().transactions.head().catalog);
            if rtdb_maintenance::capped_files_remain(&catalog, at).await? {
                return Ok(true);
            }
            self.database.append_control(writer_epoch, Record::ForkMaterialized { at }).await?;
            Ok(false)
        }).await
    }

    /// Pins the root at `at` for `child` and appends `Fork`; a repeat for the same child returns its first pin.
    pub async fn fork(&mut self, child: LineageDbId, at: u64) -> Result<(u64, Digest)> {
        Box::pin(async move {
            self.database.refresh().await?;
            let writer_epoch = self.database.authority()?;
            if crate::domain::disposed(self.database.store.as_ref(), child.0).await? {
                return Err(Anomaly::incorrect("rtdb/fork-child-disposed", "The fork child has been disposed"));
            }
            if let Some(pin) = self.database.state().transactions.head().meta.retention().fork_pin(child.0.as_bytes()) {
                return if pin.at == at { Ok((pin.at, pin.root)) } else { Err(fork_conflict()) };
            }
            let (through, root) = match self.database.fork_history().newest_retained_publish(Some(at)) {
                Some((_, through, root)) if through == at => (through, root),
                _ => return Err(basis_retired()),
            };
            // A full pin budget refuses `Busy` here, rather than wedge every replay on a record that cannot fold.
            let pin = PinnedRoot { at: through, root };
            self.database.state().transactions.head().meta.apply(FoldMetaEffect::ForkPinned { child: child.0.into_bytes(), pin })?;
            self.database.append_control(writer_epoch, Record::Fork { child: child.0, at: through, root }).await?;
            self.database.register_roots(writer_epoch, None).await?;
            Ok((through, root))
        }).await
    }

    /// Appends `ForkReleased` for every pinned child that has a registered root of its own or has been disposed: the
    /// child's own roots then reach what it inherited, or nothing needs it, so the pin need not keep the parent root.
    pub(super) async fn release_forks(&mut self, writer_epoch: WriterEpoch) -> Result<()> {
        let children: Vec<Uuid> = self.database.state().transactions.head().meta.retention().fork_pins().map(|(child, _)| Uuid::from_bytes(child)).collect();
        let mut released = false;
        for child in children {
            let store = self.database.store.as_ref();
            if crate::domain::disposed(store, child).await? || crate::domain::has_registered_root(store, child).await? {
                self.database.append_control(writer_epoch, Record::ForkReleased { child }).await?;
                released = true;
            }
        }
        if released {
            self.database.register_roots(writer_epoch, None).await?;
            self.database.collect_or_warn().await;
        }
        Ok(())
    }
}

impl<'a> ForkHistory<'a> {
    pub(super) fn newest_retained_publish(&self, at: Option<u64>) -> Option<(Lsn, u64, Digest)> {
        self.newest_retained(at).map(|(lsn, root_publish)| (lsn, root_publish.through.0, root_publish.root))
    }

    /// The newest retained `RootPublish` at or before `at`, and where it is in the log.
    fn newest_retained(&self, at: Option<u64>) -> Option<(Lsn, &'a RootPublish)> {
        let state = self.database.state();
        let fits = |through: u64| at.is_none_or(|at| through <= at);
        let retained = state.records.iter().enumerate().filter_map(|(offset, record)| match record {
            Record::RootPublish(root_publish) => Some((Lsn(state.floor.0 + offset as u64), root_publish)),
            _ => None,
        });
        let recovery = state.root_publishes.iter()
            .flat_map(|(previous, newest)| previous.iter().chain(std::iter::once(newest)))
            .map(|root_published| (root_published.at, &root_published.root_publish));
        retained.chain(recovery)
            .filter(|(lsn, root_publish)| *lsn >= state.log_floor && fits(root_publish.through.0))
            .max_by_key(|(lsn, root_publish)| (root_publish.through.0, *lsn))
    }

    /// The system times a fork or restore of this database may be taken at, through its head, from the later of its
    /// history floor and the time of its first batch at or above its store history floor: a fork earlier than either
    /// would claim history its files no longer hold.
    /// Reads the folded head and its batch times, with no flush and no hold.
    pub async fn restorable_range(&self) -> Result<RestorableRange> {
        let head = self.database.state().transactions.head().clone();
        let through = head.meta.head().system_time;
        let floor = self.database.state().store_purge_floor.max(head.meta.store().history_floor());
        let store_from = crate::head::first_batch_time_from(&head, &self.database.buffers, floor).await?.unwrap_or(through);
        Ok(RestorableRange { from: head.catalog.fold().read_floor().max(store_from), through })
    }
}

impl MultiDatabase {
    /// Registers the newest published root and every root a fork child pins with the domain's collector, and `extra`
    /// with them: a cut registers its root before appending its `RootPublish`, so no collection pass sees the root's
    /// objects unregistered. No older root is current (IDEAL §1): a read on one restarts on the newest once a file it
    /// needs has gone, and a fork holds the root it reads through its edge.
    pub(super) async fn register_roots(&self, writer_epoch: WriterEpoch, extra: Option<&RootPublish>) -> Result<()> {
        let state = self.state();
        let registered = |root_publish: &RootPublish| (root_publish.through.0, root_publish.root);
        let roots: BTreeSet<_> = state.root_publishes.iter().map(|(_, newest)| registered(&newest.root_publish)).collect();
        let pending = extra.map(registered);
        let pins = state.transactions.head().meta.retention().fork_pins()
            .map(|(child, pin)| RegisteredPin { child: Uuid::from_bytes(child), root: (pin.at, pin.root) })
            .collect();
        crate::domain::register_roots(self.store.as_ref(), self.options.database, writer_epoch.epoch, roots, pending, pins).await
    }
}

/// Where a fork cuts its parent's history: at its head, as of a system time, or through a committed position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkFrom {
    Head,
    AsOf(Timestamp),
    Position(u64),
}

impl Forks<'_> {
    /// The root a fork of `child` of this awake database inherits, cut `from` (SPEC r4 §3.3 fork step 3), with its
    /// writer: the newest retained root when it reaches the cut, else the root of a flush through the head. The parent
    /// keeps writing throughout, and nothing parks it.
    /// A writer that must roll rolls in place first ([`crate::SeatLifecycle::roll`]), since Logkeeper refuses the appends of a
    /// segment `D_SEG` old; a fork from the head then cuts the parent exactly at the end of the segment the roll fenced.
    /// The edge goes into this database's lineage manifest first, pinning its newest root by name while it is pending;
    /// then the root is chosen and recorded on the edge, which alone pins it in collection until the edge closes
    /// ([`close_fork_edge`]). A repeat keeps the edge and adds the root it reads.
    /// The child's basis names the checkpoint the chosen root's object carries ([`ForkOrigin`]).
    /// Refuses as [`Forks::cold_fork_point`] does, and [`FORK_UNCHECKPOINTED`] when the chosen root's object is
    /// a cold re-root's, which no checkpoint names.
    pub async fn fork_root(&mut self, child: Uuid, from: ForkFrom) -> Result<ForkOrigin> {
        Box::pin(async move {
            let rolled = match self.database.seat_lifecycle().roll().await? {
                super::seat::Roll::InPlace(end) => Some(end),
                super::seat::Roll::NotDue | super::seat::Roll::Fenced => None,
                super::seat::Roll::Lost => return Err(super::no_writer()),
            };
            self.database.refresh().await?;
            self.database.authority()?;
            let from = match (from, rolled) {
                (ForkFrom::Head, Some(end)) => ForkFrom::Position(self.database.state().coordinates.position(end)?),
                (from, _) => from,
            };
            let depth = child_depth(&self.database.state().transactions.head().meta)?;
            let cap = self.fork_cap(from).await?;
            let newest = self.database.fork_history().newest_retained_publish(None).map(|(_, through, root)| (through, root));
            crate::domain::open_edge(self.database.store.as_ref(), self.database.options.database, child, (self.database.clock)().0, newest).await?;
            let reaching = self.database.fork_history().newest_retained(None)
                .filter(|(_, root_publish)| cap.is_some_and(|cap| cap <= root_publish.t_through))
                .map(|(_, root_publish)| (root_publish.through.0, root_publish.root));
            let (at, root) = match reaching {
                Some(reaching) => reaching,
                None => self.retained_root(None).await?,
            };
            let (_, root_publish) = self.database.fork_history().newest_retained(Some(at))
                .filter(|(_, root_publish)| (root_publish.through.0, root_publish.root) == (at, root))
                .ok_or_else(basis_retired)?;
            let t_through = root_publish.t_through;
            crate::domain::root_edge(self.database.store.as_ref(), self.database.options.database, child, at, root).await?;
            let parent = self.root_checkpoint(self.database.state().coordinates.lsn(at)?).await?;
            let window = self.database.state().transactions.head().meta.retention().readable_window();
            Ok(ForkOrigin { point: ForkPoint { at, root, cap: cap.filter(|cap| *cap < t_through), depth, window }, parent })
        }).await
    }

    /// The checkpoint this database's root object at `through` carries: the one its flush took there.
    async fn root_checkpoint(&self, through: Lsn) -> Result<Checkpoint> {
        let image = super::roots::object_at(self.database.store.as_ref(), self.database.options.database, through).await?;
        match image.basis {
            RootBasis::Checkpoint(checkpoint) if checkpoint.root == root_digest(&image.root) => Ok(*checkpoint),
            RootBasis::Checkpoint(_) => Err(Anomaly::fault("rtdb/root-mismatch", "A root object's checkpoint names other root bytes")),
            _ => Err(Anomaly::new(AnomalyCategory::Conflict, FORK_UNCHECKPOINTED,
                "The root a fork inherits is a cold re-root's, which no checkpoint names; wake the database and fork again")),
        }
    }

    /// The `Cold` head a fork child `child` of this parked database is born with, cut `from`, on a scratch database with no
    /// writer, inheriting this database's newest root. The edge goes into this database's lineage manifest first,
    /// naming the root, and only then is the root read (IDEAL §7): a parked database's root reaches every cut at or
    /// below its head, so nothing is flushed.
    /// Its creator writes the result as the child's root object with [`super::roots::put_birth_root`] before
    /// [`adopt_child`] creates the child's head.
    /// `window` is the child's from its first cut, refused as [`ForkOrigin::cold`] refuses it before the edge opens.
    pub async fn fork_cold(&mut self, child: Uuid, from: ForkFrom, window: Duration) -> Result<(ColdImage, RootBasis)> {
        let window = super::roots::birth_window(window)?;
        let basis = self.cold_fork_point(child, from).await?;
        Ok((basis.cold(window)?, basis.basis()))
    }

    /// Writes the declared-loss successor's fork root before the cell adopts its head: it inherits, whole, the lost
    /// database's root object that `durable`, the lost database's newest checkpoint, names, and its basis is
    /// `Fork { durable, cap: durable.through }`.
    pub async fn fork_lost(&mut self, durable: &Checkpoint, child: Uuid) -> Result<(ColdImage, RootBasis)> {
        Box::pin(async move {
            if Uuid::from_u128(durable.db.db.0) != self.database.options.database {
                return Err(Anomaly::fault("rtdb/fork-parent", "A loss successor inherits another database's root"));
            }
            let image = super::roots::object_at(self.database.store.as_ref(), self.database.options.database, durable.through).await?;
            if root_digest(&image.root) != durable.root {
                return Err(Anomaly::fault("rtdb/root-mismatch", "The lost database's root object is not the root its checkpoint names"));
            }
            let ColdRoot::Root(root) = image.decode()? else { return Err(unrooted()) };
            let point = self.fork_over(root, child, ForkFrom::Head).await?;
            let basis = ForkOrigin { point, parent: durable.clone() };
            // The successor continues the lost database's history, so it keeps its window.
            let cold = basis.child_root(ForkCut::DeclaredLoss { lost: self.database.options.database }, point.window)?;
            super::roots::put_birth_root(self.database.store.as_ref(), child, &cold).await?;
            Ok((cold, basis.basis()))
        }).await
    }

    /// [`Forks::fork_cold`] up to the child's root: the edge and the point over this parked database's newest
    /// root, whose `window` is this database's, for a creator that resolves the child's window over it and then calls
    /// [`ForkOrigin::cold`].
    /// Refuses `rtdb/fork-unrooted` for a database with no root of its own, [`FORK_UNCHECKPOINTED`] when that root is a
    /// cold re-root's, `rtdb/history-window` for a cut below its [`ForkHistory::restorable_range`], and
    /// `rtdb/fork-depth` when the child would be deeper than eight forks.
    pub async fn cold_fork_point(&mut self, child: Uuid, from: ForkFrom) -> Result<ForkOrigin> {
        Box::pin(async move {
            let image = super::roots::newest_object(self.database.store.as_ref(), self.database.options.database).await?.ok_or_else(unrooted)?;
            let ColdRoot::Root(root) = image.decode()? else { return Err(unrooted()) };
            let parent = self.root_checkpoint(root.through).await?;
            let point = self.fork_over(root, child, from).await?;
            Ok(ForkOrigin { point, parent })
        }).await
    }

    /// The edge to `child` naming `root`, then `root` installed and the point cut `from` over it.
    async fn fork_over(&mut self, root: RootRef, child: Uuid, from: ForkFrom) -> Result<ForkPoint> {
        let depth = root.depth.checked_add(1).filter(|depth| *depth <= rtdb_index::fold_meta::MAX_FORK_DEPTH)
            .ok_or_else(rtdb_index::fold_meta::fork_too_deep)?;
        let point = (root.root_publish.through.0, root.root_publish.root);
        crate::domain::open_edge(self.database.store.as_ref(), self.database.options.database, child, (self.database.clock)().0, Some(point)).await?;
        crate::domain::root_edge(self.database.store.as_ref(), self.database.options.database, child, point.0, point.1).await?;
        let state = crate::replay::Committed::from_cold(self.database.options.database, &self.database.catalogs, &ColdRoot::Root(root)).await?;
        self.database.install_committed(state);
        let cap = self.fork_cap(from).await?;
        let window = self.database.state().transactions.head().meta.retention().readable_window();
        Ok(ForkPoint { at: point.0, root: point.1, cap, depth, window })
    }

    /// The system time a fork cut `from` reads its inherited root as of: none at or past the head. Refuses
    /// `rtdb/history-window` below [`ForkHistory::restorable_range`].
    async fn fork_cap(&self, from: ForkFrom) -> Result<Option<Timestamp>> {
        let head = self.database.state().transactions.head().clone();
        let time = match from {
            ForkFrom::Head => return Ok(None),
            ForkFrom::AsOf(time) => time,
            ForkFrom::Position(position) if position >= head.cut().basis.position() => return Ok(None),
            ForkFrom::Position(position) => crate::head::batch_time(&head, &self.database.buffers, position).await?,
        };
        let range = self.database.fork_history().restorable_range().await?;
        if time < range.from {
            return Err(before_history(range.from));
        }
        Ok((time < range.through).then_some(time))
    }
}

/// How many forks deep a child of a database whose fold is `meta` is.
fn child_depth(meta: &rtdb_index::fold_meta::FoldMeta) -> Result<u32> {
    meta.lineage().fork_depth().checked_add(1).filter(|depth| *depth <= rtdb_index::fold_meta::MAX_FORK_DEPTH)
        .ok_or_else(rtdb_index::fold_meta::fork_too_deep)
}

/// A fork or restore cut below `floor`, the oldest system time the database's files still hold every version from.
pub(crate) fn before_history(floor: Timestamp) -> Anomaly {
    Anomaly::incorrect("rtdb/history-window",
        format!("The cut is before the database's retained history; the earliest system time it can be cut at is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into())
}

/// What a fork or restore at a system time pins: the root published at `at`, whose top-page digest is `root`, read as of
/// `cap` when the time is below the root's head. `depth` is the child's: the parent's plus one. `window` is the
/// parent's history window in effect, from which the child's creator resolves the child's.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkPoint {
    pub at: u64,
    pub root: Digest,
    pub cap: Option<Timestamp>,
    pub depth: u32,
    pub window: Duration,
}

/// The system times a database can be forked or restored at, `from` its history floor `through` its head.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RestorableRange {
    pub from: Timestamp,
    pub through: Timestamp,
}

pub(crate) fn basis_retired() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/basis-retired", "No retained root covers the requested position")
}

/// The code of a fork whose inherited root is a cold re-root's: its basis names no checkpoint of that root, so a child
/// cannot be born on it.
pub const FORK_UNCHECKPOINTED: &str = "rtdb/fork-unchecked";

fn unrooted() -> Anomaly {
    Anomaly::unsupported("rtdb/fork-unrooted", "A database forks once it has a root of its own")
}

fn fork_conflict() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/fork-conflict", "The child was already forked at another position")
}
