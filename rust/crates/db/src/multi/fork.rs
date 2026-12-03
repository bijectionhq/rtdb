//! Retained roots and sharing forks (SPEC §5.7, §5.9).
//!
//! A child pins its basis by content: its birth root names the parent root, and the child's first record, `Forked`,
//! repeats it, so the child never needs the parent's journal to have kept `Fork`.
//! The parent folds each `Fork` into a pin and registers the pinned root with the domain's collector, until a
//! `ForkReleased` drops it once the child has a registered root of its own or has been disposed.
//! A child's log continues its parent's history: its head is adopted on Logkeeper's `RootBasis::Fork`, naming a root of
//! the parent's that Logkeeper's basis checked ([`ParentRoot`]), and continues after that root's `through`.
//! The child inherits the newest root of its parent's that reaches its cut, read as of the cut: a parked parent's root
//! is that root itself, while an awake parent's is a flush root at or above it, and the child's own records follow the
//! inherited root ([`rtdb_index::fold_meta::FoldMeta::log_offset`]).

use std::{collections::BTreeSet, time::Duration};

use bytes::Bytes;
use rtdb_format::journal::{Hold, Record};
use rtdb_index::fold_meta::{FoldMetaEffect, PinnedRoot};
use rtdb_lineage::{Digest, Inc};
use rtdb_store::ObjectStore;
use rtdb_stream_journal::log::{
    DbId, DbRef, ForkFrom as LogForkFrom, Head, HeadVersion, Log, LogResult, Predecessor, RootBasis, RootPrev, Versioned, continues,
    root_digest,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp, kernel::RootPublish};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::{Lsn, MultiDatabase, Tenure, flush::Trigger};
use super::roots::{ColdImage, ColdRoot, ForkCut, ForkRoot, RootRef, root_key};
use super::seat::{fence_certificate, log_anomaly};
use crate::domain::RegisteredPin;

/// A root of a fork's parent that Logkeeper's basis checked, at or below the root the child inherits: the `prev` a child
/// head's `RootBasis::Fork` names, with no leaves, and the parent's last masking position there.
/// The child's log continues the parent's after it, and reads nothing of the parent's segments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParentRoot {
    pub parent: DbRef,
    pub prev: RootPrev,
    pub last_masking: Lsn,
}

impl ParentRoot {
    /// The root of `parent`'s `Cold` head, which its reader checked. Refuses `rtdb/fork-not-parked` for any other head.
    pub fn parked(parent: DbRef, head: &Head) -> Result<Self> {
        let Head::Cold { root, through, chain, basis, last_masking } = head else {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/fork-not-parked", "A fork is cut from its parent's parked root"));
        };
        let prev = RootPrev { root: root_digest(root), through: *through, chain: *chain, basis: basis.clone(), leaves: Vec::new() };
        Ok(Self { parent, prev, last_masking: *last_masking })
    }

    /// The newest root `parent`'s awake `head` continues: the one the oldest segment of its chain was woken from, found
    /// by walking genesis predecessors as [`super::Won::failover`] does, each step checked against what its
    /// predecessor's writer signed. An awake parent's fork and a declared loss's successor name it, and inherit a
    /// flush root above it.
    /// Refuses `rtdb/fork-unrooted` when the walk reaches the empty birth root, and [`super::FENCE_CERTIFICATE`] when
    /// the root's basis does not admit its `through` and chain.
    // TODO(lk-fork-durable): name the inherited flush root itself, by the batch seal covering it, once Logkeeper's basis
    // can carry one.
    pub async fn continued(parent: DbRef, log: &dyn Log, head: &Head) -> Result<Self> {
        let Some(mut segment) = head.segment() else {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/fork-not-awake", "Only an awake head continues a root"));
        };
        loop {
            match &segment.genesis.predecessor {
                Predecessor::Root { digest, through, chain, basis } => {
                    basis.check(*through, chain, log.verifier()).map_err(|_| fence_certificate())?;
                    let prev = RootPrev { root: *digest, through: *through, chain: *chain, basis: basis.clone(), leaves: Vec::new() };
                    return Ok(Self { parent, prev, last_masking: segment.genesis.masking_base });
                }
                Predecessor::Empty => return Err(unrooted()),
                Predecessor::Segment { .. } => {
                    let older = log.predecessor(&segment).await.map_err(log_anomaly)?
                        .ok_or_else(|| Anomaly::fault("rtdb/genesis-missing", "A segment's predecessor has no genesis"))?;
                    if !continues(&older, &segment.genesis.predecessor, log.verifier()) {
                        return Err(Anomaly::fault("rtdb/predecessor-unsigned",
                            "A segment's recorded predecessor end is not what that predecessor's writer signed"));
                    }
                    segment = older;
                }
            }
        }
    }

    /// The basis a child cut at this root is adopted on.
    pub fn basis(&self) -> RootBasis {
        RootBasis::Fork {
            parent: self.parent.clone(),
            from: LogForkFrom::Root(Box::new(self.prev.clone())),
            cap: self.prev.through,
        }
    }

    /// Creates `child`'s head on `root`, its `ForkRoot` over this parent root: `Cold` at `prev`'s `through` and chain,
    /// on [`Self::basis`], at version one, since the child is a new database id.
    pub async fn adopt_child(&self, log: &dyn Log, child: DbId, root: Bytes) -> LogResult<Versioned> {
        log.adopt(child, root, self.prev.through, self.prev.chain, self.basis(), self.last_masking, HeadVersion(0)).await
    }

    pub(crate) fn parent_db(&self) -> Uuid {
        Uuid::from_u128(self.parent.db.0)
    }

    /// Reads the parent's root object this names and remembers it for Logkeeper's `RootFetch` ([`super::ParentRoots`]).
    async fn remember(&self, database: &MultiDatabase) -> Result<Bytes> {
        let bytes = self.object(database.store.as_ref()).await?;
        database.options.domain_storage.parent_roots().remember_root(self.parent.clone(), &self.prev, bytes.clone());
        Ok(bytes)
    }

    /// The parent's root object this names, read at its `through` and checked against the digest `prev` names.
    /// Refuses `rtdb/root-mismatch` for other bytes.
    pub(crate) async fn object(&self, store: &dyn ObjectStore) -> Result<Bytes> {
        let bytes = store.get(&root_key(self.parent_db(), self.prev.through)?).await?;
        if root_digest(&bytes) != self.prev.root {
            return Err(Anomaly::fault("rtdb/root-mismatch", "The parent's root object is not the root its basis names"));
        }
        Ok(bytes)
    }
}

impl MultiDatabase {
    /// Releases the holds a fork of `child` took and closes its edge, once its pin or its abort has settled the fork.
    pub async fn close_fork_edge(&mut self, child: &str) -> Result<()> {
        Box::pin(async move {
            self.refresh().await?;
            let edges = crate::domain::fork_edges(self.store.as_ref(), self.options.database).await?;
            let held: Vec<_> = edges.get(child).map_or(&[][..], |edge| &edge.roots[..]).iter()
                .map(|(at, _)| edge_hold_id(child, *at))
                .filter(|id| self.state().holds.contains(*id))
                .collect();
            if !held.is_empty() {
                let tenure = self.authority()?;
                for id in held {
                    self.append_control(tenure, Record::Unhold { id }).await?;
                }
            }
            crate::domain::close_edge(self.store.as_ref(), self.options.database, child).await?;
            self.collect_or_warn().await;
            Ok(())
        }).await
    }

    /// The newest published root at or before `at` (the head, flushed, when `None`) that is still retained, and its
    /// top-page digest. Nothing holds it: a fork holds the root it reads through its edge.
    pub async fn retained_root(&mut self, at: Option<u64>) -> Result<(u64, Digest)> {
        Box::pin(async move {
            self.refresh().await?;
            let tenure = self.authority()?;
            if at.is_none() {
                while self.flush_as(tenure, Trigger::Park).await?.is_some() {}
                if !self.state().transactions.head().live().last_writes().is_empty() {
                    return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/retained-root", "Rows remain unflushed at the head"));
                }
                // A definition or control record since the newest root is in no root until one is cut through it.
                self.publish_catalog(tenure).await?;
            }
            let (_, through, root) = self.newest_retained_publish(at).ok_or_else(basis_retired)?;
            Ok((through, root))
        }).await
    }

    pub(super) fn newest_retained_publish(&self, at: Option<u64>) -> Option<(Lsn, u64, Digest)> {
        self.newest_retained(at).map(|(lsn, root_publish)| (lsn, root_publish.through.0, root_publish.root))
    }

    /// The newest retained `RootPublish` at or before `at`, and where it is in the journal.
    fn newest_retained(&self, at: Option<u64>) -> Option<(Lsn, &RootPublish)> {
        let state = self.state();
        let fits = |through: u64| at.is_none_or(|at| through <= at);
        let retained = state.records.iter().enumerate().filter_map(|(offset, record)| match record {
            Record::RootPublish(root_publish) => Some((Lsn(state.floor.0 + offset as u64), root_publish)),
            _ => None,
        });
        let recovery = state.root_publishes.iter()
            .flat_map(|(previous, newest)| previous.iter().chain(std::iter::once(newest)))
            .map(|root_published| (root_published.at, &root_published.root_publish));
        retained.chain(recovery)
            .filter(|(lsn, root_publish)| *lsn >= state.journal_floor && fits(root_publish.through.0))
            .max_by_key(|(lsn, root_publish)| (root_publish.through.0, *lsn))
    }

    /// Registers every retained root and every root a fork child pins with the domain's collector, and `extra` with
    /// them: a cut registers its root before appending its `RootPublish`, so no collection pass sees the root's objects
    /// unregistered.
    pub(super) async fn register_roots(&self, tenure: Tenure, extra: Option<&RootPublish>) -> Result<()> {
        let state = self.state();
        let registered = |root_publish: &RootPublish| (root_publish.through.0, root_publish.root);
        let retained = state.records.iter().filter_map(|record| match record {
            Record::RootPublish(root_publish) => Some(registered(root_publish)),
            _ => None,
        });
        let recovery = state.root_publishes.iter()
            .flat_map(|(previous, newest)| previous.iter().chain(std::iter::once(newest)))
            .map(|root_published| registered(&root_published.root_publish));
        let roots: BTreeSet<_> = retained.chain(recovery).collect();
        let pending = extra.map(registered);
        let pins = state.transactions.head().meta.fork_pins()
            .map(|(child, pin)| RegisteredPin { child: Uuid::from_bytes(child), root: (pin.at, pin.root) })
            .collect();
        crate::domain::register_roots(self.store.as_ref(), self.options.database, tenure.epoch, roots, pending, pins).await
    }

    /// The system times a fork or restore of this database may be taken at, through its head, from the later of its
    /// history floor and the time of its first batch at or above its store history floor: a fork earlier than either
    /// would claim history its files no longer hold.
    /// Reads the folded head and its batch times, with no flush and no hold.
    pub async fn restorable_range(&self) -> Result<RestorableRange> {
        let head = self.state().transactions.head().clone();
        let through = head.meta.head().system_time;
        let floor = self.state().store_purge_floor.max(head.meta.store_history_floor());
        let store_from = crate::head::first_batch_time_from(&head, &self.buffers, floor).await?.unwrap_or(through);
        Ok(RestorableRange { from: head.catalog.fold().read_floor().max(store_from), through })
    }

    /// Where a fork or restore at system time `time` starts: the newest root, flushed and published through the head
    /// and held as [`MultiDatabase::retained_root`] holds it, read as of `time` when `time` is below the root's head.
    /// A restore reads it to find the root it goes back over. Refuses `rtdb/history-window` below
    /// [`MultiDatabase::restorable_range`].
    pub async fn fork_point(&mut self, time: Timestamp) -> Result<ForkPoint> {
        Box::pin(async move {
            let from = self.restorable_range().await?.from;
            if time < from {
                return Err(before_history(from));
            }
            let (at, root) = self.retained_root(None).await?;
            let head = self.state().transactions.head();
            if head.cut().basis.position() > at {
                return Err(Anomaly::fault("rtdb/fork-root-behind", "The fork's root does not reach the head it was cut through"));
            }
            let through = head.meta.head().system_time;
            // A restore reads a point and forks nothing: `cold_fork_point` is where the depth is refused.
            let depth = head.meta.fork_depth().saturating_add(1);
            let window = head.meta.readable_window();
            Ok(ForkPoint { at, root, cap: (time < through).then_some(time), depth, window })
        }).await
    }

    /// Once no current file is a fork ancestor's under a cap any more, appends `ForkMaterialized` for the highest such
    /// cap: the child has rewritten what its caps named, and its reads have nothing left to skip. Answers whether any capped
    /// file remains.
    pub async fn settle_fork_caps(&mut self) -> Result<bool> {
        Box::pin(async move {
            let Some(at) = self.state().transactions.head().meta.fork_caps().iter().map(|cap| cap.at).max() else { return Ok(false) };
            let tenure = self.authority()?;
            let catalog = std::sync::Arc::clone(&self.state().transactions.head().catalog);
            if rtdb_maintenance::capped_files_remain(&catalog, at).await? {
                return Ok(true);
            }
            self.append_control(tenure, Record::ForkMaterialized { at }).await?;
            Ok(false)
        }).await
    }

    /// Pins the root at `at` for `child` and appends `Fork`; a repeat for the same child returns its first pin.
    pub async fn fork(&mut self, child: Inc, at: u64) -> Result<(u64, Digest)> {
        Box::pin(async move {
            self.refresh().await?;
            let tenure = self.authority()?;
            if crate::domain::disposed(self.store.as_ref(), child.0).await? {
                return Err(Anomaly::incorrect("rtdb/fork-child-disposed", "The fork child has been disposed"));
            }
            if let Some(pin) = self.state().transactions.head().meta.fork_pin(child.0.as_bytes()) {
                return if pin.at == at { Ok((pin.at, pin.root)) } else { Err(fork_conflict()) };
            }
            let (through, root) = match self.newest_retained_publish(Some(at)) {
                Some((_, through, root)) if through == at => (through, root),
                _ => return Err(basis_retired()),
            };
            // A full pin budget refuses `Busy` here, rather than wedge every replay on a record that cannot fold.
            let pin = PinnedRoot { at: through, root };
            self.state().transactions.head().meta.apply(FoldMetaEffect::ForkPinned { child: child.0.into_bytes(), pin })?;
            self.append_control(tenure, Record::Fork { child: child.0, at: through, root }).await?;
            self.register_roots(tenure, None).await?;
            Ok((through, root))
        }).await
    }

    /// Appends `ForkReleased` for every pinned child that has a registered root of its own or has been disposed: the
    /// child's own roots then reach what it inherited, or nothing needs it, so the pin need not keep the parent root.
    pub(super) async fn release_forks(&mut self, tenure: Tenure) -> Result<()> {
        let children: Vec<Uuid> = self.state().transactions.head().meta.fork_pins().map(|(child, _)| Uuid::from_bytes(child)).collect();
        let mut released = false;
        for child in children {
            let store = self.store.as_ref();
            if crate::domain::disposed(store, child).await? || crate::domain::has_registered_root(store, child).await? {
                self.append_control(tenure, Record::ForkReleased { child }).await?;
                released = true;
            }
        }
        if released {
            self.register_roots(tenure, None).await?;
            self.collect_or_warn().await;
        }
        Ok(())
    }
}

impl ForkPoint {
    /// The `Cold` head a fork child whose basis names `parent` is born with: `Cold { ForkRoot(root, cap, depth, window) }`
    /// at `parent`'s `through`, inheriting this point's root, which is at or above it (IDEAL §7 step 3). `window` is the child's from its first cut, which its creator resolved
    /// from the parent's [`ForkPoint::window`] and the child's tier; refuses `rtdb.multi/history-window` for a zero
    /// window or one past [`rtdb_index::fold_meta::MAX_HISTORY_WINDOW`].
    /// Its creator writes it as the child's root object with [`super::roots::put_birth_root`] before
    /// [`ParentRoot::adopt_child`] creates the head.
    pub fn cold(&self, parent: &ParentRoot, window: Duration) -> Result<ColdImage> {
        let cut = self.cap.map_or(ForkCut::Head, ForkCut::AsOf);
        self.child_root(parent, cut, super::roots::birth_window(window)?)
    }

    fn child_root(&self, parent: &ParentRoot, cut: ForkCut, window: Duration) -> Result<ColdImage> {
        if self.at < parent.prev.through.0 {
            return Err(Anomaly::fault("rtdb/fork-cut-mismatch", "A fork inherits a root below the one its basis names"));
        }
        ColdImage::of(&ColdRoot::Fork(ForkRoot {
            parent: parent.parent_db(), at: self.at, root: self.root, parent_root: parent.prev.root,
            log_through: parent.prev.through, last_masking: parent.last_masking, cut, depth: self.depth, window,
        }))
    }
}

/// Where a fork cuts its parent's history: at its head, as of a system time, or through a committed position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkFrom {
    Head,
    AsOf(Timestamp),
    Position(u64),
}

impl MultiDatabase {
    /// The root a fork of `child` of this awake database inherits, cut `from` (SPEC r4 §3.3 fork step 3), with its
    /// writer: the newest retained root when it reaches the cut, else the root of a flush through the head. The parent
    /// keeps writing throughout, and nothing parks it.
    /// The edge goes into this database's lineage manifest first, pinning its newest root by name while it is pending;
    /// then the root is chosen, held in the log until the edge closes, and recorded on the edge, which pins it in
    /// collection. A repeat keeps the edge and adds the root it reads.
    /// `parent` is the Logkeeper root this database's head continues ([`ParentRoot::continued`]), which the child's
    /// basis names and the inherited root is at or above; it is read and remembered for Logkeeper's `RootFetch`.
    /// Refuses as [`MultiDatabase::cold_fork_point`] does.
    pub async fn fork_root(&mut self, parent: &ParentRoot, child: &str, from: ForkFrom) -> Result<ForkPoint> {
        Box::pin(async move {
            self.refresh().await?;
            let tenure = self.authority()?;
            self.forks_itself(parent)?;
            let depth = child_depth(&self.state().transactions.head().meta)?;
            let cap = self.fork_cap(from).await?;
            let newest = self.newest_retained_publish(None).map(|(_, through, root)| (through, root));
            crate::domain::open_edge(self.store.as_ref(), self.options.database, child, (self.clock)().0, newest).await?;
            let reaching = self.newest_retained(None)
                .filter(|(_, root_publish)| cap.is_some_and(|cap| cap <= root_publish.t_through))
                .map(|(_, root_publish)| (root_publish.through.0, root_publish.root));
            let (at, root) = match reaching {
                Some(reaching) => reaching,
                None => self.retained_root(None).await?,
            };
            let (lsn, root_publish) = self.newest_retained(Some(at))
                .filter(|(_, root_publish)| (root_publish.through.0, root_publish.root) == (at, root))
                .ok_or_else(basis_retired)?;
            let t_through = root_publish.t_through;
            let id = edge_hold_id(child, at);
            if !self.state().holds.contains(id) {
                self.append_control(tenure, Record::Hold(Hold { id, from: lsn.0, until: None })).await?;
            }
            crate::domain::root_edge(self.store.as_ref(), self.options.database, child, at, root).await?;
            parent.remember(self).await?;
            let window = self.state().transactions.head().meta.readable_window();
            Ok(ForkPoint { at, root, cap: cap.filter(|cap| *cap < t_through), depth, window })
        }).await
    }

    /// The `Cold` head a fork child `child` of this parked database is born with, cut `from`, on a residence with no
    /// writer, inheriting `parent`, this database's parked root. The edge goes into this database's lineage manifest
    /// first, naming the root, and only then is the root read (IDEAL §7): a parked database's root reaches every cut at
    /// or below its head, so nothing is flushed.
    /// Its creator writes the result as the child's root object with [`super::roots::put_birth_root`] before
    /// [`ParentRoot::adopt_child`] creates the child's head.
    /// `window` is the child's from its first cut, refused as [`ForkPoint::cold`] refuses it before the edge opens.
    pub async fn fork_cold(&mut self, parent: &ParentRoot, child: &str, from: ForkFrom, window: Duration) -> Result<ColdImage> {
        let window = super::roots::birth_window(window)?;
        self.cold_fork_point(parent, child, from).await?.cold(parent, window)
    }

    /// Writes the declared-loss successor's fork root before the cell adopts its head: it inherits `newest`, the lost
    /// database's newest durable root, whole, and its basis names `parent`, the Logkeeper root the lost head continues
    /// ([`ParentRoot::continued`]), at or below it.
    // TODO(lk-loss-basis): name `newest` in the successor's basis, as Logkeeper's `Lost` basis with a durable root will.
    pub async fn fork_lost(&mut self, parent: &ParentRoot, newest: &ColdImage, child: Uuid) -> Result<ColdImage> {
        Box::pin(async move {
            self.forks_itself(parent)?;
            let ColdRoot::Root(root) = newest.decode()? else { return Err(unrooted()) };
            let point = self.fork_over(root, &child.to_string(), ForkFrom::Head).await?;
            parent.remember(self).await?;
            // The successor continues the lost database's history, so it keeps its window.
            let cold = point.child_root(parent, ForkCut::DeclaredLoss, point.window)?;
            super::roots::put_birth_root(self.store.as_ref(), child, &cold).await?;
            Ok(cold)
        }).await
    }

    /// [`MultiDatabase::fork_cold`] up to the child's root: the edge and the point, whose `window` is this database's,
    /// for a creator that resolves the child's window over it and then calls [`ForkPoint::cold`].
    /// The parent's root object is read, checked against the digest `parent` names, and remembered for Logkeeper's
    /// `RootFetch` ([`super::ParentRoots`]).
    /// Refuses `rtdb/fork-unrooted` for a database with no root of its own, `rtdb/history-window` for a cut below its
    /// [`MultiDatabase::restorable_range`], and `rtdb/fork-depth` when the child would be deeper than eight forks.
    pub async fn cold_fork_point(&mut self, parent: &ParentRoot, child: &str, from: ForkFrom) -> Result<ForkPoint> {
        Box::pin(async move {
            self.forks_itself(parent)?;
            let bytes = parent.remember(self).await?;
            let image = ColdImage { root: bytes, through: parent.prev.through, last_masking: parent.last_masking };
            let ColdRoot::Root(root) = image.decode()? else { return Err(unrooted()) };
            self.fork_over(root, child, from).await
        }).await
    }

    /// The edge to `child` naming `root`, then `root` installed and the point cut `from` over it.
    async fn fork_over(&mut self, root: RootRef, child: &str, from: ForkFrom) -> Result<ForkPoint> {
        let depth = root.depth.checked_add(1).filter(|depth| *depth <= rtdb_index::fold_meta::MAX_FORK_DEPTH)
            .ok_or_else(rtdb_index::fold_meta::fork_too_deep)?;
        let point = (root.root_publish.through.0, root.root_publish.root);
        crate::domain::open_edge(self.store.as_ref(), self.options.database, child, (self.clock)().0, Some(point)).await?;
        crate::domain::root_edge(self.store.as_ref(), self.options.database, child, point.0, point.1).await?;
        let state = crate::replay::Committed::from_cold(self.options.database, &self.catalogs, &ColdRoot::Root(root)).await?;
        self.install_committed(state);
        let cap = self.fork_cap(from).await?;
        let window = self.state().transactions.head().meta.readable_window();
        Ok(ForkPoint { at: point.0, root: point.1, cap, depth, window })
    }

    fn forks_itself(&self, parent: &ParentRoot) -> Result<()> {
        if parent.parent_db() != self.options.database {
            return Err(Anomaly::fault("rtdb/fork-parent", "A fork is cut from another database's root"));
        }
        Ok(())
    }

    /// The system time a fork cut `from` reads its inherited root as of: none at or past the head. Refuses
    /// `rtdb/history-window` below [`MultiDatabase::restorable_range`].
    async fn fork_cap(&self, from: ForkFrom) -> Result<Option<Timestamp>> {
        let head = self.state().transactions.head().clone();
        let time = match from {
            ForkFrom::Head => return Ok(None),
            ForkFrom::AsOf(time) => time,
            ForkFrom::Position(position) if position >= head.cut().basis.position() => return Ok(None),
            ForkFrom::Position(position) => crate::head::batch_time(&head, &self.buffers, position).await?,
        };
        let range = self.restorable_range().await?;
        if time < range.from {
            return Err(before_history(range.from));
        }
        Ok((time < range.through).then_some(time))
    }
}

/// How many forks deep a child of a database whose fold is `meta` is.
fn child_depth(meta: &rtdb_index::fold_meta::FoldMeta) -> Result<u32> {
    meta.fork_depth().checked_add(1).filter(|depth| *depth <= rtdb_index::fold_meta::MAX_FORK_DEPTH)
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

pub(super) fn edge_hold_id(child: &str, through: u64) -> [u8; 16] {
    let digest = Sha256::new().chain_update(b"rtdb.db.fork-edge-hold.v1").chain_update((child.len() as u64).to_be_bytes())
        .chain_update(child.as_bytes()).chain_update(through.to_be_bytes()).finalize();
    digest[..16].try_into().expect("a SHA-256 digest is longer than 16 bytes")
}

pub(crate) fn basis_retired() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/basis-retired", "No retained root covers the requested position")
}

fn unrooted() -> Anomaly {
    Anomaly::unsupported("rtdb/fork-unrooted", "A database forks once it has a root of its own")
}

fn fork_conflict() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/fork-conflict", "The child was already forked at another position")
}
