//! Retained roots and sharing forks (SPEC §5.7, §5.9).
//!
//! A child pins its basis by content: its birth root names the parent root, and the child's first record, `Forked`,
//! repeats it, so the child never needs the parent's journal to have kept `Fork`.
//! The parent folds each `Fork` into a pin and registers the pinned root with the domain's collector, until a
//! `ForkReleased` drops it once the child has a registered root of its own or has been disposed.

use std::{collections::BTreeSet, time::Duration};

use rtdb_format::journal::{Hold, Record};
use rtdb_index::fold_meta::{FoldMetaEffect, PinnedRoot};
use rtdb_lineage::{Digest, Inc};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::{Lsn, MultiDatabase, Tenure, flush::Trigger};
use super::roots::{ColdImage, ColdRoot, ForkCut, ForkRoot};
use crate::domain::RegisteredPin;

/// Where a fork starts its child.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkFrom {
    /// The newest retained root at or below a position, or the head's after a flush.
    Root(Option<u64>),
    /// The head's root after a flush, read as of a parent system time.
    AsOf(Timestamp),
}

impl MultiDatabase {
    /// The root a fork of `child` starts from (IDEAL §7 steps 1 and 2, SPEC r4 Q13).
    /// The edge from this database to `child` goes into its lineage manifest first, pinning this database's newest
    /// root by name while it is pending; then the root is read, held in the log until the edge closes, and recorded on
    /// the edge, which pins it in collection. A repeat keeps the edge and adds the root it reads.
    pub async fn fork_root(&mut self, child: &str, from: ForkFrom) -> Result<ForkPoint> {
        Box::pin(async move {
            let tenure = self.authority()?;
            let depth = self.child_depth()?;
            let newest = self.newest_retained_announce(None).map(|(_, through, root)| (through, root));
            crate::domain::open_edge(self.store.as_ref(), self.options.database, child, (self.clock)().0, newest).await?;
            let point = match from {
                ForkFrom::Root(at) => {
                    let window = self.state().transactions.head().meta.readable_window();
                    self.retained_root(at).await.map(|(at, root)| ForkPoint { at, root, cap: None, depth, window })?
                }
                ForkFrom::AsOf(time) => self.fork_point(time).await?,
            };
            let (lsn, _, _) = self.newest_retained_announce(Some(point.at))
                .filter(|(_, through, root)| (*through, *root) == (point.at, point.root))
                .ok_or_else(basis_retired)?;
            let id = edge_hold_id(child, point.at);
            if !self.state().holds.contains(id) {
                self.append_control(tenure, Record::Hold(Hold { id, from: lsn.0, until: None })).await?;
            }
            crate::domain::root_edge(self.store.as_ref(), self.options.database, child, point.at, point.root).await?;
            Ok(point)
        }).await
    }

    /// Releases the holds [`MultiDatabase::fork_root`] took for `child` and closes its edge, once its pin or its abort
    /// has settled the fork.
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

    /// The newest announced root at or before `at` (the head, flushed, when `None`) that is still retained, and its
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
                self.announce_catalog(tenure).await?;
            }
            let (_, through, root) = self.newest_retained_announce(at).ok_or_else(basis_retired)?;
            Ok((through, root))
        }).await
    }

    /// The fork depth a child of this database is born at, from the depth its fold carries rather than any root
    /// object, so a child woken and forked again before its first flush counts its own fork. Refuses `rtdb/fork-depth`
    /// past [`rtdb_index::fold_meta::MAX_FORK_DEPTH`].
    fn child_depth(&self) -> Result<u32> {
        self.state().transactions.head().meta.fork_depth().checked_add(1)
            .filter(|depth| *depth <= rtdb_index::fold_meta::MAX_FORK_DEPTH)
            .ok_or_else(rtdb_index::fold_meta::fork_too_deep)
    }

    pub(super) fn newest_retained_announce(&self, at: Option<u64>) -> Option<(Lsn, u64, Digest)> {
        let state = self.state();
        let fits = |through: u64| at.is_none_or(|at| through <= at);
        let retained = state.records.iter().enumerate().filter_map(|(offset, record)| match record {
            Record::Announce(announce) => Some((Lsn(state.floor.0 + offset as u64), announce.through.0, announce.root)),
            _ => None,
        });
        let recovery = state.announces.iter()
            .flat_map(|(previous, newest)| previous.iter().chain(std::iter::once(newest)))
            .map(|announced| (announced.at, announced.announce.through.0, announced.announce.root));
        retained.chain(recovery)
            .filter(|(lsn, through, _)| *lsn >= state.journal_floor && fits(*through))
            .max_by_key(|(lsn, through, _)| (*through, *lsn))
    }

    /// Registers every retained root and every root a fork child pins with the domain's collector, and `extra` with
    /// them: a cut registers its root before appending its `Announce`, so no collection pass sees the root's objects
    /// unregistered.
    pub(super) async fn register_roots(&self, tenure: Tenure, extra: Option<&rtdb_format::journal::Announce>) -> Result<()> {
        let state = self.state();
        let registered = |announce: &rtdb_format::journal::Announce| (announce.through.0, announce.root, announce.keys.clone());
        let retained = state.records.iter().filter_map(|record| match record {
            Record::Announce(announce) => Some(registered(announce)),
            _ => None,
        });
        let recovery = state.announces.iter()
            .flat_map(|(previous, newest)| previous.iter().chain(std::iter::once(newest)))
            .map(|announced| registered(&announced.announce));
        let roots: BTreeSet<_> = retained.chain(recovery).collect();
        let pending = extra.map(registered);
        // A pinned root that is also retained keeps the keys its `Announce` names.
        let keys = |at: u64, root: [u8; 32]| roots.iter().chain(&pending).find(|(through, top, _)| (*through, *top) == (at, root))
            .map_or_else(Vec::new, |(_, _, keys)| keys.clone());
        let pins = state.transactions.head().meta.fork_pins()
            .map(|(child, pin)| RegisteredPin { child: Uuid::from_bytes(child), root: (pin.at, pin.root, keys(pin.at, pin.root)) })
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
        let store_from = crate::head::first_batch_time_from(&head, &self.options.buffers, floor).await?.unwrap_or(through);
        Ok(RestorableRange { from: head.catalog.fold().read_floor().max(store_from), through })
    }

    /// Where a fork or restore at system time `time` starts: the newest root, flushed and announced through the head
    /// and held as [`MultiDatabase::retained_root`] holds it, read as of `time` when `time` is below the root's head.
    /// The control plane records it, writes it into the child's genesis and then pins the root with
    /// [`MultiDatabase::fork`]. Refuses `basis-retired` below [`MultiDatabase::restorable_range`].
    pub async fn fork_point(&mut self, time: Timestamp) -> Result<ForkPoint> {
        Box::pin(async move {
            if time < self.restorable_range().await?.from {
                return Err(basis_retired());
            }
            let (at, root) = self.retained_root(None).await?;
            let head = self.state().transactions.head();
            if head.cut().basis.position() > at {
                return Err(Anomaly::fault("rtdb/fork-root-behind", "The fork's root does not reach the head it was cut through"));
            }
            let through = head.meta.head().system_time;
            // A restore reads a point too, and is no fork: `fork_root` is where the depth is refused.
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
            let (through, root) = match self.newest_retained_announce(Some(at)) {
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
    /// The `Cold` head a fork child of `parent` is born with: `Cold { ForkRoot(root, cap, depth, window) }`, through
    /// zero, since the child's own log starts empty (IDEAL §7 step 3). `window` is the child's from its first cut, which
    /// its creator resolved from the parent's [`ForkPoint::window`] and the child's tier; refuses
    /// `rtdb.multi/history-window` for a zero window or one past [`rtdb_index::fold_meta::MAX_HISTORY_WINDOW`].
    /// Its creator writes it as the child's root object with [`super::roots::put_birth_root`] before creating the head.
    pub fn cold(&self, parent: Uuid, window: Duration) -> Result<ColdImage> {
        let cut = self.cap.map_or(ForkCut::Head, ForkCut::AsOf);
        let window = super::roots::birth_window(window)?;
        ColdImage::of(&ColdRoot::Fork(ForkRoot { parent, at: self.at, root: self.root, cut, depth: self.depth, window }))
    }
}

impl MultiDatabase {
    /// The `Cold` head a fork child `child` of this parked database is born with, read as of `cap`, on a residence with
    /// no writer. The edge goes into this database's lineage manifest first, naming the root, and only then is the root
    /// read (IDEAL §7): a parked database's root always covers a cut at or below its head, so nothing is flushed.
    /// Refuses `rtdb/fork-unrooted` for a database with no root of its own, `rtdb/basis-retired` for a `cap` below
    /// its restorable range, and `rtdb/fork-depth` when the child would be deeper than eight forks.
    /// Its creator writes the result as the child's root object with [`super::roots::put_birth_root`] before creating
    /// the child's head.
    /// `window` is the child's from its first cut, refused as [`ForkPoint::cold`] refuses it before the edge opens.
    pub async fn fork_cold(&mut self, parent: &ColdImage, child: &str, cap: Option<Timestamp>, window: Duration) -> Result<ColdImage> {
        let window = super::roots::birth_window(window)?;
        self.cold_fork_point(parent, child, cap).await?.cold(self.options.database, window)
    }

    /// Writes the declared-loss successor's fork root before the cell publishes its head.
    pub async fn fork_lost(&mut self, parent: &ColdImage, child: Uuid) -> Result<ColdImage> {
        let point = self.cold_fork_point(parent, &child.to_string(), None).await?;
        // The successor continues the lost database's history, so it keeps its window.
        let cold = ColdImage::of(&ColdRoot::Fork(ForkRoot {
            parent: self.options.database, at: point.at, root: point.root, cut: ForkCut::DeclaredLoss, depth: point.depth,
            window: point.window,
        }))?;
        super::roots::put_birth_root(self.store.as_ref(), child, &cold).await?;
        Ok(cold)
    }

    /// [`MultiDatabase::fork_cold`] up to the child's root: the edge and the point, whose `window` is this database's,
    /// for a creator that resolves the child's window over it and then calls [`ForkPoint::cold`].
    pub async fn cold_fork_point(&mut self, parent: &ColdImage, child: &str, cap: Option<Timestamp>) -> Result<ForkPoint> {
        Box::pin(async move {
            let ColdRoot::Root(root) = parent.decode()? else {
                return Err(Anomaly::unsupported("rtdb/fork-unrooted", "A database forks once it has a root of its own"));
            };
            let depth = root.depth.checked_add(1).filter(|depth| *depth <= rtdb_index::fold_meta::MAX_FORK_DEPTH)
                .ok_or_else(rtdb_index::fold_meta::fork_too_deep)?;
            let point = (root.announce.through.0, root.announce.root);
            crate::domain::open_edge(self.store.as_ref(), self.options.database, child, (self.clock)().0, Some(point)).await?;
            crate::domain::root_edge(self.store.as_ref(), self.options.database, child, point.0, point.1).await?;
            let state = crate::replay::Committed::from_cold(self.options.database, &self.catalogs, &ColdRoot::Root(root.clone())).await?;
            self.install_committed(state);
            let range = self.restorable_range().await?;
            if cap.is_some_and(|cap| cap < range.from) {
                return Err(basis_retired());
            }
            let window = self.state().transactions.head().meta.readable_window();
            Ok(ForkPoint { at: point.0, root: point.1, cap: cap.filter(|cap| *cap < range.through), depth, window })
        }).await
    }
}

/// What a fork or restore at a system time pins: the root announced at `at`, whose top-page digest is `root`, read as of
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

fn fork_conflict() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/fork-conflict", "The child was already forked at another position")
}
