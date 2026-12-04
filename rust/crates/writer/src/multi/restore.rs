//! Restoring a database in place (SPEC §5.9).
//!
//! A restore is an operation on the same database id: its log, its vault and its descendants go on, and the
//! history after the restore's time reads as never written from the `Restored` record on.
//! A restore cannot be undone; a fork of the head before it, which `keep_undone` takes, can be read afterwards.

use rtdb_fold::placed_roots::{ColdImage, ColdRoot};
use rtdb_log::{checked_head, log_anomaly, write_anomaly};
use rtdb_format::db_log::{KeptFork, Record};
use rtdb_fold::meta::{FoldMetaEffect, PinnedRoot, Restore, RestoreScopeChange, RestoredCutSeal};
use rtdb_types::lineage::Digest;
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use logkeeper_contract::{Digest32, Head, HeadVersion, Lsn, Record as LogRecord, RootBasis, Versioned, chain_step, leaf_digest};
use rtdb_log::DatabaseLog;
use rtdb_store::directory::registers::terminal::TerminalCut;

use super::{fork::{ForkHistory, Forks}};
use rtdb_log::db_log::next;

use rtdb_tx::replay::Committed;

/// What [`Forks::restore_to`] did: the time the database now reads as of, the root published through `at`
/// that the restore started from, whose top-page digest is `root`, and the fork that keeps the head from before the
/// restore, with the name the control plane binds it to. A restore at the head's own time changes nothing, keeps
/// nothing and reports that time.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Restored {
    pub cap: Timestamp,
    pub at: u64,
    pub root: Digest,
    pub kept: Option<KeptFork>,
}

impl Forks<'_> {
    /// Restores this database in place to system time `time` in its restorable range.
    ///
    /// The writer flushes and publishes its head and then appends `Restored`: from that record on, every batch after
    /// `time` reads as never written, at the head and in any as-of read between `time` and the restore, and writes go
    /// on above it. Erases are never undone, and its erase job keeps reaching its descendants.
    /// With `keep_undone`, the name for a fork that keeps the undone head, the same record pins that head's root for
    /// the fork, whose database is derived from this one, the name and the head it keeps, so there is never a kept fork
    /// without its name and two restores keeping one name keep two forks. A retry of a restore that landed reads its
    /// fork from [`ForkHistory::last_restored`]. The control plane binds the name to it, refusing a name another
    /// database holds, and creates its log from the root, as for any fork.
    /// It is an append under the writer's own turn, with no seal: a writer whose segment is fenced is refused before any
    /// effect, and it holds the database for the whole restore, so no write interleaves with it. To park the database
    /// afterwards, the caller runs `restore_to`, then [`crate::SeatLifecycle::park_cold`], then [`crate::SeatLifecycle::seal_parked`].
    /// A parked database restores with [`Forks::restore_cold`] instead.
    /// Refuses `rtdb/history-window` below [`ForkHistory::restorable_range`], `rtdb/restore-unflushed` (Busy)
    /// when rows remain above the flushed head, `rtdb/name-taken` (Conflict) when an earlier restore's kept fork still
    /// pinned here holds the name, and `rtdb/fold-meta-full` (Busy) when the fork-pin budget is full.
    pub async fn restore_to(&mut self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored> {
        self.database.require_admitted(false)?;
        Box::pin(async move {
            self.database.refresh().await?;
            let writer_epoch = self.database.authority()?;
            let point = match self.flushed_point(time).await? {
                Undo::Nothing(unchanged) => return Ok(unchanged),
                Undo::Above(point) => point,
            };
            let kept = keep_undone.map(|name| self.kept_fork(name, point.at)).transpose()?;
            if let Some(kept) = &kept {
                point.head.meta.apply(FoldMetaEffect::ForkPinned { child: kept.child.into_bytes(), pin: PinnedRoot { at: point.at, root: point.root } })?;
            }
            let position = rtdb_fold::persisted::batch_at(&point.head, &self.database.buffers, point.cap).await?;
            let record = Record::Restored { cap: point.cap.0, position, at: point.at, root: point.root, kept: kept.clone() };
            self.database.writes().append_control(writer_epoch, record).await?;
            self.database.flush_read().register_roots(writer_epoch, None).await?;
            // Jobs planned at the root before the restore read its files uncapped, so the next root must name the caps.
            if let Err(error) = self.database.flush_writer().publish_catalog(writer_epoch).await {
                tracing::warn!(code = %error.code, "The publish after a restore did not finish; the next flush publishes the caps");
            }
            Ok(Restored { cap: point.cap, at: point.at, root: point.root, kept })
        }).await
    }

    /// The head a restore to `time` undoes, flushed and published as [`Forks::fork_point`] leaves it, with no
    /// row above its root: the only head a `Restored` is appended from.
    async fn flushed_point(&mut self, time: Timestamp) -> Result<Undo> {
        let point = self.fork_point(time).await?;
        let Some(cap) = point.cap else {
            return Ok(Undo::Nothing(Restored { cap: time, at: point.at, root: point.root, kept: None }));
        };
        let head = self.database.state().transactions.head().clone();
        if head.cut().basis.position() > point.at || !head.live().last_writes().is_empty() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/restore-unflushed",
                "Rows remain above the restore's flush; restore again"));
        }
        Ok(Undo::Above(FlushedPoint { head, at: point.at, root: point.root, cap }))
    }

    /// The fork that keeps the head at `at` under `name`. Refuses `rtdb/name-taken` when an earlier restore's kept fork
    /// holds the name and is still pinned here; whether any other database holds it only the control plane can see,
    /// and it checks that when it binds the name.
    fn kept_fork(&self, name: String, at: u64) -> Result<KeptFork> {
        let meta = &self.database.state().transactions.head().meta;
        let taken = meta.lineage().restores().iter().filter_map(|restore| restore.kept)
            .any(|child| meta.lineage().kept_name(&child) == Some(name.as_str()) && meta.retention().fork_pin(&child).is_some());
        if taken {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken",
                "An earlier restore's kept fork still holds this name"));
        }
        Ok(KeptFork { child: kept_id(self.database.options.database, &name, at), name })
    }

    /// Restores a parked database in place to system time `time` with one CAS and nothing woken (SPEC r4 §3.3 restore,
    /// step 1c): from the `Cold` head's root, folds `Restored { cap: time }` at the position after the root's `through`
    /// into a catalog-only root exact there, and seals the head to it. Run on a database with no writer.
    /// The seal names the folded record's leaf digest, as a masking record of its plaintext, and the head's chain
    /// extended by it, so Logkeeper's re-root basis binds the new root to the parked one; a head whose basis does not
    /// admit its `through` and chain is refused `rtdb/fence-certificate`.
    ///
    /// A hot database restores with [`Forks::restore_to`] under its writer instead; this refuses
    /// `rtdb/restore-awake` (Conflict) on a head that is not `Cold`, and `rtdb/head-moved` when the head moved after it
    /// was read. A kept fork of the undone head is the control plane's to take first, from the same `Cold` root.
    /// Refuses `rtdb/history-window` below [`ForkHistory::restorable_range`]; at or past the head's own time it
    /// changes nothing and returns the head as it was.
    pub async fn restore_cold(&mut self, log: &DatabaseLog, time: Timestamp, expected: HeadVersion) -> Result<(Versioned<Head>, Restored)> {
        self.restore_cold_at(log, ColdRestoreAt::Time(time), expected, None).await
    }

    pub async fn restore_cold_cut(
        &mut self, log: &DatabaseLog, to: TerminalCut, expected: HeadVersion, scope_change: RestoreScopeChange,
    ) -> Result<(Versioned<Head>, Restored)> {
        self.restore_cold_at(log, ColdRestoreAt::Cut(to), expected, Some(scope_change)).await
    }

    async fn restore_cold_at(
        &mut self, log: &DatabaseLog, to: ColdRestoreAt, expected: HeadVersion, scope_change: Option<RestoreScopeChange>,
    ) -> Result<(Versioned<Head>, Restored)> {
        Box::pin(async move {
            if self.database.write_state.writer.is_some() {
                return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/restore-awake", "A writer restores with restore_to"));
            }
            let head = log.head().await.map_err(log_anomaly)?;
            if head.version != expected {
                return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/restore-head-moved",
                    "The head moved since the restore read it; retry"));
            }
            checked_head(log, &head.value)?;
            let Head::Cold { root, through, chain: log_chain, basis: parked_basis, last_masking } = head.value.clone() else {
                return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/restore-awake",
                    "The database is awake; its writer restores it"));
            };
            let ColdRoot::Root(parked) = ColdImage::of_head(root, parked_basis.clone(), through, last_masking).decode()? else {
                return Err(Anomaly::unsupported("rtdb/restore-unrooted", "A database restores only once it has a root of its own"));
            };
            let state = Committed::from_cold(self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, &ColdRoot::Root(parked.clone())).await?;
            self.database.install_committed(state);
            if let Some(recorded) = scope_change.as_ref().and_then(|scope| scope.retry_digest)
                .and_then(|retry| self.database.fork_history().restore_receipt(retry))
            {
                if matches!(parked_basis, RootBasis::Reroot { .. }) {
                    let image = ColdImage::of_cold_head(&head.value)
                        .ok_or_else(|| Anomaly::fault("rtdb/restore-head", "A replayed cold restore has no Cold head"))?;
                    rtdb_fold::placed_roots::publication::put_cold_if_missing(self.database.store.as_ref(), self.database.options.database, head.version.0, &image).await?;
                }
                return Ok((head, Restored { cap: recorded.cap, at: recorded.through, root: recorded.root, kept: None }));
            }
            let current = self.database.state().transactions.head().clone();
            let history = self.database.fork_history();
            let (position, time, cut_time, exact_cut, at_head) = match to {
                ColdRestoreAt::Cut(to) => {
                    let (time, exact) = history.exact_restore_cut(log, to).await?;
                    (to.position, time.unwrap_or(Timestamp::MIN), time.map(|time| time.0), exact, history.at_restore_head(to.position))
                }
                ColdRestoreAt::Time(time) => {
                    let from = history.restorable_range().await?.from;
                    if time < from {
                        return Err(rtdb_fold::persisted::history::before_history(from));
                    }
                    let position = rtdb_fold::persisted::batch_at(&current, &self.database.buffers, time).await?;
                    (position, time, None, None, time >= current.meta.head().system_time)
                }
            };
            let unchanged = Restored { cap: time, at: parked.root_publish.through.0, root: parked.root_publish.root, kept: None };
            if at_head {
                return Ok((head, unchanged));
            }
            let scope_change = match scope_change {
                Some(mut scope) => {
                    scope.cut_time_micros = cut_time;
                    scope.exact_cut = exact_cut;
                    Some(scope)
                }
                None => None,
            };
            let at = next(through)?;
            let state = self.database.state();
            // A re-root leaves no checkpoint naming the parked segment, so one a crashed parker left is dropped here.
            if let Some(checkpoint) = head.value.checkpoint()
                && let Some(segment) = log.parked_undropped(checkpoint).await.map_err(log_anomaly)?
            {
                log.maintenance.drop_segment(&segment, checkpoint).await.map_err(write_anomaly)?;
            }
            let restore = Restore {
                position,
                cap: time,
                at: state.coordinates.position(at)?,
                through: parked.root_publish.through.0,
                root: parked.root_publish.root,
                kept: None,
                scope_change,
            };
            let record = Record::Restored {
                cap: time.0, position: restore.position, at: restore.through, root: restore.root, kept: None,
            };
            let restored = current.restored(restore)?;
            let state = self.database.committed.as_mut().ok_or_else(rtdb_log::no_writer)?;
            state.transactions.rebase(restored)?;
            state.head = at;
            // The record lives only folded into the root, so the chain links its plaintext in place of a stored frame.
            let plaintext = record.encode()?;
            let chain = rtdb_fold::digest::chain_link(parked.root_publish.chain, rtdb_fold::digest::stored_frame_digest(&plaintext));
            let folded = LogRecord::masking(bytes::Bytes::from(plaintext));
            let restored_chain = chain_step(&log_chain, &folded);
            let writer_epoch = super::WriterEpoch { epoch: rtdb_log::db_log::Epoch(head.version.0) };
            let root = self.database.flush_writer().cut_root(writer_epoch, at, chain, at).await?;
            let sealed = log.heads.seal(&log.db, head.version, root.reroot(restored_chain, vec![leaf_digest(&folded)])?).await
                .map_err(write_anomaly)?.into_head();
            let image = ColdImage::of_cold_head(&sealed.value)
                .ok_or_else(|| Anomaly::fault("rtdb/restore-head", "A cold restore's seal installed no Cold head"))?;
            rtdb_fold::placed_roots::publication::put_cold(self.database.store.as_ref(), self.database.options.database, writer_epoch.epoch.0, &image).await?;
            Ok((sealed, Restored { cap: time, ..unchanged }))
        }).await
    }

    /// Installs this database's newest root object, a root it cut or the birth root it was created with, as the head a
    /// read of a parked database answers from. A database opened without a seat holds an empty head until then.
    pub async fn load_newest_root(&mut self) -> Result<()> {
        let image = rtdb_fold::placed_roots::newest_object(self.database.store.as_ref(), self.database.options.database).await?
            .ok_or_else(|| Anomaly::new(AnomalyCategory::NotFound, "rtdb/no-root", "The database has no root object"))?;
        self.install_cold(&image).await
    }

    /// [`Forks::load_newest_root`] for the birth root this database was created with.
    pub async fn load_birth_root(&mut self) -> Result<()> {
        let image = rtdb_fold::placed_roots::object_at(self.database.store.as_ref(), self.database.options.database, Lsn(0)).await?;
        self.install_cold(&image).await
    }

    async fn install_cold(&mut self, image: &ColdImage) -> Result<()> {
        let state = Committed::from_cold(self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, &image.decode()?).await?;
        self.database.install_committed(state);
        Ok(())
    }
}

enum ColdRestoreAt {
    Time(Timestamp),
    Cut(TerminalCut),
}

fn restore_seal((frame_digest, seal): ([u8; 32], rtdb_types::writer_seal::WriterSeal)) -> Result<RestoredCutSeal> {
    let sealed = seal.bytes().ok_or_else(|| Anomaly::fault("rtdb/restore-cut-seal", "The surviving cut's Exact seal is missing"))?;
    Ok(RestoredCutSeal { frame_digest, sealed })
}

impl ForkHistory<'_> {
    /// Resolves an administrative TIME to the last surviving batch visible at that time.
    pub async fn resolve_restore_time(&self, time: Timestamp) -> Result<TerminalCut> {
        let range = self.restorable_range().await?;
        if time < range.from {
            return Err(rtdb_fold::persisted::history::before_history(range.from));
        }
        let head = self.database.state().transactions.head();
        let position = rtdb_fold::persisted::batch_at(head, &self.database.buffers, time).await?;
        let position = self.surviving_position(position);
        Ok(TerminalCut { position, time_micros: self.restore_cap_time(position).await?.map(|time| time.0) })
    }

    fn surviving_position(&self, position: u64) -> u64 {
        self.database.state().transactions.head().meta.lineage().restores().iter().rev().fold(position, |position, restore| {
            if restore.position < position && position <= restore.at { restore.position } else { position }
        })
    }

    pub fn at_restore_head(&self, position: u64) -> bool {
        let head = self.database.state().transactions.head();
        position >= self.surviving_position(head.cut().basis.position())
    }

    pub async fn exact_restore_cut(&self, log: &DatabaseLog, to: TerminalCut) -> Result<(Option<Timestamp>, Option<RestoredCutSeal>)> {
        let state = self.database.state();
        let head = state.transactions.head();
        let position = to.position;
        let restores = head.meta.lineage().restores();
        if position > state.head.0 || restores.iter().any(|restore| restore.at == position && restore.scope_change.is_some()) {
            return Err(unsealable_restore_cut());
        }
        let store_floor = state.store_purge_floor.max(head.meta.store().history_floor());
        if position < store_floor || restores.iter().any(|restore| restore.position < position && position < restore.at) {
            return Err(retired_restore_cut());
        }
        let time = self.restore_cap_time(position).await?;
        if time.unwrap_or(Timestamp::MIN) < head.catalog.fold().read_floor() {
            return Err(retired_restore_cut());
        }
        if to.time_micros.is_some_and(|asked| time != Some(Timestamp(asked))) {
            return Err(unsealable_restore_cut());
        }
        let seal = if position == 0 {
            None
        } else {
            let evidence = self.database.write_view().cut_evidence(position, Some(log)).await?
                .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.adapter/seal-unavailable", "The committed restore cut's seal is pending"))?;
            Some(restore_seal(evidence)?)
        };
        Ok((time, seal))
    }

    pub fn restore_receipt(&self, retry: [u8; 32]) -> Option<Restore> {
        self.database.state().transactions.head().meta.lineage().restores().iter().rev()
            .find(|restore| restore.scope_change.as_ref().is_some_and(|scope| scope.retry_digest == Some(retry)))
            .cloned()
    }

    /// The system time of the newest batch at or below `position`, a restore's cap or a cut: the time a change feed
    /// reports the restore went back to, and the time a `seal_terminal` expects at its cut. `None` where no batch at or
    /// below `position` assigned one, position zero included.
    pub async fn restore_cap_time(&self, position: u64) -> Result<Option<Timestamp>> {
        rtdb_fold::persisted::recorded_time(self.database.state().transactions.head(), &self.database.buffers, position).await
    }

    /// The head's last restore, from its fold.
    pub fn last_restored(&self) -> Option<Restored> {
        let meta = &self.database.state().transactions.head().meta;
        meta.lineage().restores().last().map(|restore| Restored {
            cap: restore.cap, at: restore.through, root: restore.root,
            kept: restore.kept.and_then(|child| Some(KeptFork { child: Uuid::from_bytes(child), name: meta.lineage().kept_name(&child)?.to_owned() })),
        })
    }
}

fn unsealable_restore_cut() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, rtdb_types::CUT_UNSEALABLE, "The restore cut identifies no committed frame")
}

fn retired_restore_cut() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, rtdb_types::CUT_RETIRED, "The restore cut is outside the surviving history")
}

/// The leaf digest of the `Restored` record a cold restore folded into a root exact at application position `at`, rebuilt
/// from the newest restore `meta`, that root's fold, carries: the one leaf the re-root basis installing the root has to
/// name.
/// Refuses [`super::seat::REROOT_LEAVES`] when that restore's record is not at `at` or kept a fork, which a cold
/// restore never does.
pub(super) fn folded_restore_leaf(meta: &rtdb_fold::meta::FoldMeta, at: u64) -> Result<Digest32> {
    let restore = meta.lineage().restores().last().filter(|restore| restore.at == at && restore.kept.is_none())
        .ok_or_else(|| Anomaly::fault(super::seat::REROOT_LEAVES, "A re-root's root folds no Restored record at its position"))?;
    let record = Record::Restored { cap: restore.cap.0, position: restore.position, at: restore.through, root: restore.root, kept: None };
    Ok(leaf_digest(&LogRecord::masking(bytes::Bytes::from(record.encode()?))))
}

/// The database a restore of `database` keeps its undone head at `at` in under `name`: every restore undoes a head
/// above the last one's record, so two restores keeping one name never derive one database.
fn kept_id(database: Uuid, name: &str, at: u64) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.db.restore-kept.v3");
    hash.update(database.as_bytes());
    hash.update(at.to_be_bytes());
    hash.update((name.len() as u64).to_be_bytes());
    hash.update(name.as_bytes());
    let digest: [u8; 32] = hash.finalize().into();
    Uuid::from_bytes(digest[..16].try_into().expect("sixteen bytes"))
}

/// What a restore to a time undoes: nothing, at the head's own time, or the head of a [`FlushedPoint`].
enum Undo {
    Nothing(Restored),
    Above(FlushedPoint),
}

/// A head with every row flushed into the root published through `at`, whose top-page digest is `root`, and `cap`, the
/// system time below it that a restore goes back to.
struct FlushedPoint {
    head: rtdb_fold::head::HeadState,
    at: u64,
    root: Digest,
    cap: Timestamp,
}
